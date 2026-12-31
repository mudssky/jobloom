"""The same retention policy against the four real authorities."""

import asyncio
import json

import pytest

from jobloom import (
    CleanupResult,
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    RetentionPolicy,
    ScheduleDef,
)
from jobloom.models import MAX_TOKEN

from .redis_support import RedisDatabase
from .sql_support import Database, scalar
from .support import Case, error

pytestmark = pytest.mark.asyncio
ALL = RetentionPolicy(jobs_ms=1, dead_ms=1, receipts_ms=1, schedule_runs_ms=1)


async def test_windows_receipts_and_active_dedup_owner(case: Case):
    store = case.store
    old = await case.enqueue(submission_id="one", dedup_key="key")
    (claim,) = await case.claim()
    await store.complete(*claim.owner)
    dead = await case.enqueue()
    (claim,) = await case.claim()
    await store.fail_or_retry(*claim.owner)
    receipted = await case.enqueue(submission_id="two")
    (claim,) = await case.claim()
    await store.fail_or_retry(*claim.owner)
    other = await case.enqueue()
    await store.cancel_job(other.id)
    new = await case.enqueue(dedup_key="key")
    await case.until(await store.now() + 1)
    assert await store.cleanup() == CleanupResult()
    assert await store.cleanup(RetentionPolicy(receipts_ms=1)) == CleanupResult()
    assert await store.cleanup(RetentionPolicy(jobs_ms=1)) == CleanupResult(jobs=1)
    assert await store.cleanup(RetentionPolicy(dead_ms=1)) == CleanupResult(jobs=1)
    assert (
        await store.cleanup(RetentionPolicy(jobs_ms=1, receipts_ms=60000))
        == CleanupResult()
    )
    assert {j.id for j in await store.list_jobs()} == {old.id, new.id, receipted.id}
    assert (
        await store.enqueue(EnqueueRequest("fetch", submission_id="one"))
    ).job.id == old.id
    assert await store.cleanup(ALL) == CleanupResult(jobs=2)
    for j in (dead, old, receipted, other):
        with pytest.raises(JobLoomError, match="not_found"):
            await store.list_attempts(j.id)
    if isinstance(case.database, Database):
        async with case.database.native() as native:
            table = case.database.table("attempts")
            assert await scalar(native, f"SELECT COUNT(*) FROM {table}") == 0
    assert (
        await store.enqueue(EnqueueRequest("fetch", dedup_key="key"))
    ).job.id == new.id
    assert (await case.enqueue(submission_id="one")).id != old.id
    (stats,) = await store.queue_stats()
    assert stats.pending == 2 and not (stats.dead or stats.completed or stats.cancelled)
    if case.database is not None:
        async with await case.database.open(read_only=True) as viewer:
            with pytest.raises(JobLoomError, match="forbidden"):
                await viewer.cleanup(ALL)


async def test_run_retention_begins_only_at_group_finish(case: Case):
    db = case.store
    run = await case.pair()
    (a,) = await case.claim()
    await db.fail_or_retry(*a.owner)
    await case.until(await db.now() + 400)
    assert await db.cleanup(ALL) == CleanupResult()
    (b,) = await case.claim()
    await db.complete(*b.owner)
    await case.until(await db.now() + 2)
    assert await db.cleanup(RetentionPolicy(jobs_ms=1, dead_ms=350)) == CleanupResult()
    assert await db.cleanup(RetentionPolicy(jobs_ms=1)) == CleanupResult()
    assert await db.cleanup(RetentionPolicy(dead_ms=1)) == CleanupResult()
    assert len(await case.members(run.id)) == 2
    child = await db.clone_run(run.id)
    assert await db.cleanup(ALL) == CleanupResult(jobs=2, runs=1)
    with pytest.raises(JobLoomError, match="not_found"):
        await db.get_run(run.id)
    assert await case.members(run.id) == {}
    assert len(await case.members(child.id)) == 2
    assert (await db.get_run(child.id)).parent_run_id == run.id
    assert (await db.queue_stats())[0].pending == 2


async def test_independent_limits_and_scheduled_ownership(case: Case):
    db = case.store
    await db.upsert_schedule(ScheduleDef.every("s", 60), case.base)
    for _ in range(2):
        await db.cancel_job((await case.enqueue()).id)
        await db.cancel_run((await case.pair()).id)
        row = await db.claim_schedule_run("s", instance_id="a", trigger_source="manual")
        await db.finish_schedule_run(row.owner, "failed", summary="retained")
    lease = await db.claim_schedule_run("s", instance_id="b", trigger_source="manual")
    state = await db.get_schedule("s")
    await case.until(await db.now() + 1)
    one = RetentionPolicy(jobs_ms=1, schedule_runs_ms=1, limit=1)
    assert await db.cleanup(one) == CleanupResult(3, 1, 1)
    assert await db.cleanup(one) == CleanupResult(3, 1, 1)
    assert await db.cleanup(one) == CleanupResult()
    assert await db.queue_stats() == [] and await db.list_runs() == []
    assert await db.list_schedule_runs("s") == [lease]
    assert await db.get_schedule("s") == state and state.consecutive_failures == 2
    await db.heartbeat_schedule_run(lease.owner)
    await db.finish_schedule_run(lease.owner, "completed")


async def test_cleanup_races_retry_without_detaching_members(case: Case):
    db = case.store
    parent = await case.pair()
    claims = []
    for _ in range(2):
        (job,) = await case.claim()
        await db.fail_or_retry(*job.owner)
        claims.append(job)
    await case.until(await db.now() + 1)
    result, retried = await asyncio.gather(
        db.cleanup(ALL),
        case.peer.retry_dead_job(claims[0].job.id),
        return_exceptions=True,
    )
    if error(retried, "not_found"):
        assert result == CleanupResult(jobs=2, runs=1)
        assert await db.list_runs() == await db.list_jobs() == []
    else:
        assert result == CleanupResult() and retried.status == "pending"
        assert (
            len(await case.members(parent.id)) == 2
            and (await db.get_run(parent.id)).status == "running"
        )


async def _seed(case: Case, key: str, token: int):
    """The harness alone can seed an untouched pending fixture's token."""
    row = await case.store.get_job(key)
    assert row.status == "pending" and row.fencing_token == row.attempts == 0
    db = case.database
    if db is None:
        case.store._jobs[key].fencing_token = token
    elif isinstance(db, RedisDatabase):
        async with db.native() as client:
            name = db.prefix + ":v1/jobs"
            item = json.loads(await client.hget(name, key))
            item["fencing_token"] = str(token)
            assert await client.hset(name, key, json.dumps(item)) == 0
    else:
        sql = f"UPDATE {db.table('jobs')} SET fencing_token=? WHERE id=? AND fencing_token=0"
        async with db.native() as connection:
            cur = await connection.execute(
                sql.replace("?", "%s") if db.pg else sql, (token, key)
            )
            assert cur.rowcount == 1


async def test_token_ceiling_all_or_nothing_and_saturating_cancel(case: Case):
    store = case.store
    standalone = await case.enqueue(priority=100)
    parent = await case.batch(
        [{"priority": 10, "item_key": "first"}, {"item_key": "last"}], run_concurrency=2
    )
    keys = await case.members(parent.id)
    await _seed(case, standalone.id, MAX_TOKEN - 1)
    await _seed(case, keys["first"].id, MAX_TOKEN - 1)
    await _seed(case, keys["last"].id, MAX_TOKEN)
    original = await store.list_jobs()
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await case.claim(limit=3)
    assert (
        await store.list_jobs() == original and await store.get_run(parent.id) == parent
    )
    for row in original:
        assert await store.list_attempts(row.id) == []
    single, member = await case.claim(limit=2)
    assert single.job.id == standalone.id and member.job.id == keys["first"].id
    assert (await store.cancel_job(single.job.id)).fencing_token == MAX_TOKEN
    assert (await store.cancel_run(parent.id)).cancelled_items == 2
    for row in await store.list_jobs():
        assert row.status == "cancelled" and row.fencing_token == MAX_TOKEN
        assert row.active_attempt_id is row.locked_by is row.locked_until is None
    for claim in (single, member):
        assert await case.statuses(claim.job.id) == ["lost"]
        for operation in (store.complete, store.heartbeat, store.fail_or_retry):
            with pytest.raises(JobLoomError, match="fencing_mismatch"):
                await operation(*claim.owner)


async def test_memory_rolling_pass_and_oversize_run():
    now = [1000]
    store = MemoryBackend(clock=lambda: now[0])
    app = JobLoom(store)
    for i in range(65):
        job = await app.enqueue("fetch", submission_id=str(i))
        await store.cancel_job(job.job.id)
    free = await app.enqueue("fetch")
    await store.cancel_job(free.job.id)
    oversized = await app.submit_run("fetch", [{}] * 1025)
    await store.cancel_run(oversized.id)
    now[0] += 1
    policy = RetentionPolicy(jobs_ms=1)
    assert await store.cleanup(policy) == CleanupResult()
    assert await store.cleanup(policy) == CleanupResult(jobs=1)
    assert (await store.get_run(oversized.id)).cancelled_items == 1025


async def test_total_member_budget_never_splits_a_large_run(case: Case):
    db = case.store
    first = await case.batch([{}] * 513)
    await db.cancel_run(first.id)
    await case.until(await db.now() + 2)
    second = await case.batch([{}] * 512)
    await db.cancel_run(second.id)
    await case.until(await db.now() + 2)
    assert await db.cleanup(ALL) == CleanupResult(jobs=513, runs=1)
    assert await db.list_jobs(run_id=first.id) == []
    assert (await db.get_run(second.id)).cancelled_items == 512
    assert await db.cleanup(ALL) == CleanupResult(jobs=512, runs=1)
    assert await db.queue_stats() == []


async def test_reject_unsafe_policies():
    for value in (-1, 3.5, "1", False, 315360000001):
        for key in ("jobs_ms", "dead_ms", "receipts_ms", "schedule_runs_ms"):
            with pytest.raises(JobLoomError, match="invalid_argument"):
                RetentionPolicy(**{key: value})
    for value in (0, 65, True, 1.5):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            RetentionPolicy(limit=value)
