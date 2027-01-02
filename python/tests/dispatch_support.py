"""Dispatch fixtures. All storage decisions still run on the real adapter."""

from __future__ import annotations

import json

from jobloom import EnqueueTarget, FinishPolicy, JobLoom, ScheduleDef

from .redis_support import RedisDatabase
from .support import Case

TARGET = EnqueueTarget("bulk", "fetch", {"page": 1})
FINISH = FinishPolicy("reports", "summarize", {"format": "brief"})
INTENT = "a" * 32


def dispatcher(store, policy=lambda _: True, **options) -> JobLoom:
    return JobLoom(store, dispatch_policy=policy, dispatch_namespace="test", **options)


async def declare(store, name="s", *, target=TARGET, mode="cas", at=None, revision=0):
    if at is None:
        at = await store.now() + 300
    return await store.declare_schedule(
        ScheduleDef.every(name, 10, mode=mode),
        target,
        at,
        expected_revision=revision,
    )


async def deliver(store, state, *, leader=None, revision=None):
    return await store.dispatch_schedule(
        state.id,
        instance_id=leader.holder_id if leader else "writer",
        trigger_source="schedule",
        scheduled_for=state.next_run_at,
        next_run_at=state.next_run_at + 10000,
        leader=leader,
        expected_revision=state.revision if revision is None else revision,
    )


async def manual(app, name="s", revision=1, request=INTENT):
    return await app.dispatch_schedule_now(
        name, expected_revision=revision, request_id=request
    )


async def edit_stored(case: Case, table: str, key: str, field: str, value: int | str):
    """Seed old rows and otherwise unreachable signed boundaries in isolated tests."""
    assert (table, field) in {
        ("runs", "terminal_generation"),
        ("schedules", "revision"),
        ("schedules", "timezone"),
        ("schedules", "cron_expr"),
    }
    db = case.database
    if db is None:
        setattr(getattr(case.store, "_" + table)[key], field, value)
    elif isinstance(db, RedisDatabase):
        async with db.native() as client:
            name = db.prefix + ":v1/" + table
            record = json.loads(await client.hget(name, key))
            record[field] = str(value) if table == "runs" else value
            assert await client.hset(name, key, json.dumps(record)) == 0
    else:
        async with db.native() as conn:
            sql = f"UPDATE {db.table(table)} SET {field}=? WHERE id=?"
            cur = await conn.execute(
                sql.replace("?", "%s") if db.pg else sql, (value, key)
            )
            assert cur.rowcount == 1
            await cur.close()


async def reopened(case: Case):
    """Real 16-generation history ending at 2**53. Only the starting ordinal is seeded."""
    from jobloom import RetentionPolicy

    run = await dispatcher(case.store).submit_run("fetch", [{}], on_finish=FINISH)
    await edit_stored(case, "runs", run.id, "terminal_generation", 2**53 - 16)
    for _ in range(16):
        (member,) = await case.store.claim("worker")
        await case.peer.fail_or_retry(*member.owner, error_message="failed")
        await case.store.retry_dead_job(member.job.id)
    rows = (await case.peer.list_run_finishes(run.id)).finishes
    assert [r.terminal_generation for r in rows] == list(range(2**53, 2**53 - 16, -1))
    for row in rows:
        await case.peer.cancel_job(row.job_id)
    await case.until(await case.store.now() + 2)
    assert (await case.store.cleanup(RetentionPolicy(jobs_ms=1, limit=64))).jobs == 16
    history = await case.peer.list_run_finishes(run.id)
    assert all(r.job_id and r.job_status is None for r in history.finishes)
    return run
