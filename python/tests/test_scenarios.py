"""Executable v1 C01-C29 backend, runtime and HTTP vectors on actual stores."""

import asyncio
import json
import time
from datetime import datetime
from itertools import pairwise
from pathlib import Path

import pytest

from jobloom import (
    CachePolicy,
    EnqueueRequest,
    ExecutionResult,
    JobLoom,
    JobLoomError,
    RateLimitPolicy,
    RetryPolicy,
    ScheduleDef,
)
from jobloom.calendar import instant, stamp

from .support import Case, error, http

pytestmark = pytest.mark.asyncio


async def test_C01_basic_enqueue_claim_complete(case: Case):
    db = case.store
    job = await case.enqueue()
    assert job.status == "pending"
    (first,) = await case.claim()
    assert first.job.id == job.id and first.job.fencing_token == 1
    await case.at(100)
    await db.heartbeat(*first.owner, phase="reading", lease_ms=1000)
    await case.at(200)
    await db.complete(*first.owner, {"count": 1})
    row = await db.get_job(job.id)
    assert (row.status, row.attempts, row.result_json) == ("completed", 1, {"count": 1})
    assert row.active_attempt_id is row.locked_by is row.locked_until is None
    (a,) = await db.list_attempts(job.id)
    assert (a.id, a.status, a.attempt_no, a.phase, a.worker_id) == (
        first.attempt.id,
        "completed",
        1,
        "reading",
        "a",
    )
    assert a.result_json == row.result_json and a.finished_at == row.finished_at
    assert (
        a.finished_at == case.base + 200
        if case.clock
        else a.finished_at >= case.base + 200
    )


async def test_C02_priority_ordering(case: Case):
    ordered = [
        await case.enqueue(priority=p, run_at=case.base) for p in (-10, 0, 10, 100)
    ]
    late = await case.enqueue(priority=1000, run_at=case.base + 1)
    tied = sorted(
        [(await case.enqueue(priority=1000, run_at=case.base)).id for _ in range(2)]
    )
    await case.at(1)
    batch = await case.claim(limit=7)
    assert [c.job.id for c in batch] == [
        *tied,
        late.id,
        *(j.id for j in reversed(ordered)),
    ]
    assert len({c.attempt.id for c in batch}) == 7 and all(
        c.job.attempts == 1 for c in batch
    )


async def test_C03_dedup_key_no_duplicate(case: Case):
    db = case.store
    j = await case.enqueue(dedup_key="k", payload_json={"n": 1})
    await case.at(1)
    copy = await db.enqueue(EnqueueRequest("fetch", {"n": 2}, dedup_key="k"))
    assert copy.job.id == j.id and copy.deduplicated and not copy.priority_bumped
    await case.at(2)
    (first,) = await case.claim()
    assert first.job.id == j.id
    await case.at(3)
    again = await db.enqueue(EnqueueRequest("fetch", dedup_key="k", priority=100))
    assert again.job.id == j.id and again.deduplicated and not again.priority_bumped
    await case.at(4)
    other = await case.enqueue(queue="archive", dedup_key="k")
    current = await db.get_job(j.id)
    assert (
        current.status,
        current.priority,
        current.payload_json,
        current.active_attempt_id,
    ) == ("running", 0, {"n": 1}, first.attempt.id)
    assert len(await db.list_jobs()) == 2 and other.status == "pending"


async def test_C04_dedup_in_place_priority_bump(case: Case):
    db = case.store
    j = await case.enqueue(dedup_key="k", priority=-10, run_at=case.base + 5000)
    normal = await case.enqueue()
    out = await db.enqueue(EnqueueRequest("fetch", dedup_key="k", priority=10))
    assert out.deduplicated and out.priority_bumped and out.job.id == j.id
    assert case.base <= out.job.run_at <= await db.now()
    (first,) = await case.claim()
    assert first.job.id == j.id
    await case.at(1)
    retry = case.base + 500
    await db.fail_or_retry(*first.owner, retry_at=retry)
    await case.at(2)
    out = await db.enqueue(EnqueueRequest("fetch", dedup_key="k", priority=100))
    assert out.priority_bumped and out.job.id == j.id and out.job.run_at == retry
    await case.at(499 if case.clock else 350)
    assert [c.job.id for c in await case.claim(limit=2)] == [normal.id]
    await case.at(500)
    (second,) = await case.claim()
    assert (
        second.job.id,
        second.job.priority,
        second.job.status,
        second.job.attempts,
    ) == (j.id, 100, "running", 2)
    assert len(await db.list_jobs()) == 2


async def test_C05_delayed_run_at(case: Case):
    j = await case.enqueue(run_at=case.base + 1000)
    await case.at(999 if case.clock else 850)
    assert await case.claim() == []
    await case.at(1000)
    (c,) = await case.claim()
    assert (
        c.job.id == j.id
        and c.job.status == "running"
        and len(await case.store.list_attempts(j.id)) == 1
    )


async def test_C06_retry_and_explicit_retry_after(case: Case):
    db = case.store
    app = JobLoom(db)
    calls = []

    @app.task(retry=RetryPolicy(max_attempts=2, base_delay_ms=5000, jitter_ms=200))
    async def fetch(job):
        calls.append(job.id)
        return ExecutionResult.retry(
            "later", retry_after_ms=321 if len(calls) == 1 else 1
        )

    j = (await app.enqueue("fetch")).job
    assert j.max_attempts == 2
    start = await db.now()
    assert await app.run_once() == 1
    row = await db.get_job(j.id)
    assert (
        row.status == "retry_wait" and start + 321 <= row.run_at <= row.updated_at + 321
    )
    await case.until(row.run_at - (1 if case.clock else 100))
    assert await app.run_once() == 0
    await case.until(row.run_at)
    assert await app.run_once() == 1
    row = await db.get_job(j.id)
    assert row.status == "dead" and row.attempts == 2 and calls == [j.id, j.id]
    assert await case.statuses(j.id) == ["retry", "failed"]
    assert await case.dlq() == {j.id}


async def test_C07_dlq_manual_retry(case: Case):
    db = case.store
    run = await case.batch([{"item_key": "j"}], max_attempts=1)
    (first,) = await case.claim()
    await case.at(1)
    dead = await db.fail_or_retry(*first.owner)
    assert dead.status == "dead" and (await db.get_run(run.id)).status == "failed"
    await case.at(2)
    replay = await db.retry_dead_job(dead.id)
    parent = await db.get_run(run.id)
    assert replay.status == "pending" and replay.attempts == 0
    assert parent.status == "running" and parent.finished_at is None
    await case.at(3)
    (second,) = await case.claim()
    assert second.attempt.attempt_no == second.job.fencing_token == 2
    await case.at(4)
    finished = await db.complete(*second.owner)
    assert finished.status == "completed" and finished.attempts == 1
    assert await case.statuses(dead.id) == ["failed", "completed"]
    final = await db.get_run(run.id)
    assert (final.status, final.failed_items, final.completed_items) == (
        "completed",
        0,
        1,
    )
    assert await case.dlq() == set()


async def test_C08_lease_expiry_and_rescue(case: Case):
    db = case.store
    j = await case.enqueue(max_attempts=2)
    last = await case.enqueue(max_attempts=1)
    rows = await case.claim(limit=2)
    assert len(rows) == 2
    deadlines = [c.job.locked_until for c in rows]
    await case.until(min(deadlines) - (1 if case.clock else 150))
    assert await db.rescue_expired_leases() == []
    await case.until(max(deadlines))
    assert set(await db.rescue_expired_leases()) == {j.id, last.id}
    assert await db.rescue_expired_leases() == []
    waiting, dead = await db.get_job(j.id), await db.get_job(last.id)
    assert waiting.status == "retry_wait" and waiting.run_at == waiting.updated_at
    assert (
        waiting.run_at == case.base + 1000
        if case.clock
        else waiting.run_at >= max(deadlines)
    )
    assert dead.status == "dead" and waiting.attempts == dead.attempts == 1
    assert await case.statuses(j.id) == await case.statuses(last.id) == ["lost"]
    assert await case.dlq() == {last.id}


async def test_C09_fencing_token_rejects_stale_worker(case: Case):
    db = case.store
    j = await case.enqueue()
    (first,) = await case.claim()
    await case.until(first.job.locked_until)
    assert await db.rescue_expired_leases() == [j.id]
    (second,) = await case.claim("b")
    assert second.job.id == j.id and second.job.fencing_token == 2
    await case.at(1001)
    for call in (
        lambda: db.heartbeat(*first.owner, lease_ms=60000),
        lambda: db.fail_or_retry(*first.owner),
        lambda: db.fail_or_retry(*first.owner, retry_at=case.base + 3000),
        lambda: db.complete(*first.owner),
    ):
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await call()
    current = await db.get_job(j.id)
    assert (current.status, current.active_attempt_id, current.locked_by) == (
        "running",
        second.attempt.id,
        "b",
    )
    assert (
        current.locked_until
        == second.job.locked_until
        == second.attempt.started_at + 1000
    )
    assert current.attempts == current.fencing_token == 2
    assert await case.statuses(j.id) == ["lost", "running"]


async def test_C10_batch_run_lifecycle_and_pause(case: Case):
    db = case.store
    r = await case.pair()
    (first,) = await case.claim()
    assert first.job.item_key == "x"
    await case.at(1)
    await db.pause_run(r.id)
    await case.at(2)
    await db.complete(*first.owner)
    await case.at(3)
    assert await case.claim("b") == []
    await case.at(4)
    await db.resume_run(r.id)
    await case.at(5)
    (second,) = await case.claim("b")
    assert second.job.item_key == "y"
    await case.at(6)
    await case.peer.complete(*second.owner)
    final = await db.get_run(r.id)
    assert (
        final.status,
        final.control_status,
        final.total_items,
        final.running_items,
        final.completed_items,
    ) == ("completed", "active", 2, 0, 2)
    assert (
        final.finished_at == case.base + 6
        if case.clock
        else final.finished_at >= case.base + 6
    )


async def test_C11_batch_run_rerun_failed_and_clone(case: Case):
    db = case.store
    r = await case.batch(
        [
            {"item_key": "x", "priority": 10, "payload_json": {"n": 1}},
            {"item_key": "y", "payload_json": {"n": 2}},
        ],
        metadata_json={"batch": "april"},
    )
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await db.rerun_failed(r.id)
    await case.at(1)
    (first,) = await case.claim()
    await case.at(2)
    await db.complete(*first.owner)
    await case.at(3)
    (second,) = await case.claim()
    await case.at(4)
    await db.fail_or_retry(*second.owner)
    await case.at(5)
    subset = await db.rerun_failed(r.id)
    await case.at(6)
    clone = await db.clone_run(r.id)
    parent = await db.get_run(r.id)
    assert (parent.status, parent.failed_items, parent.completed_items) == (
        "partial_failed",
        1,
        1,
    )
    original = await case.members(r.id)
    for child, keys, kind in [(subset, {"y"}, "failed"), (clone, {"x", "y"}, "clone")]:
        assert child.status == "pending" and child.metadata_json == {"batch": "april"}
        assert child.parent_run_id == r.id and child.rerun_kind == kind
        members = await case.members(child.id)
        assert members.keys() == keys
        for key, row in members.items():
            source = original[key]
            assert row.id != source.id and row.run_id == child.id
            assert row.status == "pending" and row.attempts == row.fencing_token == 0
            assert (row.payload_json, row.priority, row.max_attempts) == (
                source.payload_json,
                source.priority,
                source.max_attempts,
            )
    assert len(await db.list_runs()) == 3 and len(await db.list_jobs()) == 5


async def test_C12_batch_run_cancel_invalidates_attempts(case: Case):
    db = case.store
    r = await case.batch(
        [
            {"item_key": "dead", "priority": 4},
            {"item_key": "delayed", "priority": 3},
            {"item_key": "live", "priority": 2},
            {"item_key": "waiting"},
        ]
    )
    (first,) = await case.claim()
    await case.at(1)
    await db.fail_or_retry(*first.owner)
    await case.at(2)
    (second,) = await case.claim()
    await case.at(3)
    await db.fail_or_retry(*second.owner, retry_at=case.base + 300)
    await case.at(4)
    (third,) = await case.claim()
    assert third.job.item_key == "live"
    await case.at(5)
    parent = await db.cancel_run(r.id)
    await case.at(6)
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await db.complete(*third.owner)
    await case.at(7)
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await db.retry_dead_job(first.job.id)
    assert parent.status == parent.control_status == "cancelled"
    assert (parent.cancelled_items, parent.failed_items, parent.running_items) == (
        3,
        1,
        0,
    )
    states = {k: v.status for k, v in (await case.members(r.id)).items()}
    assert states == {
        "dead": "dead",
        "delayed": "cancelled",
        "live": "cancelled",
        "waiting": "cancelled",
    }
    assert await case.statuses(third.job.id) == ["lost"]


async def test_C13_schedule_cas_single_fire(case: Case):
    db = case.store
    state = await db.upsert_schedule(
        ScheduleDef.every("s", 60, allow_concurrent=True), case.base
    )
    assert state.revision == 1

    async def claim(store, ident):
        return await store.claim_schedule_run(
            "s",
            instance_id=ident,
            trigger_source="schedule",
            expected_revision=1,
            scheduled_for=case.base,
            next_run_at=case.base + 60000,
        )

    results = await asyncio.gather(
        claim(db, "a"), claim(case.peer, "b"), return_exceptions=True
    )
    assert sum(error(v, "invalid_state_transition") for v in results) == 1
    await case.at(1)
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await claim(case.peer, "b")
    assert (await db.get_schedule("s")).next_run_at == case.base + 60000
    (live,) = await db.list_schedule_runs("s")
    assert live.scheduled_for == case.base and live.status == "running"
    assert any(r == live for r in results)


async def test_C14_schedule_manual_run_now_and_reentrancy(case: Case):
    db = case.store
    for name in ("single", "overlap"):
        await db.upsert_schedule(
            ScheduleDef.every(name, 60, allow_concurrent=name == "overlap"),
            case.base + 60000,
        )
    first = await db.claim_schedule_run(
        "single", instance_id="a", trigger_source="manual"
    )
    assert first.trigger_source == "manual" and first.scheduled_for is None
    await case.at(1)
    with pytest.raises(JobLoomError, match="schedule_already_running"):
        await case.peer.claim_schedule_run(
            "single", instance_id="b", trigger_source="manual"
        )
    await case.at(2)
    second = await db.claim_schedule_run(
        "overlap", instance_id="a", trigger_source="manual"
    )
    await case.at(3)
    third = await case.peer.claim_schedule_run(
        "overlap", instance_id="b", trigger_source="manual"
    )
    assert (
        sum(v.status == "running" for v in await db.list_schedule_runs("overlap")) == 2
    )
    await case.at(4)
    await db.finish_schedule_run(second.owner, "completed")
    for name, active in [("single", first), ("overlap", third)]:
        assert (await db.get_schedule(name)).next_run_at == case.base + 60000
        assert [
            e.id for e in await db.list_schedule_runs(name) if e.status == "running"
        ] == [active.id]


async def test_C15_rate_limit_and_cache(case: Case):
    if case.clock:
        case.clock.realtime = time.monotonic()
    app = JobLoom(case.store, concurrency=2, poll_interval_ms=5)
    starts = []
    active = peak = 0
    first = asyncio.Event()

    @app.task(
        limit=RateLimitPolicy("origin", max_concurrency=1, min_start_interval_ms=100),
        cache=CachePolicy(enabled=True, ttl_seconds=1),
    )
    async def fetch(job):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        starts.append((time.monotonic(), job.id))
        first.set()
        await asyncio.sleep(0.060)
        active -= 1
        return ExecutionResult.completed({"v": 1})

    x = await case.enqueue(priority=10, cache_key="v1:x")
    y = await case.enqueue(cache_key="v1:y")
    stop = asyncio.Event()
    loop = asyncio.create_task(app.start(stop))

    async def elapsed(ms):
        await asyncio.sleep(max(0, starts[0][0] + ms / 1000 - time.monotonic()))

    try:
        await asyncio.wait_for(first.wait(), 3)
        await elapsed(99)
        assert sum(t - starts[0][0] <= 0.099 for t, _ in starts) == 1
        await elapsed(200)
        assert len(starts) == 2
        assert {ident for _, ident in starts} == {x.id, y.id}
        await elapsed(201)
        hit = (await app.enqueue("fetch", cache_key="v1:x")).job
        await elapsed(500)
        cached = await case.store.get_job(hit.id)
        assert (
            len(starts) == 2
            and cached.status == "completed"
            and cached.result_json == {"v": 1}
        )
        await elapsed(1200)
        miss = (await app.enqueue("fetch", cache_key="v1:x")).job
        await elapsed(1500)
    finally:
        stop.set()
        await asyncio.wait_for(loop, 5)
    assert peak == 1 and len(starts) == 3
    assert min(b[0] - a[0] for a, b in pairwise(starts)) >= 0.1
    assert (await case.store.get_job(miss.id)).status == "completed"
    assert await case.statuses(hit.id) == ["completed"]


async def test_C17_expired_writer_before_rescue(case: Case):
    db = case.store
    j = await case.enqueue()
    (first,) = await case.claim()
    await case.until(first.job.locked_until)
    for call in (
        lambda: db.heartbeat(*first.owner, lease_ms=5000),
        lambda: db.complete(*first.owner),
        lambda: db.fail_or_retry(*first.owner, retry_at=case.base + 2000),
    ):
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await call()
    await case.at(1001)
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await db.fail_or_retry(*first.owner)
    row = await db.get_job(j.id)
    assert (
        row.status == "running" and row.locked_until == first.attempt.started_at + 1000
    )
    assert row.active_attempt_id == first.attempt.id and row.attempts == 1
    (attempt,) = await db.list_attempts(j.id)
    assert attempt.status == "running" and attempt.finished_at is None


async def test_C18_heartbeat_rescue_race(case: Case):
    db = case.store
    j = await case.enqueue()
    (first,) = await case.claim()
    await case.until(first.job.locked_until - (100 if case.clock else 220))
    await db.heartbeat(*first.owner, lease_ms=1000)
    extended = (await db.get_job(j.id)).locked_until
    if case.clock:
        assert extended == case.base + 1900
    await case.until(first.job.locked_until)
    _, rescued = await asyncio.gather(
        db.heartbeat(*first.owner, lease_ms=100), case.peer.rescue_expired_leases()
    )
    assert rescued == []
    await case.at(1001)
    assert (await db.get_job(j.id)).locked_until == extended
    await case.until(extended)
    beat, rescued = await asyncio.gather(
        db.heartbeat(*first.owner, lease_ms=1000),
        case.peer.rescue_expired_leases(),
        return_exceptions=True,
    )
    assert error(beat, "fencing_mismatch") and rescued == [j.id]
    row = await db.get_job(j.id)
    assert (row.status, row.active_attempt_id, row.attempts) == ("retry_wait", None, 1)
    assert await case.statuses(j.id) == ["lost"]


async def test_C19_run_capacity_race(case: Case):
    r = await case.pair()
    a, b = await asyncio.gather(case.claim("a", 10), case.claim("b", 10))
    assert len(a) + len(b) == 1
    await case.at(1)
    assert await case.claim("b", 10) == []
    parent = await case.store.get_run(r.id)
    assert (parent.running_items, parent.total_items) == (1, 2)
    jobs = await case.members(r.id)
    assert (
        jobs["x"].status == "running"
        and jobs["y"].status == "pending"
        and jobs["y"].attempts == 0
    )
    assert await case.statuses(jobs["x"].id) == ["running"]
    assert await case.statuses(jobs["y"].id) == []


async def test_C20_cancel_complete_race(case: Case):
    r = await case.pair()
    (first,) = await case.claim()
    assert first.job.item_key == "x"
    await case.at(1)
    complete, cancel = await asyncio.gather(
        case.store.complete(*first.owner),
        case.peer.cancel_run(r.id),
        return_exceptions=True,
    )
    parent = await case.store.get_run(r.id)
    assert parent == cancel and parent.status == parent.control_status == "cancelled"
    assert (parent.running_items, parent.total_items) == (0, 2)
    jobs = await case.members(r.id)
    assert jobs["y"].status == "cancelled"
    outcomes = await case.statuses(jobs["x"].id)
    if error(complete, "fencing_mismatch"):
        assert jobs["x"].status == "cancelled" and outcomes == ["lost"]
        assert (parent.completed_items, parent.cancelled_items) == (0, 2)
    else:
        assert (
            complete == jobs["x"]
            and jobs["x"].status == "completed"
            and outcomes == ["completed"]
        )
        assert (parent.completed_items, parent.cancelled_items) == (1, 1)


async def test_C21_active_key_batch_clone_replay(case: Case):
    db = case.store
    r = await case.batch([{"item_key": "j", "dedup_key": "k"}])
    with pytest.raises(JobLoomError, match="already_exists"):
        await case.batch([{"dedup_key": "z"}, {"dedup_key": "z"}])
    await case.at(1)
    with pytest.raises(JobLoomError, match="already_exists"):
        await case.batch([{"dedup_key": "p"}, {"dedup_key": "k"}])
    await case.at(2)
    with pytest.raises(JobLoomError, match="already_exists"):
        await db.clone_run(r.id)
    await case.at(3)
    (first,) = await case.claim()
    await case.at(4)
    await db.fail_or_retry(*first.owner)
    await case.at(5)
    fresh = await case.enqueue(dedup_key="k")
    await case.at(6)
    with pytest.raises(JobLoomError, match="already_exists"):
        await db.retry_dead_job(first.job.id)
    await case.at(7)
    with pytest.raises(JobLoomError, match="already_exists"):
        await db.rerun_failed(r.id)
    assert len(await db.list_jobs()) == 2 and len(await db.list_runs()) == 1
    parent = await db.get_run(r.id)
    assert (parent.status, parent.failed_items) == ("failed", 1)
    assert (await db.get_job(first.job.id)).status == "dead"
    assert fresh.status == "pending" and fresh.run_id is None


async def test_C22_typed_worker_filter(case: Case):
    a, b = JobLoom(case.store), JobLoom(case.peer)
    calls = []

    @a.task()
    async def fetch(job):
        calls.append(job.id)

    unknown = await case.enqueue("convert", priority=100)
    known = await case.enqueue()
    assert await a.run_once(limit=1) == 1
    await case.at(1)
    with pytest.raises(JobLoomError, match="registry_not_configured"):
        await b.run_once()
    ignored, settled = (
        await case.store.get_job(unknown.id),
        await case.store.get_job(known.id),
    )
    assert calls == [known.id] and (ignored.status, ignored.attempts) == ("pending", 0)
    assert (settled.status, settled.attempts) == (
        "completed",
        1,
    ) and await case.dlq() == set()


async def test_C23_crashed_schedule_recovery(case: Case):
    db = case.store
    await db.upsert_schedule(ScheduleDef.every("s", 2), case.base)
    first = await db.claim_schedule_run(
        "s",
        instance_id="a",
        trigger_source="schedule",
        expected_revision=1,
        scheduled_for=case.base,
        next_run_at=case.base + 2000,
        lease_ms=1000,
    )
    await case.until(first.locked_until)
    assert await case.peer.rescue_schedule_leases() == [first.id]
    await case.at(2000)
    second = await case.peer.claim_schedule_run(
        "s",
        instance_id="b",
        trigger_source="schedule",
        expected_revision=1,
        scheduled_for=case.base + 2000,
        next_run_at=case.base + 4000,
        lease_ms=1000,
    )
    await case.at(2001)
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await db.finish_schedule_run(first.owner, "completed")
    await case.at(2002)
    live = await db.get_schedule("s")
    assert live.running_run_id == second.id and live.consecutive_failures == 1
    await case.at(2003)
    await case.peer.finish_schedule_run(second.owner, "failed")
    await case.at(2004)
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await case.peer.finish_schedule_run(second.owner, "failed")
    state = await db.get_schedule("s")
    assert (
        state.next_run_at == case.base + 4000
        and state.running_run_id is None
        and state.consecutive_failures == 2
    )
    rows = await db.list_schedule_runs("s")
    assert sorted(r.scheduled_for for r in rows) == [case.base, case.base + 2000]
    assert all(r.status == "failed" for r in rows)
    assert {r.id: r for r in rows}[first.id].error_message == "lease_expired"


async def test_C28_clock_dst_and_misfire(case: Case):
    data = json.loads(
        (Path(__file__).parents[2] / "spec/v1/conformance/timezones.json").read_text()
    )
    for name, expected in data["names"].items():
        assert ScheduleDef.every("s", 1, timezone=name).timezone == expected
    for name in data["invalid"]:
        with pytest.raises(ValueError):
            ScheduleDef.every("s", 1, timezone=name)
    for expr in [*data["invalid_cron"], " " * 4096 + "* * * * *"]:
        with pytest.raises(ValueError):
            ScheduleDef.cron("invalid", expr)
    for expr in data["no_occurrence"]:
        schedule = ScheduleDef.cron("absent", expr)
        with pytest.raises(JobLoomError, match="invalid_argument"):
            schedule.next_after(case.base, case.base)
    for zone, expr, after, expected in data["cron"]:
        now = instant(datetime.fromisoformat(after.replace("Z", "+00:00")))
        assert (
            stamp(ScheduleDef.cron("dst", expr, timezone=zone).next_after(now, now))
            == expected
        )
    now = 1_767_225_600_000
    assert ScheduleDef.cron("utc", "5 * * * * *").next_after(now, now) == now + 5000
    db = case.store
    app = JobLoom(db)
    calls = []
    definition = ScheduleDef.every("s", 10)
    anchor = case.base if case.clock else await db.now() - 33500
    await db.upsert_schedule(definition, anchor)

    async def scheduled():
        calls.append(True)

    current = await app.register_schedule(definition, scheduled)
    assert current.revision == 1 and current.next_run_at == anchor
    if case.clock:
        await case.at(33500)
    assert await app.tick() == 1
    if case.clock:
        await case.at(33501)
    assert await app.tick() == 0
    await app.shutdown()
    assert (
        calls == [True] and (await db.get_schedule("s")).next_run_at == anchor + 40000
    )
    (row,) = await db.list_schedule_runs("s")
    assert row.scheduled_for == anchor and row.status == "completed"


async def test_C29_ops_read_only_redaction(case: Case):
    j = await case.enqueue(
        payload_json={"text": "INPUT_SENTINEL"}, dedup_key="DEDUP_SENTINEL"
    )
    (first,) = await case.claim()
    await case.at(1)
    await case.store.complete(*first.owner, {"text": "RESULT_SENTINEL"})
    handler = JobLoom(case.store).asgi()
    for offset, (method, path, expected, key) in enumerate(
        [
            ("GET", "health", 200, None),
            ("GET", "jobs?limit=1", 200, "jobs"),
            ("GET", f"jobs/{j.id}/attempts", 200, "attempts"),
            ("POST", f"jobs/{j.id}/cancel", 403, None),
            ("GET", "schedules?limit=5", 400, None),
            ("GET", "queues/stats?cursor=x", 400, None),
            ("GET", "health?extra=", 400, None),
        ],
        start=2,
    ):
        await case.at(offset)
        status, data, _ = await http(handler, "/api/v1/" + path, method=method)
        assert status == expected
        if key:
            (row,) = data[key]
            assert row["fencing_token"] == "1"
        if status == 403:
            assert data["code"] == "forbidden"
        if status == 400:
            assert data["code"] == "invalid_argument"
        raw = json.dumps(data)
        for private in (
            "INPUT_SENTINEL",
            "RESULT_SENTINEL",
            "DEDUP_SENTINEL",
            "payload_json",
            "result_json",
            "active_attempt_id",
        ):
            assert private not in raw
    assert (await case.store.get_job(j.id)).status == "completed"
