"""Extra invariants shared by the built-in backend adapters."""

import asyncio

import pytest

from jobloom import (
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    Priority,
    ScheduleDef,
)

from .support import Case, Clock

pytestmark = pytest.mark.asyncio


async def test_receipt_before_dedup_and_strict_atomic_batch(case: Case):
    db = case.store
    request = EnqueueRequest(
        "fetch", {"x": True}, submission_id="first", dedup_key="active"
    )
    a, b = await asyncio.gather(db.enqueue(request), case.peer.enqueue(request))
    assert a.job.id == b.job.id and a.deduplicated != b.deduplicated
    with pytest.raises(JobLoomError, match="already_exists"):
        await db.enqueue(
            EnqueueRequest("fetch", submission_id="other", dedup_key="active")
        )
    (first,) = await case.claim()
    await db.complete(*first.owner, None)
    fresh = await case.enqueue(dedup_key="active", submission_id="other")
    assert fresh.id != a.job.id
    old = await db.enqueue(request)
    assert old.job.id == a.job.id and old.deduplicated and old.job.status == "completed"
    app = JobLoom(db)
    for duplicate in [request, EnqueueRequest("fetch", dedup_key="active")]:
        with pytest.raises(JobLoomError, match="already_exists"):
            await app.enqueue_batch([EnqueueRequest("first"), duplicate])
        assert len(await db.list_jobs()) == 2
    rows = await app.enqueue_batch(
        [
            EnqueueRequest("x", None, item_key="一"),
            EnqueueRequest(
                "y",
                {"tags": [True, None, 2]},
                priority=Priority.HIGH,
                trace_parent="trace",
            ),
        ]
    )
    assert [r.job_type for r in rows] == ["x", "y"]
    assert (await db.get_job(rows[0].id)).payload_json is None
    second = await db.get_job(rows[1].id)
    assert second.trace_parent == "trace" and second.priority == 10
    assert second.payload_json == {"tags": [True, None, 2]}


async def test_schedule_replacement_preserves_history_and_active_ownership(case: Case):
    db = case.store
    d = ScheduleDef.every("replace", 60, allow_concurrent=True)
    initial = await db.upsert_schedule(d, case.base)
    await db.pause_schedule(d.id)
    first = await db.claim_schedule_run(d.id, instance_id="a", trigger_source="manual")
    changed = ScheduleDef.every(d.id, 120)
    state = await case.peer.upsert_schedule(changed, case.base + 120000)
    assert state.revision == initial.revision + 1 and state.paused
    assert (
        await db.upsert_schedule(changed, case.base)
    ).next_run_at == state.next_run_at
    with pytest.raises(JobLoomError, match="schedule_already_running"):
        await db.claim_schedule_run(d.id, instance_id="b", trigger_source="manual")
    await db.heartbeat_schedule_run(first.owner, lease_ms=60000)
    await db.finish_schedule_run(first.owner, "completed")
    second = await db.claim_schedule_run(d.id, instance_id="b", trigger_source="manual")
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await db.finish_schedule_run(first.owner, "failed")
    final = await db.get_schedule(d.id)
    assert final.running_run_id == second.id and final.consecutive_failures == 0
    await db.finish_schedule_run(second.owner, "skipped")
    await db.resume_schedule(d.id)
    assert len(await db.list_schedule_runs(d.id)) == 2


async def test_retained_snapshots_and_defensive_claims(case: Case):
    db = case.store
    payload = {"items": [1, 2]}
    job = await case.enqueue(payload_json=payload)
    payload["items"].append(3)
    job.payload_json.clear()
    assert await db.claim("a", accepted_job_types=[]) == []
    (first,) = await case.claim()
    assert first.job.payload_json == {"items": [1, 2]}
    for job_id, att_id, token in [(job.id, "wrong", 1), (job.id, first.attempt.id, 2)]:
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await db.heartbeat(job_id, att_id, token, phase="wrong")
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await db.complete(job_id, att_id, token)
    assert (await db.get_job(job.id)).phase is None
    out = await db.complete(*first.owner, {"ok": True})
    out.result_json.clear()
    assert (await db.get_job(job.id)).result_json == {"ok": True}
    with pytest.raises(JobLoomError, match="not_found"):
        await db.list_attempts("missing")
    with pytest.raises(JobLoomError, match="not_found"):
        await db.list_schedule_runs("missing")


async def test_max_history_keeps_every_live_execution():
    store = MemoryBackend(history_limit=1)
    await store.upsert_schedule(ScheduleDef.every("s", 1, allow_concurrent=True), None)
    held = await store.claim_schedule_run("s", instance_id="a", trigger_source="manual")
    for _ in range(3):
        row = await store.claim_schedule_run(
            "s", instance_id="a", trigger_source="manual"
        )
        await store.finish_schedule_run(row.owner, "completed")
    assert {r.id for r in await store.list_schedule_runs("s")} == {held.id, row.id}
    await store.heartbeat_schedule_run(held.owner)
    await store.finish_schedule_run(held.owner, "failed")
    assert [r.id for r in await store.list_schedule_runs("s")] == [held.id]


async def test_memory_tombstones_and_backwards_clock():
    clock = Clock()
    store = MemoryBackend(clock=clock)
    app = JobLoom(store)
    job = await app.enqueue("fetch", dedup_key="one")
    for priority in range(1, 100):
        out = await app.enqueue("fetch", dedup_key="one", priority=priority)
        assert out.priority_bumped and out.job.id == job.job.id
    second = await app.enqueue("fetch", priority=110)
    (first,) = await store.claim("x")
    assert first.job.id == second.job.id
    clock.ms -= 1
    assert await store.claim("x") == []
    clock.ms += 1
    (last,) = await store.claim("x", limit=10)
    assert last.job.id == job.job.id
    assert await store.claim("x") == []


async def test_invalid_json_and_bad_input_do_not_create_partial_work():
    db = MemoryBackend()
    app = JobLoom(db)
    for value in (
        float("nan"),
        float("inf"),
        object(),
        {1: "bad"},
        ["\ud800"],
        b"bytes",
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.enqueue("fetch", value)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.enqueue_batch(
            [EnqueueRequest("ok"), EnqueueRequest("bad", priority=True)]
        )
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.submit_run("fetch", [{"item_key": "x"}, {"payload_json": object()}])
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.enqueue("fetch", max_attempts=0)
    assert await db.list_jobs() == await db.list_runs() == []
