"""C57–C64: exact occurrence, authority, due continuation and callback binding."""

import asyncio
import json
from collections import Counter
from dataclasses import replace

import pytest

from jobloom import (
    EnqueueRequest,
    EnqueueTarget,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    RetentionPolicy,
    RunItem,
    ScheduleDef,
    SubmitRunRequest,
)
from jobloom.models import MAX_INT

from .dispatch_support import (
    INTENT,
    TARGET,
    declare,
    deliver,
    dispatcher,
    edit_stored,
    manual,
)
from .support import Case, Clock, error, http

pytestmark = pytest.mark.asyncio
STALE = "invalid_state_transition"


async def test_C57_enqueue_schedule_competition(case: Case):
    # Synchronize after discovery and before storage CAS, even on one event loop.
    arrived = 0
    barrier = asyncio.Event()

    async def approve(req):
        nonlocal arrived
        assert req.action == "automatic" and req.target == TARGET
        arrived += 1
        if arrived == 2:
            barrier.set()
        await asyncio.wait_for(barrier.wait(), 4)
        return True

    a, b = dispatcher(case.store, approve), dispatcher(case.peer, approve)
    original = await declare(case.store)
    await case.store.pause_queue("bulk")
    await case.until(original.next_run_at + (25000 if case.clock else 0))
    counts = await asyncio.gather(a.tick(), b.tick())
    assert sorted(counts) == [0, 1] and await a.tick() == 0
    assert not await case.peer.claim("w", queue="bulk")
    await case.peer.resume_queue("bulk")
    (claim,) = await case.peer.claim("w", queue="bulk")
    assert claim.job.payload_json == {"page": 1}
    assert (claim.job.priority, claim.job.max_attempts, claim.job.run_id) == (
        0,
        3,
        None,
    )
    await case.peer.fail_or_retry(*claim.owner, error_message="failed")
    (delivery,) = await a.list_schedule_deliveries("s")
    assert (delivery.job_id, delivery.job_status, delivery.outcome) == (
        claim.job.id,
        "dead",
        "enqueued",
    )
    assert (
        delivery.scheduled_for == original.next_run_at
        and delivery.trigger_source == "schedule"
    )
    state = await case.store.get_schedule("s")
    assert state.next_run_at == original.next_run_at + (30000 if case.clock else 10000)
    assert state.last_status == "completed" and state.consecutive_failures == 0
    assert state.running_run_id is None and len(await case.store.list_jobs()) == 1
    with pytest.raises(JobLoomError, match="registry_not_configured"):
        await a.run_once()


async def test_C58_idle_leader_and_expired_dispatch(case: Case):
    a = dispatcher(
        case.store, dispatch_leader=True, leader_ttl_ms=600, scheduler_interval_ms=150
    )
    state = await declare(case.store, mode="leader", at=await case.store.now() + 900)
    assert await a.tick() == 0 and a.health()["leadership"] == "leader"
    old = a._scheduler._guard
    await case.until(old.expires_at - 350)
    assert await a.tick() == 0
    renewed = a._scheduler._guard
    assert renewed.expires_at > old.expires_at
    await case.until(old.expires_at)
    assert await case.peer.try_acquire("scheduler", "peer", 1000) is None
    await case.until(max(renewed.expires_at, state.next_run_at))
    current = await case.peer.try_acquire("scheduler", "peer", 2000)
    assert current and current.generation > old.generation
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await deliver(case.store, state, leader=old)
    assert (await deliver(case.peer, state, leader=current)).outcome == "enqueued"
    await a.shutdown()
    assert await case.peer.release(current)
    assert len(await case.peer.list_jobs()) == 1


async def test_C59_manual_delivery_identity(case: Case):
    a, b = dispatcher(case.store), dispatcher(case.peer)
    state = await declare(case.store, mode="leader")
    await a.set_schedule_paused("s", expected_revision=1, paused=True)
    results = await asyncio.gather(manual(a, revision=2), manual(b, revision=2))
    assert results[0] == results[1] == await manual(a, revision=2)
    assert results[0].id == "srun_" + INTENT and results[0].scheduled_for is None
    (claim,) = await case.store.claim("w", queue="bulk")
    assert (await manual(a, revision=2)).job_status == "running"
    other = await manual(a, revision=2, request="b" * 32)
    assert other.job_id != claim.job.id and len(await case.store.list_jobs()) == 2
    assert (await case.peer.get_schedule("s")).next_run_at == state.next_run_at
    await declare(case.store, "other")
    with pytest.raises(JobLoomError, match="already_exists"):
        await manual(b, "other")
    for invalid in ("", "A" * 32, "g" * 32, "0" * 31, "a" * 32 + "\n"):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await manual(b, "other", request=invalid)
    assert await b.list_schedule_deliveries("other") == []


async def test_C60_delivery_dedup_binding(case: Case):
    store = case.store
    due = await store.now() + 450
    common = replace(TARGET, dedup_key="shared")
    first = await declare(store, target=common, at=due)
    other = await declare(
        store, "other", target=replace(common, job_type="convert"), at=due
    )
    member = await declare(
        store, "member", target=replace(common, dedup_key="r"), at=due
    )
    expired = await declare(
        store, "expired", target=replace(common, dedup_key="x"), at=due
    )
    job = (
        await store.enqueue(
            EnqueueRequest(
                "fetch",
                {"page": 2},
                queue="bulk",
                dedup_key="shared",
                priority=-10,
                run_at=due + 5000,
            )
        )
    ).job
    await store.submit_run(
        SubmitRunRequest("fetch", [RunItem(dedup_key="r")], queue="bulk")
    )
    await store.enqueue(
        EnqueueRequest("fetch", queue="bulk", dedup_key="x", expires_at=due)
    )
    await case.until(due)
    result = await deliver(case.peer, first)
    assert (result.job_id, result.outcome) == (job.id, "deduplicated")
    assert await store.get_job(job.id) == job
    for state in (other, member, expired):
        with pytest.raises(JobLoomError, match="already_exists"):
            await deliver(case.peer, state)
        assert (await store.get_schedule(state.id)).next_run_at == due
        assert not await store.list_schedule_deliveries(state.id)
    assert len(await store.list_jobs()) == 3


async def test_C61_retire_recreate_and_stale_tick(case: Case):
    store, admin = case.store, dispatcher(case.peer)
    await admin.declare_schedule(ScheduleDef.every("s", 2), TARGET, expected_revision=0)
    await case.at(100)
    old = await admin.declare_schedule(
        ScheduleDef.every("s", 1), TARGET, expected_revision=1
    )
    for rev in (2, 3):
        assert (
            await admin.set_schedule_paused("s", expected_revision=rev, paused=True)
        ).revision == 3
    tombstone = await admin.unregister_schedule("s", expected_revision=3)
    assert (tombstone.revision, tombstone.deleted, tombstone.schedule) == (
        4,
        True,
        None,
    )
    with pytest.raises(JobLoomError, match=STALE):
        await declare(store)
    # Same next instant as revision 2 deliberately invalidates ID/time-only CAS.
    state = await declare(store, revision=4, at=old.schedule.next_run_at)
    assert state.revision == 5 and not state.paused
    with pytest.raises(JobLoomError, match=STALE):
        await admin.set_schedule_paused("s", expected_revision=3, paused=True)
    extra = [
        await declare(store, name, at=state.next_run_at) for name in ("early", "late")
    ]
    await case.until(state.next_run_at)
    with pytest.raises(JobLoomError, match=STALE):
        await deliver(store, state, revision=2)
    fire, retired = await asyncio.gather(
        deliver(store, state),
        admin.unregister_schedule("s", expected_revision=5),
        return_exceptions=True,
    )
    assert retired.deleted and retired.revision == 6
    assert not isinstance(fire, BaseException) or error(fire, STALE)
    assert (
        len(await store.list_jobs())
        == len(await store.list_schedule_deliveries("s"))
        == int(not error(fire, STALE))
    )
    # Also force both serialization orders, not just whichever won this race.
    early, late = extra
    await admin.unregister_schedule("early", expected_revision=1)
    with pytest.raises(JobLoomError, match=STALE):
        await deliver(store, early)
    assert not await admin.list_schedule_deliveries("early")
    receipt = await deliver(store, late)
    await admin.unregister_schedule("late", expected_revision=1)
    assert (await store.get_job(receipt.job_id)).status == "pending"
    assert await admin.list_schedule_deliveries("late") == [receipt]
    await case.until(receipt.started_at + 2)
    await store.cleanup(RetentionPolicy(schedule_runs_ms=1))
    assert not await admin.list_schedule_deliveries("late")
    if case.clock:
        case.clock.ms = late.next_run_at - 5000
    with pytest.raises(JobLoomError, match=STALE):
        await declare(store, "late", at=late.next_run_at, revision=2)
    recreated = await admin.declare_schedule(
        ScheduleDef.every("late", 1), TARGET, expected_revision=2
    )
    assert recreated.schedule.next_run_at > late.next_run_at
    await edit_stored(case, "schedules", "late", "revision", MAX_INT)
    with pytest.raises(JobLoomError, match=STALE):
        await admin.unregister_schedule("late", expected_revision=MAX_INT)
    (still,) = await admin.list_schedule_definitions("late")
    assert not still.deleted and still.revision == MAX_INT


async def test_C62_callback_retirement_fence(case: Case):
    old, fresh = JobLoom(case.store), dispatcher(case.peer)
    cb, calls = ScheduleDef.every("cb", 1), []
    for _ in range(2):
        assert (
            await old.register_schedule(cb, lambda: calls.append("old"))
        ).revision == 1
    active = await case.store.claim_schedule_run(
        "cb", instance_id="a", trigger_source="manual"
    )
    with pytest.raises(JobLoomError, match="schedule_already_running"):
        await fresh.unregister_schedule("cb", expected_revision=1)
    await case.store.finish_schedule_run(active.owner, "completed")
    await fresh.unregister_schedule("cb", expected_revision=1)
    with pytest.raises(JobLoomError, match=STALE):
        await old.register_schedule(cb, lambda: None)
    with pytest.raises(JobLoomError, match=STALE):
        await fresh.declare_schedule(cb, TARGET, expected_revision=2)
    live = await fresh.register_schedule(
        cb, lambda: calls.append("fresh"), expected_revision=2
    )
    assert live.revision == 3
    with pytest.raises(JobLoomError, match=STALE):
        await old.register_schedule(ScheduleDef.every("cb", 2), lambda: None)
    with pytest.raises(JobLoomError, match=STALE):
        await old.trigger_schedule_now("cb")
    started = asyncio.Event()
    with pytest.raises(JobLoomError, match=STALE):
        await asyncio.wait_for(old.start(started=started), 3)
    assert not started.is_set()
    await case.until(live.next_run_at)
    assert await old.tick() == 0 and await fresh.tick() == 1
    await fresh.shutdown()
    assert calls == ["fresh"]
    assert len(await case.store.list_schedule_runs("cb")) == 2


async def future_series(case, at):
    """Seed only future fixtures in bulk. Discovery itself must go through the SDK."""
    from datetime import timedelta
    from importlib.resources import files

    from jobloom.calendar import EPOCH

    from .redis_support import RedisDatabase

    db = case.database
    if not db:
        for i in range(4096):
            await case.store.upsert_schedule(ScheduleDef.every(f"f{i:04}", 60), at)
    elif isinstance(db, RedisDatabase):
        async with db.native() as client:
            digest = await client.script_load(
                files("jobloom").joinpath("assets/dispatch.lua").read_bytes()
            )
            async with client.pipeline(transaction=False) as pipe:
                for i in range(4096):
                    pipe.evalsha(
                        digest,
                        1,
                        db.prefix,
                        "upsert_schedule",
                        json.dumps(
                            dict(
                                id=f"f{i:04}",
                                interval_seconds=60,
                                initial_next_run_at=at,
                            )
                        ),
                    )
                replies = await pipe.execute()
                assert len(replies) == 4096 and all(b'"data":' in r for r in replies)
    else:
        async with db.native() as connection:
            value = EPOCH + timedelta(milliseconds=at) if db.pg else at
            sql = f"""WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<4095)
                INSERT INTO {db.table("schedules")}(id,name,interval_seconds,next_run_at,updated_at)
                SELECT 'f'||CAST(i+1000 AS TEXT),'later',60,?,? FROM n"""
            await connection.execute(
                sql.replace("?", "%s") if db.pg else sql, (value, value)
            )


async def test_C63_due_cursor_ties_and_ineligible_page(case: Case, monkeypatch):
    from jobloom._sql.session import Session

    store, peer = case.store, case.peer
    await future_series(case, await store.now() + 120000)
    due = await store.now() + 1800
    app = dispatcher(store, lambda r: r.schedule.id == "s0065")
    called, pages = [], []
    for i in range(66):
        name = f"s{i:04}"
        if 20 <= i < 42 or i == 65:
            await declare(store, name, at=due)
            continue
        cb = ScheduleDef.every(name, 10)
        await store.upsert_schedule(cb, due)
        if i >= 42:
            await app.register_schedule(cb, lambda: called.append(True))
        if 42 <= i < 64:
            await store.claim_schedule_run(
                name, instance_id="hold", trigger_source="manual", lease_ms=90000
            )

    await case.until(due)
    owner = asyncio.current_task()
    counts, measurements, statements = Counter(), [], []

    def instrument(obj, name, key):
        original = getattr(obj, name)

        async def observed(*args, **kwargs):
            if asyncio.current_task() is owner:
                counts[key] += 1
                if key == "sql" and "ORDER BY next_run_at,id" in args[1]:
                    statements.append(args[1:])
            return await original(*args, **kwargs)

        monkeypatch.setattr(obj, name, observed)

    instrument(store, "now", "clock")
    instrument(store, "list_schedules", "inventory")
    instrument(store, "get_schedule", "lookup")
    instrument(Session, "_query", "sql")
    if hasattr(store, "_link"):
        instrument(store._link, "_send", "redis")

    read = store.list_due_schedules

    async def page(cutoff, *, after, limit):
        rows = await read(cutoff, after=after, limit=limit)
        pages.append((cutoff, after, [row.id for row in rows]))
        return rows

    monkeypatch.setattr(store, "list_due_schedules", page)
    for i, accepted in enumerate((0, 2, 0, 0)):
        counts.clear()
        if case.clock:
            case.clock.ms = due + i
        assert await app.tick() == accepted
        assert len(pages) == i + 1 and not counts["inventory"] and not counts["lookup"]
        measurements.append({"rows": len(pages[-1][2]), **counts})
    await app.shutdown()
    assert called == [True]
    assert pages[0][2] == pages[2][2] == [f"s{i:04}" for i in range(64)]
    assert pages[1] == (pages[0][0], (due, "s0063"), ["s0064", "s0065"])
    assert pages[3] == (pages[2][0], (due, "s0063"), [])
    assert pages[0][1] is pages[2][1] is None
    assert [m.get("clock", 0) for m in measurements] == [1, 2, 1, 0]
    assert all(m.get("sql", m.get("redis", 0)) <= 2 for m in measurements[::2])
    print("due", store.mode.value, json.dumps(measurements, sort_keys=True))
    if hasattr(store, "_session"):
        # Explain the actual query from page two, not a hand-written twin.
        assert len(statements) == 4
        query, args = statements[1]
        async with store._session() as session:
            if session.pg:
                await session.execute(f"ANALYZE {session.schedules}")
            explain = "EXPLAIN " if session.pg else "EXPLAIN QUERY PLAN "
            plan = str(await session.rows(explain + query, *args))
            assert "schedules_seek" in plan and "schedules_due" not in plan
            assert "TEMP B-TREE" not in plan
    assert len(await peer.list_schedule_deliveries("s0065")) == 1
    status, body, _ = await http(app.asgi(), "/api/v1/schedules")
    assert status == 200 and len(body["schedules"]) == 4162
    assert all(
        row.next_run_at > due
        for row in await peer.list_schedules()
        if row.id.startswith("f")
    )
    assert all(row.next_run_at == due for row in await read(due, limit=64))
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await read(due, limit=65)
    # Move a definition behind an unfinished sweep. It is inspected on the
    # next sweep, never by a second read on the current tick.
    tiny = JobLoom(store, schedule_page_size=1)
    await tiny.register_schedule(
        ScheduleDef.every("s0064", 10), lambda: called.append(2)
    )
    assert await tiny.tick() == 0 and pages[-1][2] == ["s0000"]
    await peer.upsert_schedule(ScheduleDef.every("first", 10), due - 1)
    assert await tiny.tick() == 0 and pages[-1][2] == ["s0001"]
    for _ in range(63):
        assert await tiny.tick() == 0
    assert pages[-1][2] == []
    assert await tiny.tick() == 0 and pages[-1][2] == ["first"]
    await tiny.shutdown()


async def test_C64_heterogeneous_callbacks_and_target_policy(case: Case, monkeypatch):
    store = case.store
    with monkeypatch.context() as adapter:
        adapter.setattr(store, "list_due_schedules", None)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await JobLoom(store).register_schedule(
                ScheduleDef.every("unsupported", 10), lambda: None
            )
        assert not await case.peer.list_schedules()
    actors = JobLoom(store), JobLoom(case.peer)
    called = []
    allowed, denied = dispatcher(case.peer), dispatcher(store, lambda _: False)
    state = await declare(store)
    for name, app in zip(("left", "right"), actors, strict=True):
        definition = ScheduleDef.every(name, 10)
        await store.upsert_schedule(definition, state.next_run_at)

        def callback(value=name):
            called.append(value)

        await app.register_schedule(definition, callback)
    await case.until(state.next_run_at)
    assert await denied.tick() == 0
    with pytest.raises(JobLoomError, match="forbidden"):
        await manual(denied)
    assert await asyncio.gather(*(a.tick() for a in actors)) == [1, 1]
    for app in actors:
        await app.shutdown()
        assert app.health()["leadership"] == "single"
    assert sorted(called) == ["left", "right"]
    assert await allowed.tick() == 1 and await allowed.tick() == 0
    assert len(await store.list_jobs()) == 1
    # Policy code is outside the authority lock. An edit during evaluation
    # must invalidate the prior approval, not deliver a different target.
    changed = await declare(store, "changed")
    await case.until(changed.next_run_at)

    async def swap(req):
        assert req.target == TARGET
        await declare(
            case.peer, "changed", revision=1, target=EnqueueTarget("other", "unsafe")
        )
        return True

    assert await dispatcher(store, swap).tick() == 0
    assert await store.list_schedule_deliveries("changed") == []


async def test_idle_leader_survives_slow_page_and_stops_before_next_dispatch():
    store = MemoryBackend()
    app = dispatcher(
        store, dispatch_leader=True, leader_ttl_ms=300, scheduler_interval_ms=50
    )
    await declare(store, mode="leader", at=await store.now() + 50)
    read = store.list_due_schedules
    observed = asyncio.Event()
    release = asyncio.Event()

    async def slow(*args, **kwargs):
        rows = await read(*args, **kwargs)
        observed.set()
        await release.wait()
        return rows

    store.list_due_schedules = slow
    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    try:
        await asyncio.wait_for(observed.wait(), 2)
        first = app._scheduler._guard
        await asyncio.sleep(0.45)
        assert app._scheduler._guard.generation == first.generation
        assert app._scheduler._guard.expires_at > first.expires_at
        assert await store.try_acquire("scheduler", "rival", 1000) is None
    finally:
        stop.set()
        release.set()
        await asyncio.wait_for(runtime, 2)
    assert not app._background and not await store.list_jobs()


async def test_unsupported_dispatch_rejects_before_writing():
    store = MemoryBackend()
    store.declare_schedule = None
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await dispatcher(store).declare_schedule(
            ScheduleDef.every("new", 1), TARGET, expected_revision=0
        )
    assert not await store.list_schedules()


async def test_sweep_continues_after_last_inspected_row_on_failure_and_stops_on_shutdown():
    clock = 100
    store = MemoryBackend(clock=lambda: clock)
    for name in "abcd":
        await declare(store, name, at=110)
    clock = 110
    reads, writes = [], []
    page, dispatch = store.list_due_schedules, store.dispatch_schedule

    async def observe(cutoff, **kwargs):
        reads.append((cutoff, kwargs["after"]))
        return await page(cutoff, **kwargs)

    async def inject(identifier, **kwargs):
        writes.append(identifier)
        if identifier == "b":
            raise JobLoomError("outcome_unknown")
        return await dispatch(identifier, **kwargs)

    store.list_due_schedules = observe
    store.dispatch_schedule = inject
    app = dispatcher(store)
    with pytest.raises(JobLoomError, match="outcome_unknown"):
        await app.tick()
    assert writes == ["a", "b"]
    clock = 120
    assert await app.tick() == 2 and writes == ["a", "b", "c", "d"]
    assert reads == [(110, None), (110, (110, "b"))]
    stop = asyncio.Event()

    async def deny_after_stop(_):
        stop.set()
        return True

    stopping = dispatcher(store, deny_after_stop)
    stopping._stop = stop
    assert await stopping.tick() == 0
    assert writes == ["a", "b", "c", "d"] and reads[-1] == (120, None)
    assert not await store.list_schedule_deliveries("b")


async def test_blocking_policy_cannot_starve_leader_renewal():
    import time

    store = MemoryBackend()
    state = await declare(store, mode="leader", at=await store.now() + 70)
    await Case(store, store, 0).until(state.next_run_at)

    def blocking(_):
        time.sleep(0.5)
        return True

    app = dispatcher(
        store,
        blocking,
        dispatch_leader=True,
        leader_ttl_ms=300,
        scheduler_interval_ms=60,
    )
    try:
        assert await app.tick() == 1 and app.health()["leadership"] == "leader"
        assert len(await store.list_jobs(queue="bulk")) == 1
    finally:
        await app.shutdown()


async def test_shutdown_fences_foreground_tick_awaiting_authorization():
    store = MemoryBackend()
    state = await declare(store, at=await store.now() + 80)
    await Case(store, store, 0).until(state.next_run_at)
    observed, resume = asyncio.Event(), asyncio.Event()

    async def slow(_):
        observed.set()
        await resume.wait()
        return True

    app = dispatcher(store, slow)
    task = asyncio.create_task(app.tick())
    try:
        await asyncio.wait_for(observed.wait(), 2)
        await app.shutdown()
    finally:
        resume.set()
    assert await task == 0
    assert not await store.list_jobs()
    assert (await store.get_schedule(state.id)).next_run_at == state.next_run_at


async def test_last_leader_callback_retires_its_term():
    store = MemoryBackend()
    app = JobLoom(store)
    await app.register_schedule(
        ScheduleDef.every("leader", 10, mode="leader"), lambda: None
    )
    assert await app.tick() == 0 and app.health()["leadership"] == "leader"
    await app.unregister_schedule("leader", expected_revision=1)
    assert app.health()["leadership"] == "single"
    assert await store.try_acquire("scheduler", "peer", 1000) is not None


async def test_bounded_manual_receipts_do_not_delete_dispatched_jobs(case: Case):
    scheduler = dispatcher(case.store)
    await declare(case.store)
    for i in range(101):
        await manual(scheduler, request=f"{i:032x}")
    retained = await case.peer.list_schedule_deliveries("s", limit=200)
    assert len(retained) == 100 and retained[-1].id == "srun_" + f"{1:032x}"
    assert len(await case.peer.list_jobs(queue="bulk", limit=200)) == 101
    assert len(await case.store.list_schedule_runs("s", limit=200)) == 100


async def test_calendar_aliases_and_unsupported_rows_do_not_poison_due_page(case: Case):
    store, peer = case.store, case.peer
    approvals, errors = [], []

    def policy(req):
        approvals.append((req.schedule.id, req.schedule.timezone))
        return True

    app = dispatcher(peer, policy, observer=errors.append)
    due = await store.now() + 450
    await declare(store, "a", at=due)
    await declare(store, "z", at=due)
    for name in ("b", "c"):
        definition = ScheduleDef.every(name, 60, timezone="US/Pacific")
        await store.upsert_schedule(definition, due)
        await app.register_schedule(definition, lambda: None)
    for name, zone in zip(
        "abcz", ("CST", "Legacy/Unknown", "US/Pacific", "asia/shanghai"), strict=True
    ):
        await edit_stored(case, "schedules", name, "timezone", zone)
    valid, legacy = "15-59/20 9 * * 1-5", "15/20 9 * * 1-5"
    await store.declare_schedule(
        ScheduleDef.cron("d", valid), TARGET, due, expected_revision=0
    )
    cb = ScheduleDef.cron("e", valid)
    await store.upsert_schedule(cb, due)
    await app.register_schedule(cb, lambda: None)
    for key in "de":
        await edit_stored(case, "schedules", key, "cron_expr", legacy)
    expected = [
        "CST",
        "Legacy/Unknown",
        "America/Los_Angeles",
        "UTC",
        "UTC",
        "Asia/Shanghai",
    ]
    assert [s.timezone for s in await peer.list_schedules()] == expected
    assert [
        s.schedule.timezone for s in await app.list_schedule_definitions()
    ] == expected
    rebound = await peer.upsert_schedule(
        ScheduleDef.every("c", 60, timezone="America/Los_Angeles"), due + 60000
    )
    assert (rebound.revision, rebound.next_run_at) == (1, due)
    for key in "ad":
        with pytest.raises(JobLoomError, match=STALE):
            await manual(app, key)
    for key in "be":
        with pytest.raises(JobLoomError, match=STALE):
            await app.trigger_schedule_now(key)
    await case.until(due)
    errors.clear()
    assert await app.tick() == 2
    assert approvals == [("z", "Asia/Shanghai")]
    assert [e.code for e in errors if e.kind == "error"] == [STALE] * 4
    for key in "abde":
        state = await peer.get_schedule(key)
        assert (state.revision, state.next_run_at) == (1, due)
        if key in "de":
            assert state.cron_expr == legacy
            assert not await peer.list_schedule_runs(key)
    assert len(await peer.list_jobs()) == 1
    assert len(await peer.list_schedule_runs("c")) == 1

    fixed = ScheduleDef.every("a", 60, timezone="asia/shanghai")
    denied = dispatcher(peer, lambda r: r.schedule.timezone != "CST")
    with pytest.raises(JobLoomError, match="forbidden"):
        await denied.declare_schedule(fixed, TARGET, expected_revision=1)
    repaired = await app.declare_schedule(fixed, TARGET, expected_revision=1)
    assert (repaired.revision, repaired.schedule.timezone) == (2, "Asia/Shanghai")
    assert sorted(approvals[-2:]) == [("a", "Asia/Shanghai"), ("a", "CST")]
    fixed = ScheduleDef.cron("d", valid)
    denied = dispatcher(peer, lambda r: r.schedule.cron_expr != legacy)
    with pytest.raises(JobLoomError, match="forbidden"):
        await denied.declare_schedule(fixed, TARGET, expected_revision=1)
    repaired = await app.declare_schedule(fixed, TARGET, expected_revision=1)
    assert (repaired.revision, repaired.schedule.cron_expr) == (2, valid)


async def test_cancelled_policy_child_does_not_retire_the_scheduler():
    clock = Clock()
    store = MemoryBackend(clock=clock)
    stop = asyncio.Event()
    events = []

    async def approve(req):
        if req.schedule.id == "a":
            child = asyncio.create_task(asyncio.sleep(0))
            child.cancel()
            await child
        return True

    def observe(event):
        events.append((event.kind, event.code))
        if event.kind == "schedule_settled":
            stop.set()

    app = dispatcher(store, approve, scheduler_only=True, observer=observe)
    first = await declare(store, "a")
    await declare(store, "b")
    clock.ms = first.next_run_at
    await asyncio.wait_for(app.start(stop), 2)
    assert events == [("error", "forbidden"), ("schedule_settled", None)]
    assert (await store.get_schedule("a")).next_run_at == first.next_run_at
    assert not await store.list_schedule_deliveries("a")
    assert len(await store.list_schedule_deliveries("b")) == 1


async def test_cancelling_tick_propagates_to_pending_policy():
    clock = Clock()
    store = MemoryBackend(clock=clock)
    clock.ms = (await declare(store)).next_run_at
    entered, cancelled = asyncio.Event(), asyncio.Event()

    async def approve(_):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    task = asyncio.create_task(dispatcher(store, approve).tick())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 1)
    assert cancelled.is_set()
    assert not await store.list_jobs()
