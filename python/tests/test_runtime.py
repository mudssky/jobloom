"""Supervision, handler isolation, cadence and progress rendering."""

import asyncio
import importlib.util
import io
import time

import pytest

from jobloom import (
    CachePolicy,
    ExecutionResult,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    Observation,
    ProgressReporter,
    RateLimitPolicy,
    RetryPolicy,
    ScheduleDef,
)
from jobloom.execution import retry_delay

from .support import T0, Clock


@pytest.mark.asyncio
async def test_decorators_are_lazy_and_match_explicit_registration():
    db = MemoryBackend(clock=lambda: T0)
    app = JobLoom(db)
    seen = []

    @app.task("refresh", retry=RetryPolicy(max_attempts=5))
    def task(job):
        seen.append(job.payload_json)
        return {"ok": True}

    @app.schedule(id="cron", cron_expr="*/5 * * * *")
    async def cron():
        return "done"

    @app.schedule(ScheduleDef.every("fail", 5))
    async def fail():
        raise RuntimeError("PRIVATE")

    assert await db.list_schedules() == []
    await app.prepare()
    states = await db.list_schedules()
    assert [(s.id, s.next_run_at) for s in states] == [
        ("cron", T0 + 300000),
        ("fail", T0 + 5000),
    ]
    assert (await app.trigger_schedule_now("cron")).summary == "done"
    assert (await app.trigger_schedule_now("fail")).status == "failed"
    with pytest.raises(JobLoomError, match="already_exists"):
        app.register_job("refresh", task)
    with pytest.raises(JobLoomError, match="already_exists"):
        app.schedule("cron", interval_seconds=1)(cron)
    job = (await app.enqueue("refresh", 42)).job
    override = (await app.enqueue("refresh", 0, max_attempts=2, run_at=T0 + 10)).job
    assert (job.max_attempts, override.max_attempts) == (5, 2)
    assert await app.run_once() == 1 and seen == [42]
    assert (await db.get_job(job.id)).result_json == {"ok": True}
    await app.shutdown()


@pytest.mark.asyncio
async def test_job_heartbeat_runs_while_callback_mutates_snapshot():
    class Counting(MemoryBackend):
        beats = 0

        async def heartbeat(self, *args, **kwargs):
            await super().heartbeat(*args, **kwargs)
            self.beats += 1

    db = Counting()
    app = JobLoom(db, lease_ms=150)

    @app.task(cache=CachePolicy(True, 60))
    def fetch(job):
        job.id = "other"
        job.fencing_token = 0
        job.cache_key = "v1:other"
        job.payload_json.clear()
        time.sleep(0.32)
        return {"ok": True}

    j = (await app.enqueue("fetch", {"size": 1}, cache_key="v1:original")).job
    assert await asyncio.wait_for(app.run_once(), 2) == 1
    row = await db.get_job(j.id)
    assert (
        row.status == "completed" and row.payload_json == {"size": 1} and db.beats >= 3
    )
    assert (await db.cache_get("v1:original")).value_json == {"ok": True}
    assert await db.cache_get("v1:other") is None


@pytest.mark.asyncio
async def test_lost_worker_cannot_ack_or_publish_even_if_it_ignores_cancellation():
    app = JobLoom(lease_ms=120)
    started, cancelled = asyncio.Event(), asyncio.Event()

    @app.task(cache=CachePolicy(True, 60))
    async def fetch(job):
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            return {"late": True}

    j = (await app.enqueue("fetch", cache_key="v1:work")).job
    worker = asyncio.create_task(app.run_once())
    await asyncio.wait_for(started.wait(), 1)
    await app.backend.cancel_job(j.id)
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await asyncio.wait_for(worker, 1)
    await asyncio.wait_for(cancelled.wait(), 1)
    row = await app.backend.get_job(j.id)
    assert row.status == "cancelled" and row.result_json is None
    assert await app.backend.cache_get("v1:work") is None
    assert app.observe().empty()


@pytest.mark.asyncio
async def test_uncertain_confirmation_is_not_replayed_or_counted():
    class DropReply(MemoryBackend):
        async def complete(self, *args, **kwargs):
            await super().complete(*args, **kwargs)
            raise JobLoomError("outcome_unknown")

    app = JobLoom(DropReply())
    calls = []

    @app.task(cache=CachePolicy(True, 20))
    async def fetch(job):
        calls.append(job.id)
        return 1

    j = (await app.enqueue("fetch", cache_key="v1:key")).job
    with pytest.raises(JobLoomError, match="outcome_unknown"):
        await app.run_once()
    assert await app.run_once() == 0
    assert calls == [j.id] and (await app.backend.get_job(j.id)).status == "completed"
    assert await app.backend.cache_get("v1:key") is None
    assert app.observe().empty()


@pytest.mark.asyncio
async def test_scheduler_only_signals_once_without_waiter_or_completed_tick():
    class Startup(asyncio.Event):
        calls = 0

        def set(self):
            self.calls += 1
            super().set()

    app = JobLoom(scheduler_only=True)
    started, stop, ticking = Startup(), asyncio.Event(), asyncio.Event()

    async def blocked_tick():
        ticking.set()
        await stop.wait()
        return 0

    app.tick = blocked_tick
    runtime = asyncio.create_task(app.start(stop, started=started))
    try:
        await asyncio.wait_for(ticking.wait(), 2)
        assert started.is_set() and not runtime.done()
        assert not await app.list_workers()
    finally:
        stop.set()
        await asyncio.wait_for(runtime, 2)
    assert started.calls == 1
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await asyncio.wait_for(app.start(started=started), 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["shutdown", "cancel"])
async def test_stop_joins_initial_config_read_and_discards_late_result(action):
    app = JobLoom()
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    started, changes = asyncio.Event(), []
    app.on_config_change("runtime", changes.append)
    read = app.backend.get_config
    scopes = []

    async def blocked(*args, **kwargs):
        scopes.append(args[0])
        if not entered.is_set():
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()  # driver finishes cleanup with a late reply
        return await read(*args, **kwargs)

    app.backend.get_config = blocked
    runtime = asyncio.create_task(app.start(started=started))
    await asyncio.wait_for(entered.wait(), 2)
    shutdown = None
    if action == "cancel":
        runtime.cancel()
    else:
        shutdown = asyncio.create_task(app.shutdown())
    try:
        await asyncio.wait_for(cancelled.wait(), 2)
        assert not runtime.done() and (shutdown is None or not shutdown.done())
    finally:
        release.set()
        if shutdown is None:
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(runtime, 2)
        else:
            await asyncio.wait_for(asyncio.gather(runtime, shutdown), 2)
    assert not started.is_set() and not changes and not app._background
    assert scopes == ["global"]
    assert not await app.list_workers()
    runtime = asyncio.create_task(app.start(started=started))
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert len(changes) == 1 and app._worker_registered
    finally:
        await asyncio.wait_for(app.shutdown(), 2)
        await asyncio.wait_for(runtime, 2)


@pytest.mark.asyncio
async def test_stop_during_initial_config_callback_joins_without_registering():
    app = JobLoom()
    stop, started, completed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def changed(config):
        stop.set()
        await asyncio.sleep(0)
        completed.set()

    app.on_config_change("runtime", changed)
    await asyncio.wait_for(app.start(stop, started=started), 2)
    assert completed.is_set() and not started.is_set()
    assert not await app.list_workers() and not app._background


@pytest.mark.asyncio
async def test_stop_during_worker_registration_prevents_start_notification():
    app = JobLoom()
    started, stop = asyncio.Event(), asyncio.Event()
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await asyncio.wait_for(app.start(stop, started=stop), 2)

    async def interrupted(*args, **kwargs):
        stop.set()
        raise JobLoomError("backend_unavailable")

    app.backend.upsert_worker = interrupted
    await asyncio.wait_for(app.start(stop, started=started), 2)
    assert not started.is_set() and not app._background


@pytest.mark.asyncio
async def test_start_drains_and_stops_admission_before_returning():
    app = JobLoom(poll_interval_ms=5)
    entered, finish, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()

    @app.task()
    async def fetch(job):
        entered.set()
        await finish.wait()

    first = (await app.enqueue("fetch", priority=100)).job
    second = (await app.enqueue("fetch")).job
    running = asyncio.create_task(app.start(stop))
    await asyncio.wait_for(entered.wait(), 1)
    with pytest.raises(JobLoomError, match="already_exists"):
        await app.start()
    stop.set()
    await asyncio.sleep(0.01)
    assert not running.done()
    finish.set()
    await asyncio.wait_for(running, 1)
    assert (await app.backend.get_job(first.id)).status == "completed"
    assert (await app.backend.get_job(second.id)).status == "pending"
    assert await app.run_once() == 1


@pytest.mark.asyncio
async def test_shutdown_timeout_leaves_unacknowledged_job_for_rescue():
    clock = Clock()
    backend = MemoryBackend(clock=clock)
    app = JobLoom(backend, shutdown_timeout_ms=30, lease_ms=3000)
    started, cancelled = asyncio.Event(), asyncio.Event()

    @app.task()
    async def fetch(job):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    job = (await app.enqueue("fetch")).job
    running = asyncio.create_task(app.start())
    await asyncio.wait_for(started.wait(), 1)
    await asyncio.wait_for(app.shutdown(), 1)
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await running
    await asyncio.wait_for(cancelled.wait(), 1)
    assert (await backend.get_job(job.id)).status == "running"
    clock.ms += 3000
    assert await backend.rescue_expired_leases() == [job.id]


@pytest.mark.asyncio
async def test_blocked_draining_heartbeat_does_not_extend_handler_grace():
    app = JobLoom(shutdown_timeout_ms=30)
    entered, cancelled = asyncio.Event(), asyncio.Event()
    draining, release = asyncio.Event(), asyncio.Event()
    heartbeat = app.backend.heartbeat_worker

    async def blocked(*args, **kwargs):
        draining.set()
        await release.wait()
        return await heartbeat(*args, **kwargs)

    @app.task()
    async def fetch(job):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    app.backend.heartbeat_worker = blocked
    job = (await app.enqueue("fetch")).job
    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    await asyncio.wait_for(entered.wait(), 2)
    stop.set()
    try:
        await asyncio.wait_for(draining.wait(), 2)
        await asyncio.wait_for(cancelled.wait(), 2)
        assert not runtime.done() and app._worker_registered
    finally:
        release.set()
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await asyncio.wait_for(runtime, 2)
    assert not app._background and not app._worker_registered
    assert (await app.list_workers())[0].status == "offline"
    assert (await app.backend.get_job(job.id)).status == "running"


@pytest.mark.asyncio
async def test_blocked_manual_admission_obeys_shutdown_deadline():
    entered = asyncio.Event()

    class Blocked(MemoryBackend):
        async def claim_schedule_run(self, *args, **kwargs):
            entered.set()
            await asyncio.Event().wait()

    app = JobLoom(Blocked(), shutdown_timeout_ms=20)
    await app.register_schedule(ScheduleDef.every("blocked", 1), lambda: None)
    request = asyncio.create_task(app.accept_schedule_now("blocked"))
    await asyncio.wait_for(entered.wait(), 1)
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await asyncio.wait_for(app.shutdown(), 1)
    with pytest.raises(asyncio.CancelledError):
        await request


@pytest.mark.asyncio
async def test_shared_gate_cache_ttl_and_observer_failures():
    seen = []

    def observer(event):
        seen.append(event)
        raise RuntimeError("PRIVATE")

    app = JobLoom(observer=observer, concurrency=2)
    gate = RateLimitPolicy("shared", 1, 40)
    active = 0
    starts = []

    async def work(job):
        nonlocal active
        starts.append(time.monotonic())
        active += 1
        assert active == 1
        await asyncio.sleep(0.02)
        active -= 1
        return ExecutionResult.completed(None)

    for typ in ("fetch", "scrape"):
        app.register_job(typ, work, limit=gate, cache=CachePolicy(True, 30))
        await app.enqueue(typ, cache_key="v1:" + typ)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        app.register_job("bad", work, limit=RateLimitPolicy("shared", 2))
    assert await asyncio.gather(app.run_once(), app.run_once()) == [1, 1]
    assert len(starts) == 2 and starts[1] - starts[0] >= 0.04
    await app.enqueue("fetch", cache_key="v1:fetch")
    assert await app.run_once() == 1 and len(starts) == 2
    assert all(e.kind == "job_settled" and e.status == "completed" for e in seen)
    assert [event.cache_hit for event in seen] == [False, False, True]


@pytest.mark.asyncio
async def test_schedule_renewal_leader_role_and_stale_guard():
    clock = Clock()
    db = MemoryBackend(clock=clock)
    calls = []
    first = JobLoom(db, instance_id="first")
    peer = JobLoom(db, instance_id="peer")
    definition = ScheduleDef.every("sync", 5, mode="leader")

    async def callback():
        calls.append(True)

    for app in (first, peer):
        await app.register_schedule(definition, callback)
    clock.ms += 5000
    assert await first.tick() == 1 and await peer.tick() == 0
    assert (
        first.health()["leadership"] == "leader"
        and peer.health()["leadership"] == "standby"
    )
    await first.shutdown()
    clock.ms += 5000
    assert await peer.tick() == 1
    await peer.shutdown()
    assert len(calls) == 2 and len(await db.list_schedule_runs("sync")) == 2
    old = await db.try_acquire("scheduler", "first", 50)
    assert old is not None
    clock.ms += 50
    new = await db.try_acquire("scheduler", "first", 10000)
    assert old.lost.is_set() and new.generation > old.generation
    assert await db.renew(old, 10000) is None and not await db.release(old)
    clock.ms += 4950
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await db.claim_schedule_run(
            "sync",
            instance_id="first",
            trigger_source="schedule",
            scheduled_for=clock.ms,
            next_run_at=clock.ms + 5000,
            expected_revision=1,
            leader=old,
        )
    assert await db.release(new)


@pytest.mark.asyncio
async def test_automatic_execution_renews_and_runtime_is_cancellable():
    app = JobLoom(lease_ms=120, scheduler_interval_ms=10, rescue_interval_ms=10)
    fired = asyncio.Event()

    async def callback():
        fired.set()
        await asyncio.sleep(0.27)

    definition = ScheduleDef.every("work", 60)
    await app.backend.upsert_schedule(definition, await app.backend.now())
    await app.register_schedule(definition, callback)
    runtime = asyncio.create_task(app.start())
    try:
        await asyncio.wait_for(fired.wait(), 1)
        event = await asyncio.wait_for(app.observe().get(), 2)
        assert (event.kind, event.status) == ("schedule_settled", "completed")
    finally:
        runtime.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runtime
    (row,) = await app.backend.list_schedule_runs("work")
    assert row.duration_ms >= 240 and row.status == "completed"


@pytest.mark.asyncio
async def test_policy_budget_delay_and_permanent_failure():
    clock = Clock()
    db = MemoryBackend(clock=clock)
    app = JobLoom(db)

    @app.task(
        retry=RetryPolicy(
            max_attempts=4, base_delay_ms=12, max_delay_ms=20, jitter_ms=0
        )
    )
    async def fetch(job):
        if job.attempts == 1:
            raise RuntimeError("PRIVATE")
        if job.attempts == 2:
            return ExecutionResult.retry("again")
        return ExecutionResult.failed("no retry")

    j = (await app.enqueue("fetch")).job
    for delay in (12, 20):
        assert await app.run_once() == 1
        row = await db.get_job(j.id)
        assert row.run_at == clock.ms + delay and row.status == "retry_wait"
        assert "PRIVATE" not in row.last_error_message
        clock.ms += delay
    assert await app.run_once() == 1
    row = await db.get_job(j.id)
    assert (row.attempts, row.status) == (3, "dead")


def test_policy_bounds_and_progress_are_independent_of_payload():
    policy = RetryPolicy(base_delay_ms=1, max_delay_ms=100, jitter_ms=0)
    assert retry_delay(policy, 2**31 - 1) == 100
    assert (
        retry_delay(
            RetryPolicy(backoff_mode="fixed", base_delay_ms=15, jitter_ms=0), 50
        )
        == 15
    )
    for bad in (
        {"lease_ms": 2},
        {"concurrency": 0},
        {"leader_ttl_ms": 1},
        {"poll_interval_ms": 0},
    ):
        with pytest.raises(JobLoomError):
            JobLoom(**bad)
    plain = io.StringIO()
    reporter = ProgressReporter(plain)
    reporter(Observation("job_settled", status="completed", cache_hit=True))
    reporter(Observation("PRIVATE", status="PRIVATE", code="PRIVATE"))
    assert (
        plain.getvalue()
        == "event=job_settled status=completed cache_hit=true\nevent=error\n"
    )

    class TTY(io.StringIO):
        def isatty(self):
            return True

    terminal = TTY()
    tty = ProgressReporter(terminal)
    tty(Observation("rescued", count=2))
    assert "event=rescued" in terminal.getvalue() and "count=2" in terminal.getvalue()
    if importlib.util.find_spec("rich") is not None:
        assert tty._console is not None


@pytest.mark.asyncio
async def test_cancelled_child_does_not_retire_the_only_worker():
    clock = Clock()
    stop = asyncio.Event()
    events = []

    def observe(event):
        events.append(event)
        if event.kind == "job_settled":
            stop.set()

    app = JobLoom(MemoryBackend(clock=clock), observer=observe, poll_interval_ms=5)
    monitor = app.monitor()

    @app.task()
    async def work(job):
        if job.payload_json == "first":
            child = asyncio.create_task(asyncio.sleep(0))
            child.cancel()
            await child
        return "ok"

    first = (await app.enqueue("work", "first", priority=1)).job
    second = (await app.enqueue("work", "second")).job
    await asyncio.wait_for(app.start(stop), 2)
    assert events[0] == Observation("error", code="internal_error")
    assert len(events) == 2 and events[1].status == "completed"
    assert (await app.backend.get_job(second.id)).result_json == "ok"
    row = await app.backend.get_job(first.id)
    assert (row.status, row.attempts) == ("running", 1)
    assert "jobloom_job_duration_seconds_count 1\n" in await monitor.metrics()
    clock.ms += app.lease_ms
    assert await app.backend.rescue_expired_leases() == [first.id]


@pytest.mark.asyncio
async def test_cancelling_run_once_still_cancels_the_handler():
    app = JobLoom()
    entered, cancelled = asyncio.Event(), asyncio.Event()

    @app.task()
    async def work(job):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    job = (await app.enqueue("work")).job
    task = asyncio.create_task(app.run_once())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 1)
    await asyncio.wait_for(cancelled.wait(), 1)
    assert (await app.backend.get_job(job.id)).status == "running"
