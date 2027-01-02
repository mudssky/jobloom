"""Callback revision fences at registration, managed startup and execution."""

import asyncio
from dataclasses import replace

import pytest

from jobloom import JobLoom, JobLoomError, MemoryBackend, Observation, ScheduleDef

from .dispatch_support import declare
from .support import Case, Clock

pytestmark = pytest.mark.asyncio
STALE = "invalid_state_transition"


async def test_future_callback_conflict_precedes_work_and_allows_restart(case: Case):
    app, peer = JobLoom(case.store), JobLoom(case.peer)
    stop, worked = asyncio.Event(), asyncio.Event()

    @app.task("work")
    async def work(job):
        worked.set()

    queued = await app.enqueue("work")
    old = ScheduleDef.every("future", 3600, mode="leader")
    new = replace(old, interval_seconds=7200, description="private input")
    await app.register_schedule(old, lambda: pytest.fail("stale callback ran"))
    await peer.register_schedule(new, lambda: None)
    await peer.register_schedule(ScheduleDef.every("unbound", 60), lambda: None)
    paused = await case.peer.pause_schedule(old.id)
    assert paused.revision == 2 and paused.next_run_at > await case.peer.now()

    async def rejected(revision):
        started = asyncio.Event()
        with pytest.raises(JobLoomError) as caught:
            await asyncio.wait_for(app.start(stop, started=started), 3)
        assert not started.is_set()
        assert caught.value.code == STALE
        assert f"start callback 'future': bound=1, observed={revision}" in str(
            caught.value
        )
        assert "private input" not in str(caught.value)
        assert not app._background and app._scheduler._guard is None
        assert not await app.list_workers() and not worked.is_set()
        assert (await case.peer.get_job(queued.job.id)).attempts == 0
        assert not await case.peer.list_schedule_runs(old.id)

    await rejected(2)
    assert await case.peer.get_schedule(old.id) == paused
    with pytest.raises(
        JobLoomError, match="manual callback 'future': bound=1, observed=2"
    ):
        await app.trigger_schedule_now(old.id)
    await peer.unregister_schedule(old.id, expected_revision=2)
    await rejected(3)
    await peer.register_schedule(new, lambda: None, expected_revision=3)
    await rejected(4)
    await app.register_schedule(new, lambda: None, expected_revision=4)
    await case.peer.pause_schedule(old.id)
    started = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop, started=started))
    try:
        await asyncio.wait_for(started.wait(), 3)
        assert not runtime.done()
        await asyncio.wait_for(worked.wait(), 3)
    finally:
        stop.set()
        await asyncio.wait_for(runtime, 3)
    assert (await case.peer.get_job(queued.job.id)).attempts == 1


async def test_registration_preserves_binding_and_uncertain_result(monkeypatch):
    store, calls = MemoryBackend(), []
    app = JobLoom(store)
    definition = ScheduleDef.every("cb", 60)
    with monkeypatch.context() as patch:
        patch.setattr(store, "list_due_schedules", None)
        with pytest.raises(
            JobLoomError, match="backend_unavailable.*list_due_schedules"
        ):
            await app.register_schedule(definition, lambda: None)
        assert not await store.list_schedules()
    await app.register_schedule(definition, lambda: calls.append("original"))
    with pytest.raises(
        JobLoomError, match="register callback 'cb': bound=0, observed=1"
    ):
        await app.register_schedule(definition, lambda: None, expected_revision=0)
    await app.trigger_schedule_now("cb")
    assert calls == ["original"]
    write = store.upsert_schedule

    async def lost_reply(*args, **kwargs):
        await write(*args, **kwargs)
        raise JobLoomError("outcome_unknown")

    monkeypatch.setattr(store, "upsert_schedule", lost_reply)
    with pytest.raises(JobLoomError, match="outcome_unknown"):
        await app.register_schedule(
            replace(definition, interval_seconds=20), lambda: None, expected_revision=1
        )
    with pytest.raises(JobLoomError, match="manual.*bound=1, observed=2"):
        await app.trigger_schedule_now("cb")
    assert calls == ["original"]


@pytest.mark.parametrize("failure", ["not_found", "wrong_kind", "backend_unavailable"])
async def test_preflight_rejects_missing_or_wrong_kind_and_preserves_read_errors(
    failure,
):
    store = MemoryBackend()
    app = JobLoom(store)
    await app.register_schedule(ScheduleDef.every("cb", 60), lambda: None)
    read = store.get_schedule

    async def failed(name):
        assert name == "cb"
        if failure == "wrong_kind":
            return replace(await read(name), target_kind="enqueue")
        raise JobLoomError(failure)

    store.get_schedule = failed
    started = asyncio.Event()
    with pytest.raises(JobLoomError) as caught:
        await asyncio.wait_for(app.start(started=started), 2)
    assert not started.is_set()
    assert caught.value.code == (failure if failure == "backend_unavailable" else STALE)
    assert not await app.list_workers() and not app._background
    store.get_schedule = read
    await run_until_registered(app)


async def run_until_registered(app):
    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    try:
        await wait_registered(app)
    finally:
        stop.set()
        await asyncio.wait_for(runtime, 2)


async def wait_registered(app):
    async def ready():
        while not app._worker_registered:
            await asyncio.sleep(0)

    await asyncio.wait_for(ready(), 2)


async def test_preflight_reads_only_local_ids_and_ignores_cursor_advances():
    clock, reads = Clock(), []
    store = MemoryBackend(clock=clock)
    app = JobLoom(store)
    await JobLoom(store).register_schedule(ScheduleDef.every("peer", 60), lambda: None)
    first = await app.register_schedule(ScheduleDef.every("local", 1), lambda: None)
    clock.ms = first.next_run_at
    assert await app.tick() == 1
    await app.shutdown()
    assert (await store.get_schedule("local")).next_run_at > first.next_run_at
    read = store.get_schedule

    async def lookup(name):
        reads.append(name)
        return await read(name)

    async def inventory(*args):
        pytest.fail("preflight must not scan the schedule inventory")

    store.get_schedule = lookup
    store.list_schedules = store.list_schedule_definitions = inventory
    await run_until_registered(app)
    assert reads == ["local"]


@pytest.mark.parametrize("action", ["cancel", "shutdown", "replace", "unbind"])
async def test_preflight_read_can_be_cancelled_or_superseded(action):
    store = MemoryBackend()
    app = JobLoom(store)
    old = ScheduleDef.every("cb", 60)
    new = replace(old, interval_seconds=30)
    await app.register_schedule(old, lambda: None)
    if action == "replace":
        await JobLoom(store).register_schedule(new, lambda: None)
    read = store.get_schedule
    entered, release, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def blocked(name):
        row = await read(name)
        if not entered.is_set():
            entered.set()
            await release.wait()
            if action == "unbind":
                raise JobLoomError("not_found")
        return row

    store.get_schedule = blocked
    started = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop, started=started))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert not started.is_set()
        assert not await app.list_workers() and not app._background
        if action == "cancel":
            runtime.cancel()
            with pytest.raises(asyncio.CancelledError):
                await runtime
        elif action == "shutdown":
            await asyncio.wait_for(app.shutdown(), 2)
        else:
            if action == "replace":
                await app.register_schedule(new, lambda: None, expected_revision=2)
            else:
                await app.unregister_schedule("cb", expected_revision=1)
            release.set()
            await asyncio.wait_for(started.wait(), 2)
            assert app._worker_registered
    finally:
        release.set()
        stop.set()
        if not runtime.cancelled():
            await asyncio.wait_for(runtime, 2)
    assert started.is_set() == (action in ("replace", "unbind"))
    assert not app._background
    await run_until_registered(app)


async def test_due_conflict_reports_without_consuming_or_blocking_other_callbacks():
    clock, calls, events = Clock(), [], []
    store = MemoryBackend(clock=clock)
    completed = asyncio.Event()
    app = JobLoom(store, scheduler_interval_ms=20, observer=events.append)
    monitor = app.monitor()
    stale = ScheduleDef.every("a", 10)
    await app.register_schedule(stale, lambda: calls.append("old"))

    @app.schedule(ScheduleDef.every("b", 10))
    async def other():
        calls.append("ok")
        completed.set()

    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    try:
        await wait_registered(app)
        changed = await JobLoom(store).register_schedule(
            replace(stale, interval_seconds=15), lambda: None
        )
        clock.ms = changed.next_run_at
        await asyncio.wait_for(completed.wait(), 2)
        assert "jobloom_scheduler_consecutive_failures 0\n" in await monitor.metrics()
    finally:
        stop.set()
        await asyncio.wait_for(runtime, 2)
    assert events[0] == Observation("error", code=STALE)
    assert calls == ["ok"]
    assert await store.get_schedule("a") == changed
    assert not await store.list_schedule_runs("a")


async def test_old_page_busy_slot_and_ordinary_cas_loss_are_not_conflicts():
    clock, events = Clock(), []
    store = MemoryBackend(clock=clock)
    app = JobLoom(store, observer=events.append)
    old = ScheduleDef.every("a", 1)
    await app.register_schedule(old, lambda: None)
    await app.register_schedule(ScheduleDef.every("b", 1), lambda: None)
    await app.register_schedule(ScheduleDef.every("c", 1), lambda: None)
    await store.claim_schedule_run("b", instance_id="peer", trigger_source="manual")
    clock.ms += 1000
    page, claim = store.list_due_schedules, store.claim_schedule_run
    attempts = []

    async def old_page(*args, **kwargs):
        rows = await page(*args, **kwargs)
        await app.register_schedule(replace(old, interval_seconds=2), lambda: None)
        return rows

    async def competing_claim(name, **proof):
        attempts.append(name)
        await claim(name, **proof)
        return await claim(name, **proof)

    store.list_due_schedules = old_page
    store.claim_schedule_run = competing_claim
    assert await app.tick() == 0
    assert attempts == ["c"] and not events


@pytest.mark.parametrize("revision", [1, 2, 3])
async def test_callback_binding_never_authorizes_an_enqueue_page(revision):
    clock, events, approvals = Clock(), [], []
    store = MemoryBackend(clock=clock)
    app = JobLoom(
        store,
        observer=events.append,
        dispatch_namespace="local",
        dispatch_policy=lambda req: approvals.append(req) or True,
    )
    await app.register_schedule(ScheduleDef.every("cb", 1), lambda: None)
    current = await app.register_schedule(ScheduleDef.every("cb", 2), lambda: None)
    assert current.revision == 2
    row = await declare(MemoryBackend(clock=clock), "cb")
    clock.ms = row.next_run_at

    async def changed_kind(*args, **kwargs):
        return [replace(row, revision=revision)]

    store.list_due_schedules = changed_kind
    assert await app.tick() == 0 and not approvals
    errors = [Observation("error", code=STALE)] if revision >= current.revision else []
    assert events == errors and not await store.list_jobs()
    assert await store.get_schedule("cb") == current
