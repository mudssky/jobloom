"""Authenticated live samples and isolated streams, independent of lossy diagnostics."""

import asyncio
import json
import secrets
from unittest.mock import AsyncMock

import pytest

from jobloom import (
    CachePolicy,
    ExecutionResult,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    Observation,
    ScheduleDef,
    bearer_auth,
)

from .dispatch_support import dispatcher
from .monitor_support import capture
from .support import Clock, http

pytestmark = pytest.mark.asyncio


def scope(token, resource="events"):
    return {
        "type": "http",
        "method": "GET",
        "root_path": "/mounted",
        "path": "/mounted/api/v1/" + resource,
        "raw_path": ("/mounted/api/v1/" + resource).encode(),
        "headers": [(b"authorization", b"Bearer " + token.encode())],
    }


async def scrape(handler, token):
    messages = []

    async def send(msg):
        messages.append(msg)

    async def receive():
        raise AssertionError("a scrape needs no request body")

    await handler(scope(token, "metrics"), receive, send)
    start, end = messages
    headers = dict(start["headers"])
    assert start["status"] == 200 and headers[b"cache-control"] == b"no-store"
    assert headers[b"content-type"] == b"text/plain; version=0.0.4; charset=utf-8"
    assert b"access-control-allow-origin" not in headers
    return end["body"]


class Stream:
    def __init__(self, handler, token, slow=False):
        self.incoming = asyncio.Queue()
        self.outgoing = asyncio.Queue()
        self.incoming.put_nowait({"type": "http.request", "body": b""})
        self.task = asyncio.create_task(
            handler(scope(token), self.incoming.get, self.send)
        )
        self.slow = slow

    async def send(self, msg):
        await self.outgoing.put(msg)
        if self.slow and msg["type"] == "http.response.body":
            await asyncio.Event().wait()

    async def read(self):
        return await asyncio.wait_for(self.outgoing.get(), 2)

    async def ready(self):
        start = await self.read()
        headers = dict(start["headers"])
        assert start["status"] == 200 and headers[b"content-type"].startswith(
            b"text/event-stream"
        )
        assert (
            headers[b"cache-control"] == b"no-store"
            and b"access-control-allow-origin" not in headers
        )
        msg = await self.read()
        assert msg["body"] == b": ready\n\n" and msg["more_body"]
        return msg["body"]

    async def disconnect(self):
        self.incoming.put_nowait({"type": "http.disconnect"})
        await asyncio.wait_for(self.task, 2)


async def test_per_attempt_wait_retry_and_confirmed_cache_hit():
    clock = Clock()
    store = MemoryBackend(clock=clock)
    app = JobLoom(store, queue="PRIVATE-q", service_name="PRIVATE-SERVICE")
    monitor = app.monitor()
    initial = await monitor.metrics()
    calls = []

    @app.task("PRIVATE-task", cache=CachePolicy(True, 60))
    async def fetch(job):
        assert job.trace_parent == "PRIVATE-trace"
        calls.append(job.id)
        clock.ms += 3000
        if job.attempts == 1:
            return ExecutionResult.retry("PRIVATE-error", retry_after_ms=1000)
        return "PRIVATE-result"

    for name, delta in (("early", 1000), ("late", 4000)):
        await store.upsert_schedule(ScheduleDef.every(name, 60), clock.ms + delta)
    await store.pause_schedule("early")

    async def enqueue(at):
        await app.enqueue(
            "PRIVATE-task",
            "PRIVATE-input",
            queue="PRIVATE-q",
            trace_parent="PRIVATE-trace",
            cache_key="PRIVATE-cache",
            run_at=at,
        )

    await enqueue(clock.ms)
    await enqueue(clock.ms + 3600000)
    clock.ms += 2000
    assert await app.run_once() == 1
    assert "jobloom_queue_depth 2\n" in await monitor.metrics()
    clock.ms += 6000
    assert await app.run_once() == 1
    await enqueue(clock.ms)
    assert await app.run_once() == 1 and len(calls) == 2
    token = secrets.token_urlsafe()
    data = await scrape(app.monitor().asgi(authorize=bearer_auth(token)), token)
    text = data.decode()
    for line in (
        "jobloom_queue_wait_seconds_sum 7",
        "jobloom_queue_wait_seconds_count 3",
        'jobloom_queue_wait_seconds_bucket{le="1"} 1',
        'jobloom_queue_wait_seconds_bucket{le="10"} 3',
        "jobloom_job_duration_seconds_sum 6",
        "jobloom_job_duration_seconds_count 3",
        "jobloom_queue_depth 1",
        "jobloom_schedule_lag_seconds 10",
        "jobloom_scheduler_scan_in_progress_seconds 0",
        "jobloom_scheduler_consecutive_failures 0",
    ):
        assert line in text.splitlines()
    assert (
        text == await monitor.metrics()
        and initial == await JobLoom().monitor().metrics()
    )
    assert text.count("# TYPE ") == 9 and text.endswith("\n")
    assert (
        token not in text
        and "PRIVATE" not in text
        and all(k not in text for k in calls)
    )
    assert all("{" not in line or '{le="' in line for line in text.splitlines())
    capture("metrics.txt", data)


async def scan_progress(monitor):
    samples = dict(
        line.split()
        for line in (await monitor.metrics()).splitlines()
        if line.startswith("jobloom_scheduler_")
    )
    return (
        float(samples["jobloom_scheduler_scan_in_progress_seconds"]),
        int(samples["jobloom_scheduler_consecutive_failures"]),
    )


async def test_managed_scan_blocked_reads_partial_sweep_and_clean_recovery():
    clock = Clock()
    store = MemoryBackend(clock=clock)
    settled = asyncio.Event()

    def observe(event):
        if event.kind == "schedule_settled" and event.status == "failed":
            settled.set()

    app = JobLoom(store, scheduler_only=True, schedule_page_size=1, observer=observe)
    monitor = app.monitor()
    entered, release = asyncio.Event(), asyncio.Event()
    idle, resume = asyncio.Event(), asyncio.Event()
    called, finish = asyncio.Event(), asyncio.Event()
    page, wait = store.list_due_schedules, app._wait_events
    reads = []
    fail_read = True

    async def read(cutoff, **options):
        reads.append(options["after"])
        entered.set()
        await release.wait()
        if fail_read:
            raise JobLoomError("backend_unavailable")
        return await page(cutoff, **options)

    # Drive only the scheduler sleep, so each assertion samples between
    # real managed passes without racing the next poll.
    async def pause(timeout, *events):
        if app._scheduler_wake in events:
            idle.set()
            await wait(None, *events, resume)
            resume.clear()
        else:
            await wait(timeout, *events)

    async def between(failures):
        await asyncio.wait_for(idle.wait(), 2)
        idle.clear()
        assert await scan_progress(monitor) == (0, failures)

    async def handler():
        called.set()
        await finish.wait()
        raise ValueError("business failure")

    state = await app.register_schedule(ScheduleDef.every("cb", 1), handler)
    store.list_due_schedules = read
    app._wait_events = pause
    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        store.now = AsyncMock(wraps=store.now)
        assert "jobloom_schedule_lag_seconds 0\n" in await monitor.metrics()
        store.now.assert_awaited_once()
        first, failures = await scan_progress(monitor)
        await asyncio.sleep(0.01)
        assert (await scan_progress(monitor))[0] > first > 0 and not failures
        assert reads == [None]
        release.set()
        await between(1)
        resume.set()
        await between(2)
        fail_read = False
        resume.set()
        await between(0)

        clock.ms = state.next_run_at
        claim = store.claim_schedule_run
        store.claim_schedule_run = AsyncMock(side_effect=JobLoomError("outcome_unknown"))
        resume.set()
        await between(1)
        store.claim_schedule_run = claim
        resume.set()
        await between(1)  # empty tail after the failed admission
        assert reads[-1] == (clock.ms, "cb")
        resume.set()
        await between(1)  # a full page is not yet a complete sweep
        await asyncio.wait_for(called.wait(), 2)
        resume.set()
        await between(0)
        finish.set()
        await asyncio.wait_for(settled.wait(), 2)
        assert await scan_progress(monitor) == (0, 0)

        fail_read = True
        resume.set()
        await between(1)
        entered.clear()
        release.clear()
        resume.set()
        await asyncio.wait_for(entered.wait(), 2)
        elapsed, failures = await scan_progress(monitor)
        assert elapsed > 0 and failures == 1
    finally:
        stop.set()
        finish.set()
        release.set()
        await asyncio.wait_for(runtime, 2)
    assert await scan_progress(monitor) == (0, 0)
    entered.clear()
    idle.clear()
    release.clear()
    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        elapsed, failures = await scan_progress(monitor)
        assert elapsed > 0 and failures == 0
        release.set()
        await between(1)
        await app.unregister_schedule("cb", expected_revision=state.revision)
        assert await scan_progress(monitor) == (0, 0)
        resume.set()
        await between(0)
    finally:
        stop.set()
        release.set()
        await asyncio.wait_for(runtime, 2)


async def test_scan_includes_cutoff_wait_but_not_election_or_explicit_tick():
    store = MemoryBackend()
    app = dispatcher(store, dispatch_leader=True, scheduler_only=True)
    monitor = app.monitor()
    acquire, now = store.try_acquire, store.now
    electing, elected = asyncio.Event(), asyncio.Event()
    reading, release = asyncio.Event(), asyncio.Event()

    async def elect(*args):
        electing.set()
        await elected.wait()
        return await acquire(*args)

    async def cutoff():
        store.now = now  # scrapes still read their own store clock
        reading.set()
        await release.wait()
        raise JobLoomError("backend_unavailable")

    store.try_acquire = elect
    stop = asyncio.Event()
    runtime = asyncio.create_task(app.start(stop))
    try:
        await asyncio.wait_for(electing.wait(), 2)
        assert await scan_progress(monitor) == (0, 0)
        store.now = cutoff
        elected.set()
        await asyncio.wait_for(reading.wait(), 2)
        assert (await scan_progress(monitor))[0] > 0
        release.set()
        with pytest.raises(JobLoomError):
            store.now = cutoff
            await app.tick()
        assert await scan_progress(monitor) == (0, 1)
    finally:
        stop.set()
        elected.set()
        release.set()
        await asyncio.wait_for(runtime, 2)


@pytest.mark.parametrize("background", [True, False])
async def test_fencing_once_and_no_unconfirmed_duration(background):
    app = JobLoom()
    monitor = app.monitor()

    @app.task()
    async def fetch(job):
        await app.backend.cancel_job(job.id)

    await app.enqueue("fetch")
    if background:
        stop = asyncio.Event()
        task = asyncio.create_task(app.start(stop))
        try:
            event = await asyncio.wait_for(app.observe().get(), 2)
            assert event.code == "fencing_mismatch"
        finally:
            stop.set()
            await asyncio.wait_for(task, 2)
    else:
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await app.run_once()
    text = await monitor.metrics()
    assert "jobloom_queue_wait_seconds_count 1\n" in text
    assert "jobloom_job_duration_seconds_count 0\n" in text
    assert "jobloom_fencing_mismatch_total 1\n" in text


@pytest.mark.parametrize("stage", ["claim", "heartbeat", "complete", "fail_or_retry"])
async def test_worker_storage_failure_is_not_a_business_settlement(stage):
    clock, stop = Clock(), asyncio.Event()
    store = MemoryBackend(clock=clock)
    events = []

    def observe(event):
        events.append(event)
        stop.set()

    app = JobLoom(store, lease_ms=150, observer=observe)
    monitor = app.monitor()
    cancelled = asyncio.Event()

    @app.task()
    async def fetch(job):
        if stage == "heartbeat" and job.attempts == 1:
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        if stage == "fail_or_retry" and job.attempts == 1:
            raise ValueError("handler failed")
        return "ok"

    job = (await app.enqueue("fetch")).job
    original = getattr(store, stage)
    setattr(store, stage, AsyncMock(side_effect=JobLoomError("backend_unavailable")))
    await asyncio.wait_for(app.start(stop), 2)
    assert events == [Observation("error", code="backend_unavailable")]
    assert cancelled.is_set() == (stage == "heartbeat")
    row = await store.get_job(job.id)
    claimed = stage != "claim"
    assert (row.status, row.attempts) == (("running", 1) if claimed else ("pending", 0))
    text = await monitor.metrics()
    assert f"jobloom_queue_wait_seconds_count {int(claimed)}\n" in text
    assert "jobloom_job_duration_seconds_count 0\n" in text
    setattr(store, stage, original)
    clock.ms += app.lease_ms
    assert await store.rescue_expired_leases() == ([job.id] if claimed else [])
    assert await app.run_once() == 1
    assert (await store.get_job(job.id)).result_json == "ok"


@pytest.mark.parametrize("lose_reply", [False, True])
async def test_worker_settlement_reply_during_drain(lose_reply):
    stop, draining = asyncio.Event(), asyncio.Event()
    events = []
    app = JobLoom(observer=events.append)
    monitor = app.monitor()
    complete, presence = app.backend.complete, app.backend.heartbeat_worker

    async def mark_draining(*args, **kwargs):
        if kwargs["status"] == "draining":
            draining.set()
        return await presence(*args, **kwargs)

    async def delayed_reply(*args):
        row = await complete(*args)
        stop.set()
        await draining.wait()  # admission stopped; the committed result is in flight
        if lose_reply:
            raise JobLoomError("outcome_unknown")
        return row

    app.backend.heartbeat_worker = mark_draining
    app.backend.complete = AsyncMock(side_effect=delayed_reply)
    fetch = AsyncMock(return_value="ok")
    app.register_job("fetch", fetch)
    job = (await app.enqueue("fetch")).job
    await asyncio.wait_for(app.start(stop), 2)
    if lose_reply:
        assert events == [Observation("error", code="outcome_unknown")]
    else:
        assert [(e.kind, e.status) for e in events] == [("job_settled", "completed")]
    text = await monitor.metrics()
    assert f"jobloom_job_duration_seconds_count {int(not lose_reply)}\n" in text
    row = await app.backend.get_job(job.id)
    assert (row.status, row.result_json, row.attempts) == ("completed", "ok", 1)
    assert await app.run_once() == 0
    app.backend.complete.assert_awaited_once()
    fetch.assert_awaited_once()


async def test_metrics_health_and_recovery_survive_a_full_diagnostic_queue():
    clock = Clock()
    db = MemoryBackend(clock=clock)
    app = JobLoom(db)
    monitor = app.monitor()
    for _ in range(300):
        app._emit(Observation("leadership", status="PRIVATE"))
    await app.enqueue("job")
    await db.claim("worker", lease_ms=10)
    await db.upsert_schedule(ScheduleDef.every("s", 60), None)
    await db.claim_schedule_run(
        "s", instance_id="i", trigger_source="manual", lease_ms=10
    )
    clock.ms += 10
    await app._reconcile()
    db.degraded = True
    text = await monitor.metrics()
    assert (
        "jobloom_lease_rescued_total 2\n" in text
        and "jobloom_backend_degraded 1\n" in text
    )
    assert "PRIVATE" not in text


async def test_authorization_precedes_subscription_and_every_gauge_read():
    class Broken(MemoryBackend):
        calls = 0

        async def queue_stats(self):
            self.calls += 1
            raise RuntimeError("PRIVATE")

    store = Broken()
    app = JobLoom(store)
    monitor = app.monitor()
    token = secrets.token_urlsafe()
    auth = bearer_auth(token)

    async def deny(scope, permission):
        assert permission == "ops:read"
        raise RuntimeError("PRIVATE")

    for resource in ("metrics", "events"):
        path = "/api/v1/" + resource
        assert (await http(app.asgi(), path))[0] == 404
        for grant, key, status in (
            (None, token, 403),
            (auth, None, 401),
            (auth, "wrong", 401),
            (bearer_auth(token, ("ops:control", "ops:replay")), token, 403),
            (deny, token, 403),
        ):
            code, data, headers = await http(
                monitor.asgi(authorize=grant), path, token=key
            )
            assert code == status and "PRIVATE" not in str(data)
            if code == 401:
                assert headers[b"www-authenticate"] == b"Bearer"
        handler = monitor.asgi(authorize=auth)
        assert (await http(handler, path + "?token=PRIVATE", token=token))[0] == 400
        assert (await http(handler, path, method="POST", token=token))[0] == 404
    assert not store.calls and not monitor._registry.streams
    status, data, _ = await http(handler, "/api/v1/metrics", token=token)
    assert status == 503 and data["code"] == "backend_unavailable" and store.calls == 1
    assert "PRIVATE" not in str(data)


async def test_redactor_is_detached_opt_in_and_never_used_on_the_wire():
    app = JobLoom()
    j = (await app.enqueue("x", {"v": "PRIVATE"})).job
    monitor = app.monitor()
    saved = []

    def redact(snapshot):
        snapshot["v"] = "PRIVATE-projection"
        saved.append(snapshot)
        return snapshot

    handle = monitor.with_payload_redactor(redact)
    assert monitor.private_payload(j) is None
    for fn in (lambda x: 1 / 0, lambda x: object(), lambda x: float("nan")):
        assert monitor.with_payload_redactor(fn).private_payload(j) is None
    result = handle.private_payload(j)
    saved[0].clear()
    assert result == {"v": "PRIVATE-projection"} and j.payload_json == {"v": "PRIVATE"}
    token = secrets.token_urlsafe()
    assert b"PRIVATE" not in await scrape(
        handle.asgi(authorize=bearer_auth(token)), token
    )
    assert len(saved) == 1


async def test_authenticated_sse_after_commit_slow_reader_and_disconnect():
    app = JobLoom(lease_ms=120, instance_id="PRIVATE")
    token = secrets.token_urlsafe()
    monitor = app.monitor()
    adapter = monitor.asgi(authorize=bearer_auth(token))
    left, right, slow = (
        Stream(adapter, token),
        Stream(adapter, token),
        Stream(adapter, token, True),
    )
    started, finish = asyncio.Event(), asyncio.Event()

    @app.task()
    async def fetch(job):
        started.set()
        await finish.wait()
        return "PRIVATE"

    try:
        ready, _, _ = await asyncio.gather(left.ready(), right.ready(), slow.ready())
        job = (await app.enqueue("fetch", "PRIVATE", trace_parent="PRIVATE")).job
        work = asyncio.create_task(app.run_once())
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.sleep(0.21)
        assert (
            left.outgoing.empty()
            and (await app.backend.get_job(job.id)).status == "running"
        )
        finish.set()
        assert await asyncio.wait_for(work, 1) == 1
        a, b = await asyncio.gather(left.read(), right.read())
        assert (
            a["body"]
            == b["body"]
            == b'event: jobloom\ndata: {"spec_version":"v1","kind":"job_settled"}\n\n'
        )
        assert app.observe().get_nowait().kind == "job_settled"
        capture("events.sse", ready + a["body"])
        for kind in ("schedule_settled", "rescued", "leadership", "error"):
            app._emit(Observation(kind, status="PRIVATE", code="PRIVATE"))
            frame = (await left.read())["body"]
            assert json.loads(frame.split(b"data: ")[1]) == {
                "spec_version": "v1",
                "kind": kind,
            }
        app._emit(Observation("PRIVATE"))
        for _ in range(300):
            app._emit(Observation("error", code="PRIVATE"))
        assert max(s.qsize() for s in monitor._registry.streams) == 64
        assert b"PRIVATE" not in (await left.read())["body"]
    finally:
        finish.set()
        await asyncio.gather(*(s.disconnect() for s in (slow, left, right)))
    assert not monitor._registry.streams


async def test_subscription_cap_shared_across_mounts_and_released_on_cancel():
    app = JobLoom()
    token = secrets.token_urlsafe()
    auth = bearer_auth(token)
    streams = [Stream(app.monitor().asgi(authorize=auth), token) for _ in range(32)]
    try:
        await asyncio.gather(*(s.ready() for s in streams))
        status, data, _ = await http(
            app.monitor().asgi(authorize=auth), "/api/v1/events", token=token
        )
        assert status == 429 and data["code"] == "rate_limited"
    finally:
        for stream in streams:
            stream.task.cancel()
        await asyncio.gather(
            *(stream.task for stream in streams), return_exceptions=True
        )
    assert not app.monitor()._registry.streams
