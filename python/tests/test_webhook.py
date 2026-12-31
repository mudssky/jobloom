"""Real loopback POSTs only. No browser state, redirects or retries."""

import asyncio
import json
import logging
from collections import deque
from contextlib import suppress
from types import SimpleNamespace

import pytest

from jobloom import (
    ExecutionResult,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    Observation,
    ScheduleDef,
    WebhookConfig,
)

from .monitor_support import capture
from .support import Clock

pytestmark = pytest.mark.asyncio


class Receiver:
    """A test-owned, single-request-per-connection HTTP endpoint."""

    def __init__(self, *responses):
        self.requests = asyncio.Queue()
        self.responses = deque(responses)
        self.tasks = set()
        self.active = self.peak = 0

    async def __aenter__(self):
        self.server = await asyncio.start_server(self.receive, "127.0.0.1", 0)
        port = self.server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}/PRIVATE_TARGET"
        return self

    async def __aexit__(self, *exc):
        self.server.close()
        await self.server.wait_closed()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def receive(self, reader, writer):
        task = asyncio.current_task()
        self.tasks.add(task)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.split(b"\r\n")
            headers = {
                k.lower(): v.strip()
                for k, v in (line.split(b":", 1) for line in lines[1:] if line)
            }
            raw = await reader.readexactly(int(headers[b"content-length"]))
            self.requests.put_nowait((lines[0], headers, raw))
            code = self.responses.popleft() if self.responses else 202
            if code == "stall":
                await reader.read()
                return
            if code == "disconnect":
                return
            writer.write(
                f"HTTP/1.1 {code} Test\r\n".encode()
                + b"Location: /redirect\r\nSet-Cookie: cookie=PRIVATE\r\n"
                b"Content-Length: 7\r\nConnection: close\r\n\r\nPRIVATE"
            )
            await writer.drain()
        except (asyncio.IncompleteReadError, OSError):
            pass
        finally:
            self.active -= 1
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()
            self.tasks.discard(task)

    async def alert(self, kind, count=1):
        line, headers, raw = await asyncio.wait_for(self.requests.get(), 3)
        assert line == b"POST /PRIVATE_TARGET HTTP/1.1"
        assert headers[b"content-type"] == b"application/json"
        assert not headers.keys() & {
            b"authorization",
            b"cookie",
            b"proxy-authorization",
        }
        assert json.loads(raw) == {"kind": kind, "count": count, "spec_version": "v1"}
        return raw


async def eventually(ready):
    async def wait():
        while not ready():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(wait(), 3)


async def test_destination_validation_and_no_implicit_sender():
    for bad in (
        "",
        "relative",
        "file:///a",
        "https://",
        "https://user@example.invalid",
        "https://example.invalid:0",
        "https://example.invalid:65536",
        "https://example.invalid:",
        "https://example.invalid?",
        "https://example.invalid#fragment",
        "https://example.invalid/a b",
        "http://localhost",
        "http://127.1",
        "http://2130706433",
        "http://example.invalid",
        "http://[::ffff:127.0.0.1]",
        "http://[::1%25zone]",
        "http://[::1].example.invalid",
        "http://127.0.0.1\na",
        "https://example.invalid\\@other.invalid",
        "http://[",
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            WebhookConfig(bad)
    for good in ("https://example.invalid/PRIVATE", "http://[::1]:8080/PRIVATE"):
        assert "PRIVATE" not in repr(WebhookConfig(good))
    for key, value in (
        ("capacity", 0),
        ("capacity", 4097),
        ("rescue_spike", 0),
        ("schedule_failures", -1),
        ("timeout_ms", 60001),
        ("sample_interval_ms", True),
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            WebhookConfig("https://example.invalid", **{key: value})
    monitor = JobLoom().monitor()
    stop = asyncio.Event()
    stop.set()
    await monitor.run_webhook(WebhookConfig("https://example.invalid"), stop)
    assert not monitor.webhook_status().active


async def test_all_four_sanitized_alerts_deliver_without_browser_state(
    monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("NO_PROXY", "")
    clock = Clock()
    db = MemoryBackend(clock=clock)
    app = JobLoom(db, instance_id="PRIVATE")
    monitor = app.monitor()

    @app.task()
    async def fetch(job):
        return ExecutionResult.failed("PRIVATE")

    await db.upsert_schedule(ScheduleDef.every("PRIVATE", 10), None)
    for _ in range(2):
        attempt = await db.claim_schedule_run(
            "PRIVATE", instance_id="a", trigger_source="manual"
        )
        await db.finish_schedule_run(attempt.owner, "failed", error_message="PRIVATE")
    await app.enqueue("unhandled")
    await db.claim("worker", lease_ms=10)
    await db.claim_schedule_run(
        "PRIVATE", instance_id="a", trigger_source="manual", lease_ms=10
    )
    clock.ms += 10
    db.degraded = True
    async with Receiver() as server:
        config = WebhookConfig(
            server.url, rescue_spike=2, schedule_failures=2, sample_interval_ms=20
        )
        stop = asyncio.Event()
        sender = asyncio.create_task(monitor.run_webhook(config, stop))
        try:
            await server.alert("backend_degraded")
            await server.alert("schedule_consecutive_failures", 2)
            with pytest.raises(JobLoomError, match="already_exists"):
                await app.monitor().run_webhook(config, stop)
            await app._reconcile()
            await server.alert("lease_rescued_spike", 2)
            j = await app.enqueue("fetch", "PRIVATE", trace_parent="PRIVATE")
            assert (
                await app.run_once() == 1
                and (await db.get_job(j.job.id)).status == "dead"
            )
            capture("alert.json", await server.alert("job_dead"))
            await eventually(lambda: monitor.webhook_status().delivered == 4)
            await asyncio.sleep(0.055)
            assert server.requests.empty() and "PRIVATE_TARGET" not in caplog.text
        finally:
            stop.set()
            await asyncio.wait_for(sender, 2)
    status = app.monitor().webhook_status()
    assert (
        not status.active
        and status.delivered == 4
        and status.failed == status.dropped == 0
    )
    status.delivered = 0
    assert monitor.webhook_status().delivered == 4


async def test_failed_sample_does_not_rearm_edges_and_recovery_does():
    class Inventory(MemoryBackend):
        degraded = True
        fail = True
        maximum = 4
        samples = 0

        async def list_schedules(self):
            if self.fail:
                raise RuntimeError("PRIVATE")
            self.samples += 1
            return [SimpleNamespace(consecutive_failures=self.maximum)]

    store = Inventory()
    app = JobLoom(store)
    monitor = app.monitor()
    async with Receiver() as server:
        cfg = WebhookConfig(server.url, sample_interval_ms=10)
        stop = asyncio.Event()
        task = asyncio.create_task(monitor.run_webhook(cfg, stop))
        try:
            await server.alert("backend_degraded")
            await eventually(lambda: monitor.webhook_status().sample_errors >= 2)
            store.fail = False
            await server.alert("schedule_consecutive_failures", 4)
            errors = monitor.webhook_status().sample_errors
            store.fail = True
            store.degraded = False
            await eventually(
                lambda: monitor.webhook_status().sample_errors >= errors + 2
            )
            store.degraded = True
            store.fail = False
            before = store.samples
            await eventually(lambda: store.samples >= before + 3)
            assert server.requests.empty()
            store.degraded = False
            store.maximum = 0
            before = store.samples
            await eventually(lambda: store.samples >= before + 3)
            store.degraded = True
            store.maximum = 3
            await server.alert("backend_degraded")
            await server.alert("schedule_consecutive_failures", 3)
        finally:
            stop.set()
            await asyncio.wait_for(task, 2)


async def test_disconnect_redirect_timeout_and_http_errors_never_retry():
    app = JobLoom()
    monitor = app.monitor()
    async with Receiver(302, 500, "disconnect", "stall", 204) as server:
        stop = asyncio.Event()
        cfg = WebhookConfig(server.url, timeout_ms=150)
        task = asyncio.create_task(monitor.run_webhook(cfg, stop))
        try:
            await eventually(lambda: monitor.webhook_status().active)
            for _ in range(5):
                app._emit(Observation("job_settled", status="dead", code="PRIVATE"))
                await server.alert("job_dead")
            await eventually(lambda: monitor.webhook_status().delivered == 1)
            assert monitor.webhook_status().failed == 4 and server.requests.empty()
        finally:
            stop.set()
            await asyncio.wait_for(task, 2)


async def test_stalled_sender_drops_overflow_and_cancels_independently():
    app = JobLoom()
    monitor = app.monitor()
    calls = []

    @app.task()
    async def fetch(job):
        calls.append(job.id)
        return ExecutionResult.failed("PRIVATE")

    async with Receiver("stall") as server:
        cfg = WebhookConfig(server.url, capacity=1, timeout_ms=30000)
        task = asyncio.create_task(monitor.run_webhook(cfg, asyncio.Event()))
        try:
            await eventually(lambda: monitor.webhook_status().active)
            for _ in range(21):
                await app.enqueue("fetch")
            assert await app.run_once() == 1
            await server.alert("job_dead")
            assert await asyncio.wait_for(app.run_once(limit=20), 1) == 20
            assert (
                monitor.webhook_status().dropped == 19
                and len(calls) == 21
                and server.peak == 1
            )
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 2)
        assert not monitor.webhook_status().active
        assert len(await app.backend.list_jobs(status="dead")) == 21
