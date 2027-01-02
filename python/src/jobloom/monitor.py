"""Optional, per-runtime Prometheus and SSE operations. Never starts a listener."""

from __future__ import annotations

import asyncio
import inspect
import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from . import views
from .calendar import instant
from .errors import fail, require
from .models import MAX_TOKEN, Job, check_int, snapshot_json
from .ops import (
    READ,
    Authorize,
    Receive,
    Scope,
    Send,
    _authorize,
    _headers_for,
    _non_http,
    _path,
    _respond,
)
from .progress import Observation
from .webhook import WebhookConfig, WebhookStatus, _Webhooks

if TYPE_CHECKING:
    from .runtime import JobLoom

_BOUNDS = (
    (10, "0.01"),
    (100, "0.1"),
    (1000, "1"),
    (10000, "10"),
    (60000, "60"),
    (300000, "300"),
    (MAX_TOKEN, "+Inf"),
)
_FRAMES = {
    kind: b'event: jobloom\ndata: {"spec_version":"v1","kind":"'
    + kind.encode()
    + b'"}\n\n'
    for kind in ("job_settled", "schedule_settled", "rescued", "leadership", "error")
}


def _seconds(ms: int) -> str:
    return f"{ms // 1000}.{ms % 1000:03d}".rstrip("0").rstrip(".")


class _Histogram:
    def __init__(self):
        self.total = 0
        self.counts = [0] * len(_BOUNDS)

    def record(self, ms: int) -> None:
        if type(ms) is not int or not 0 <= ms <= MAX_TOKEN:
            return
        self.total += ms
        for i, (bound, _) in enumerate(_BOUNDS):
            if ms <= bound:
                self.counts[i] += 1

    def render(self, name: str) -> list[str]:
        lines = [f"# TYPE {name} histogram"]
        for count, (_, label) in zip(self.counts, _BOUNDS, strict=True):
            lines.append(f'{name}_bucket{{le="{label}"}} {count}')
        return [
            *lines,
            f"{name}_sum {_seconds(self.total)}",
            f"{name}_count {self.counts[-1]}",
        ]


class _Registry:
    """On the host event loop, recording needs no I/O, await or lossy consumer."""

    def __init__(self):
        self.wait = _Histogram()
        self.duration = _Histogram()
        self.rescued = self.fencing = 0
        self.streams: set[asyncio.Queue[bytes]] = set()
        self.hooks = _Webhooks()

    def publish(self, event: Observation) -> None:
        if type(event.kind) is not str or event.kind not in _FRAMES:
            return
        if event.kind == "job_settled" and event.duration_ms is not None:
            self.duration.record(event.duration_ms)
        elif event.kind == "rescued" and type(event.count) is int and event.count > 0:
            self.rescued += event.count
        elif event.kind == "error" and event.code == "fencing_mismatch":
            self.fencing += 1
        self.hooks.publish(event)
        for stream in self.streams:
            if not stream.full():
                stream.put_nowait(_FRAMES[event.kind])

    def subscribe(self) -> asyncio.Queue[bytes]:
        require(len(self.streams) < 32, "rate_limited")
        stream: asyncio.Queue[bytes] = asyncio.Queue(64)
        self.streams.add(stream)
        return stream


class Monitor:
    """An opt-in handle obtained via app.monitor(). No automatic background work."""

    def __init__(
        self,
        app: JobLoom,
        *,
        redactor: Callable[[Any], Any] | None = None,
    ):
        require(
            redactor is None
            or callable(redactor)
            and not inspect.iscoroutinefunction(redactor)
        )
        if app._registry is None:
            app._registry = _Registry()
        self._app = app
        self._registry = app._registry
        self._redactor = redactor

    def with_payload_redactor(self, fn: Callable[[Any], Any]) -> Monitor:
        """Return a private diagnostics handle sharing only the runtime registry."""
        return Monitor(self._app, redactor=fn)

    def private_payload(self, job: Job) -> Any:
        """Filter detached JSON explicitly. No telemetry channel calls this method."""
        if self._redactor is None:
            return None
        try:
            value = self._redactor(snapshot_json(job.payload_json))
            if inspect.iscoroutine(value):
                value.close()
                return None
            return snapshot_json(value)
        except (Exception, asyncio.CancelledError):  # noqa: BLE001 - never fall back to the original payload
            return None

    async def _gauges(self) -> tuple[int, int, int]:
        store = self._app.backend
        queues = await store.queue_stats()
        schedules = await store.list_schedules()
        now = instant(await store.now())
        depth = sum(
            check_int(q.pending, 0, MAX_TOKEN) + check_int(q.retry_wait, 0, MAX_TOKEN)
            for q in queues
        )
        lag = 0
        for row in schedules:
            if row.enabled and not row.paused and row.next_run_at is not None:
                lag = max(lag, now - instant(row.next_run_at))
        return depth, lag, int(bool(self._app.health()["degraded"]))

    async def metrics(self) -> str:
        """Collect the v1 text profile with scheduler progress or reject the scrape."""
        try:
            depth, lag, degraded = await asyncio.wait_for(self._gauges(), 5)
        except Exception:  # noqa: BLE001 - never expose store diagnostics or invent zero gauges
            fail("backend_unavailable")
        reg = self._registry
        elapsed, failures = self._app._scheduler.scan_progress()
        lines = reg.wait.render("jobloom_queue_wait_seconds")
        lines.extend(reg.duration.render("jobloom_job_duration_seconds"))
        for name, kind, value in (
            ("jobloom_queue_depth", "gauge", depth),
            ("jobloom_schedule_lag_seconds", "gauge", _seconds(lag)),
            ("jobloom_lease_rescued_total", "counter", reg.rescued),
            ("jobloom_fencing_mismatch_total", "counter", reg.fencing),
            ("jobloom_backend_degraded", "gauge", degraded),
            ("jobloom_scheduler_scan_in_progress_seconds", "gauge", elapsed),
            ("jobloom_scheduler_consecutive_failures", "gauge", failures),
        ):
            lines.extend((f"# TYPE {name} {kind}", f"{name} {value}"))
        return "\n".join(lines) + "\n"

    def asgi(self, *, authorize: Authorize | None = None) -> MonitorASGI:
        """Return a separate read-protected ASGI mount. No authorizer grants no access."""
        return MonitorASGI(self, authorize)

    def webhook_status(self) -> WebhookStatus:
        """Return a detached aggregate of this runtime's best-effort alert delivery."""
        return self._registry.hooks.status()

    async def run_webhook(self, config: WebhookConfig, stop: asyncio.Event) -> None:
        """Run one independent bounded sender until the host signals stop or cancels."""
        await self._registry.hooks.run(self._app, config, stop)


class MonitorASGI:
    """Only GET metrics and events; never adds a core operation or federated route."""

    def __init__(self, monitor: Monitor, authorize: Authorize | None):
        require(authorize is None or callable(authorize))
        self._monitor = monitor
        self._authorize = authorize

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await _non_http(scope, receive, send)
        try:
            path, _ = _path(scope)
            require(
                scope["method"] == "GET" and path in ("metrics", "events"), "not_found"
            )
            await _authorize(self._authorize, scope, READ)
            require(not scope.get("query_string"))
            if path == "metrics":
                text = await self._monitor.metrics()
            else:
                stream = self._monitor._registry.subscribe()
        except Exception as exc:  # noqa: BLE001 - safe Ops envelope, no exception text
            status, payload = views.problem(exc)
            return await _respond(send, status, json.dumps(payload).encode())
        if path == "metrics":
            return await _respond(
                send, 200, text.encode(), b"text/plain; version=0.0.4; charset=utf-8"
            )
        await self._events(stream, receive, send)

    async def _events(
        self, stream: asyncio.Queue[bytes], receive: Receive, send: Send
    ) -> None:
        closed = False

        async def disconnected():
            while not closed and (await receive()).get("type") == "http.request":
                await asyncio.sleep(0)

        async def write():
            headers = _headers_for(b"text/event-stream; charset=utf-8")
            await asyncio.wait_for(
                send(
                    {"type": "http.response.start", "status": 200, "headers": headers}
                ),
                5,
            )
            frame = b": ready\n\n"
            while not closed:
                await asyncio.wait_for(
                    send(
                        {
                            "type": "http.response.body",
                            "body": frame,
                            "more_body": True,
                        }
                    ),
                    5,
                )
                if closed:
                    return
                try:
                    frame = await asyncio.wait_for(stream.get(), 15)
                except asyncio.TimeoutError:
                    frame = b": alive\n\n"

        # Observe disconnect even while a host's send is backpressured.
        tasks = (asyncio.create_task(disconnected()), asyncio.create_task(write()))
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            closed = True
            self._monitor._registry.streams.discard(stream)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
