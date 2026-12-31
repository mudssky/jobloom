"""Explicitly supervised, bounded alert delivery. No import-time network I/O."""

from __future__ import annotations

import asyncio
import ipaddress
import json
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from .errors import fail, require
from .models import check_int, valid_text
from .progress import Observation

if TYPE_CHECKING:
    from .runtime import JobLoom


def _valid_target(url: str) -> bool:
    if not valid_text(url) or any(c.isspace() or c in "?#\\" for c in url):
        return False
    try:
        parsed = urlsplit(url)
        host = parsed.hostname
        if (
            not host
            or parsed.username is not None
            or "%" in parsed.netloc
            or parsed.netloc.endswith(":")
            or parsed.port == 0
        ):
            return False
        # Reject ambiguous host spellings such as [::1].example.org.
        netloc = f"[{host}]" if ":" in host else host
        if parsed.port is not None:
            netloc += f":{parsed.port}"
        if netloc != parsed.netloc.lower():
            return False
        if parsed.scheme == "https":
            return True
        address = ipaddress.ip_address(host)
        return (
            parsed.scheme == "http"
            and address.is_loopback
            and not getattr(address, "ipv4_mapped", None)
        )
    except ValueError:
        return False


@dataclass(frozen=True, slots=True)
class WebhookConfig:
    """One operator-approved HTTPS destination (HTTP only to a loopback IP)."""

    target: str = field(repr=False)
    capacity: int = 64
    timeout_ms: int = 5000
    sample_interval_ms: int = 30000
    schedule_failures: int = 3
    rescue_spike: int = 10

    def __post_init__(self) -> None:
        require(_valid_target(self.target))
        check_int(self.capacity, maximum=4096)
        check_int(self.timeout_ms, maximum=60000)
        check_int(self.sample_interval_ms, maximum=86400000)
        check_int(self.schedule_failures)
        check_int(self.rescue_spike)


@dataclass(slots=True)
class WebhookStatus:
    """Cumulative local counters, without a URL, response or driver details."""

    active: bool = False
    delivered: int = 0
    failed: int = 0
    dropped: int = 0
    sample_errors: int = 0


class _Sender:
    def __init__(self, app: JobLoom, config: WebhookConfig, status: WebhookStatus):
        self.app, self.config, self.status = app, config, status
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(config.capacity)
        self.timeout = config.timeout_ms / 1000
        self.closed = False

    def offer(self, kind: str, count: int) -> None:
        if self.closed:
            return
        if self.queue.full():
            self.status.dropped += 1
            return
        # Only fixed internal alert kinds and numeric samples reach the wire.
        self.queue.put_nowait(
            json.dumps(
                {"spec_version": "v1", "kind": kind, "count": count},
                separators=(",", ":"),
            ).encode()
        )

    async def sample(self) -> None:
        degraded = failing = False
        while not self.closed:
            try:
                unhealthy = self.app.health()["degraded"]
                if unhealthy and not degraded:
                    self.offer("backend_degraded", 1)
                    degraded = True
                rows = await asyncio.wait_for(
                    self.app.backend.list_schedules(), self.timeout
                )
                maximum = max(
                    (check_int(row.consecutive_failures, 0, 2**63 - 1) for row in rows),
                    default=0,
                )
            except Exception:  # noqa: BLE001 - failed sampling cannot rearm either edge
                self.status.sample_errors += 1
            else:
                degraded = unhealthy
                above = maximum >= self.config.schedule_failures
                if above and not failing:
                    self.offer("schedule_consecutive_failures", maximum)
                failing = above
            if not self.closed:
                await asyncio.sleep(self.config.sample_interval_ms / 1000)

    async def deliver(self) -> None:
        import httpx

        async def post(body: bytes) -> bool:
            request = httpx.Request(
                "POST",
                self.config.target,
                content=body,
                headers={"Content-Type": "application/json"},
                extensions={"timeout": httpx.Timeout(self.timeout).as_dict()},
            )
            response = await transport.handle_async_request(request)
            try:
                return 200 <= response.status_code < 300
            finally:
                await response.aclose()  # never buffer or log the peer's response body

        # Use the transport directly, without client cookies, redirect policy,
        # request logging, environment proxies or retries on a reused socket.
        limits = httpx.Limits(max_connections=1, max_keepalive_connections=0)
        async with httpx.AsyncHTTPTransport(
            trust_env=False, retries=0, limits=limits
        ) as transport:
            while not self.closed:
                body = await self.queue.get()
                try:
                    ok = await asyncio.wait_for(post(body), self.timeout)
                except Exception:  # noqa: BLE001 - expose only aggregate delivery failure
                    ok = False
                if ok:
                    self.status.delivered += 1
                else:
                    self.status.failed += 1

    async def run(self, stop: asyncio.Event) -> None:
        done = asyncio.create_task(stop.wait())
        tasks = (
            done,
            asyncio.create_task(self.sample()),
            asyncio.create_task(self.deliver()),
        )
        try:
            finished, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            require(done in finished, "backend_unavailable")
        finally:
            self.closed = True
            for task in tasks:
                task.cancel()
                task.add_done_callback(_consume)
            # Never wait indefinitely for an uncooperative custom reader.
            _, pending = await asyncio.wait(tasks, timeout=1)
            require(not pending, "backend_unavailable")


def _consume(task: asyncio.Task) -> None:
    if not task.cancelled():
        task.exception()


class _Webhooks:
    """A single active sender shared by every monitor handle on a Loom."""

    def __init__(self):
        self._status = WebhookStatus()
        self._sender: _Sender | None = None

    def status(self) -> WebhookStatus:
        return replace(self._status)

    def publish(self, event: Observation) -> None:
        sender = self._sender
        if sender is None:
            return
        if event.kind == "job_settled" and event.status == "dead":
            sender.offer("job_dead", 1)
        if (
            event.kind == "rescued"
            and type(event.count) is int
            and event.count >= sender.config.rescue_spike
        ):
            sender.offer("lease_rescued_spike", event.count)

    async def run(
        self, app: JobLoom, config: WebhookConfig, stop: asyncio.Event
    ) -> None:
        require(isinstance(config, WebhookConfig) and isinstance(stop, asyncio.Event))
        require(self._sender is None, "already_exists")
        if stop.is_set():
            return
        try:
            import httpx  # noqa: F401 - the optional driver is required only on explicit start
        except ImportError:
            fail("backend_unavailable")
        self._sender = _Sender(app, config, self._status)
        self._status.active = True
        try:
            await self._sender.run(stop)
        finally:
            self._sender = None
            self._status.active = False
