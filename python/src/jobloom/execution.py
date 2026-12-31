"""Handler registry, shared resource gates and cancellation-aware lease renewal."""

from __future__ import annotations

import asyncio
import inspect
import random
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any, TypeVar

from .calendar import instant
from .contracts import CachePolicy, ExecutionResult, RateLimitPolicy, RetryPolicy
from .errors import JobLoomError, fail, require
from .models import ClaimedJob, Job, snapshot_json, valid_text
from .progress import Observation
from .store import Backend, CacheStore

JobHandler = Callable[[Job], Any]
ScheduleHandler = Callable[[], Any]
T = TypeVar("T")


async def invoke(fn: Callable[..., Any], *args: Any) -> Any:
    """Keep synchronous host code off the event loop; async handlers must yield."""
    if inspect.iscoroutinefunction(fn):
        return await fn(*args)
    value = await asyncio.to_thread(fn, *args)
    return await value if inspect.isawaitable(value) else value


def retry_delay(policy: RetryPolicy, attempts: int) -> int:
    base = policy.base_delay_ms
    if policy.backoff_mode == "exponential" and base:
        # Do not allocate an unbounded integer for an extreme persisted attempt.
        base <<= min(attempts - 1, policy.max_delay_ms.bit_length())
    return min(policy.max_delay_ms, base + random.randint(0, policy.jitter_ms))


class _Gate:
    def __init__(self, policy: RateLimitPolicy):
        self.policy = policy
        self.capacity = (
            asyncio.Semaphore(policy.max_concurrency)
            if policy.max_concurrency
            else None
        )
        self._lane = asyncio.Lock()
        self._next_start = 0.0

    @asynccontextmanager
    async def reserve(self):
        if self.capacity is not None:
            await self.capacity.acquire()
        try:
            yield
        finally:
            if self.capacity is not None:
                self.capacity.release()

    async def pace(self) -> None:
        if not self.policy.min_start_interval_ms:
            return
        async with self._lane:
            loop = asyncio.get_running_loop()
            while (delay := self._next_start - loop.time()) > 0:
                await asyncio.sleep(delay)
            self._next_start = loop.time() + self.policy.min_start_interval_ms / 1000


@dataclass(frozen=True, slots=True)
class _Registration:
    handler: JobHandler
    retry: RetryPolicy
    gate: _Gate
    ttl: int | None
    coalesce: bool


@dataclass(slots=True)
class _Fill:
    lock: asyncio.Lock
    users: int = 0


class Executor:
    def __init__(
        self, backend: Backend, lease_ms: int, observe: Callable[[Observation], None]
    ):
        self.backend = backend
        self.lease_ms = lease_ms
        self.observe = observe
        self.jobs: dict[str, _Registration] = {}
        self._gates: dict[str, _Gate] = {}
        self._fills: dict[tuple[int, str], _Fill] = {}
        self._cancelled: set[asyncio.Task] = set()

    def register(
        self,
        job_type: str,
        handler: JobHandler,
        retry: RetryPolicy,
        limit: RateLimitPolicy | None,
        cache: CachePolicy,
    ) -> None:
        require(valid_text(job_type) and callable(handler))
        require(job_type not in self.jobs, "already_exists")
        require(isinstance(retry, RetryPolicy) and isinstance(cache, CachePolicy))
        require(limit is None or isinstance(limit, RateLimitPolicy))
        if cache.enabled:
            require(cache.ttl_seconds is not None)
            require(
                hasattr(self.backend, "cache_get")
                and hasattr(self.backend, "cache_set"),
                "backend_unavailable",
            )
        if limit:
            gate = self._gates.setdefault(limit.resource, _Gate(limit))
            require(gate.policy == limit)
        else:
            gate = _Gate(RateLimitPolicy("unlimited"))
        self.jobs[job_type] = _Registration(
            handler,
            retry,
            gate,
            cache.ttl_seconds if cache.enabled else None,
            cache.coalesce,
        )

    def budget(self, job_type: str, override: int | None) -> int:
        require(valid_text(job_type))
        if override is not None:
            return override
        registered = self.jobs.get(job_type)
        return registered.retry.max_attempts if registered else 3

    def _discard(self, task: asyncio.Task) -> None:
        self._cancelled.discard(task)
        if not task.cancelled():
            task.exception()

    async def leased(
        self, renew: Callable[[], Awaitable[None]], action: Callable[[], Awaitable[T]]
    ) -> T:
        """Cancel on lease loss and join the final heartbeat before acknowledging.

        A callback may catch cancellation. It owns no write path: only this
        supervisor receives its result, and only while renewal is healthy.
        """
        period = self.lease_ms / 3000
        done = asyncio.Event()

        async def monitor() -> None:
            while not done.is_set():
                try:
                    await asyncio.wait_for(done.wait(), period)
                except asyncio.TimeoutError:
                    try:
                        await asyncio.wait_for(renew(), period)
                    except asyncio.TimeoutError:
                        fail("backend_unavailable")

        beat = asyncio.create_task(monitor())
        work = asyncio.create_task(action())
        try:
            await asyncio.wait((work, beat), return_when=asyncio.FIRST_COMPLETED)
            done.set()
            await beat
            return work.result()
        finally:
            done.set()
            for task in (work, beat):
                if not task.done():
                    task.cancel()
                    self._cancelled.add(task)
                    task.add_done_callback(self._discard)
                elif not task.cancelled():
                    task.exception()

    def _cache(self, job: Job, registration: _Registration) -> CacheStore | None:
        if not registration.ttl or not job.cache_key:
            return None
        # Local Redis fallback jobs never access the shared cache.
        provider = getattr(self.backend, "job_cache", None)
        return provider(job.id) if provider else self.backend

    async def _now(self, job_id: str) -> int:
        clock = getattr(self.backend, "job_now", None)
        return await clock(job_id) if clock else await self.backend.now()

    async def job(self, claim: ClaimedJob) -> Job:
        job = claim.job
        registration = self.jobs[job.job_type]
        cache = self._cache(job, registration)
        if cache is None or not registration.coalesce:
            return await self._settle(claim, registration, cache)

        # Retain the store itself throughout the attempt; identity, not a
        # shared cache-key string or the most recent probe, defines authority.
        key = (id(cache), job.cache_key)
        fill = self._fills.setdefault(key, _Fill(asyncio.Lock()))
        fill.users += 1
        entered = False

        async def join() -> None:
            nonlocal entered
            await fill.lock.acquire()
            entered = True

        try:
            return await self._settle(claim, registration, cache, join)
        finally:
            # A cancelled waiter must not release another attempt's lock.
            if entered:
                fill.lock.release()
            fill.users -= 1
            if not fill.users:
                del self._fills[key]

    async def _settle(
        self,
        claim: ClaimedJob,
        registration: _Registration,
        cache: CacheStore | None,
        join: Callable[[], Awaitable[None]] | None = None,
    ) -> Job:
        job, owner = claim.job, claim.owner

        async def renew() -> None:
            await self.backend.heartbeat(*owner, lease_ms=self.lease_ms)

        async def execute() -> tuple[ExecutionResult, bool]:
            # Wait inside heartbeat supervision, outside the shared resource
            # gate. The caller holds this key through fenced commit and publish.
            if join is not None:
                await join()
            async with registration.gate.reserve():
                if cache is not None:
                    entry = await cache.cache_get(job.cache_key)
                    if entry is not None:
                        return ExecutionResult.completed(entry.value_json), True
                # Copy potentially large input before reserving the start
                # instant; serialization cost must not eat the pacing gap.
                snapshot = deepcopy(job)
                await registration.gate.pace()
                try:
                    value = await invoke(registration.handler, snapshot)
                except Exception:  # noqa: BLE001 - never expose handler diagnostics
                    # An unexpected exception can carry request secrets.
                    return ExecutionResult.retry(
                        "handler failed", error_code="handler_error"
                    ), False
                try:
                    result = (
                        replace(value)
                        if isinstance(value, ExecutionResult)
                        else ExecutionResult.completed(value)
                    )
                    if result.status == "completed":
                        result.result_json = snapshot_json(result.result_json)
                    return result, False
                except (JobLoomError, ValueError, TypeError):
                    return ExecutionResult.failed(
                        "invalid handler result", error_code="invalid_argument"
                    ), False

        result, hit = await self.leased(renew, execute)
        if result.status == "completed":
            settled = await self.backend.complete(*owner, result.result_json)
        else:
            retry_at = None
            if result.status == "retry":
                delay = result.retry_after_ms
                if delay is None:
                    delay = retry_delay(registration.retry, job.attempts)
                retry_at = instant(await self._now(job.id) + delay)
            settled = await self.backend.fail_or_retry(
                *owner,
                error_code=result.error_code,
                error_message=result.error_message,
                retry_at=retry_at,
            )
        self.observe(
            Observation(
                "job_settled",
                status=settled.status,
                cache_hit=hit,
                wait_ms=max(0, claim.attempt.started_at - job.run_at),
                duration_ms=max(0, settled.updated_at - claim.attempt.started_at),
            )
        )
        if result.status == "completed" and not hit and cache is not None:
            # Cache failure after a fenced commit cannot put work back in the queue.
            try:
                expiry = instant(await self._now(job.id) + registration.ttl * 1000)
                await cache.cache_set(job.cache_key, settled.result_json, expiry)
            except Exception as exc:  # noqa: BLE001 - isolate each backend failure, emit only its public code
                self.observe(Observation("error", code=error_code(exc)))
        return settled


def error_code(exc: BaseException) -> str:
    return exc.code if isinstance(exc, JobLoomError) else "internal_error"
