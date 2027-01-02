"""Handler registry, shared resource gates and cancellation-aware lease renewal."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import random
import threading
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager
from copy import deepcopy
from dataclasses import MISSING, dataclass, replace
from typing import Any, TypeVar

from .calendar import instant
from .contracts import CachePolicy, ExecutionResult, RateLimitPolicy, RetryPolicy
from .errors import (
    JobLoomError,
    PermanentError,
    RetryAfterError,
    fail,
    require,
    validate_phase,
)
from .models import (
    Attempt,
    ClaimedJob,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    snapshot_json,
    valid_text,
)
from .progress import Observation
from .steps import check_key, decode_step, encode_step
from .store import Backend, CacheStore

JobHandler = Callable[[Job], Any]
ScheduleHandler = Callable[[], Any]
T = TypeVar("T")

_CURRENT_CONTEXT: contextvars.ContextVar[HandlerContext | None] = (
    contextvars.ContextVar("jobloom_handler_context", default=None)
)


class _StepStoreError(JobLoomError):
    """An owner operation failed, not the user's callback."""


class _StepCommitRejected(JobLoomError):
    """A known refusal to add an immutable result is not retryable."""


@contextmanager
def _step_io(*, committing: bool = False):
    try:
        yield
    except JobLoomError as exc:
        if committing and exc.code == "invalid_state_transition":
            raise _StepCommitRejected(exc.code) from None
        raise _StepStoreError(exc.code) from None
    except Exception:  # noqa: BLE001 - a third-party adapter may already have written
        raise _StepStoreError("outcome_unknown") from None


class HandlerContext:
    """Execution context bound to the active claimed Job attempt."""

    __slots__ = (
        "job",
        "attempt",
        "cancelled",
        "cancel_event",
        "_backend",
        "_owner",
        "_lease_ms",
        "_loop",
        "_thread_id",
        "_enqueue_fn",
        "_phase_lock",
        "_last_phase",
        "_steps",
        "_closed",
    )

    def __init__(
        self,
        *,
        job: Job,
        attempt: Attempt,
        backend: Backend,
        owner: tuple[str, str, int],
        lease_ms: int,
        loop: asyncio.AbstractEventLoop,
        thread_id: int,
        enqueue_fn: Callable[..., Awaitable[EnqueueOutcome]] | None = None,
    ):
        self.job = job
        self.attempt = attempt
        self.cancelled = asyncio.Event()
        self.cancel_event = threading.Event()
        self._backend = backend
        self._owner = owner
        self._lease_ms = lease_ms
        self._loop = loop
        self._thread_id = thread_id
        self._enqueue_fn = enqueue_fn
        self._phase_lock = asyncio.Lock()
        self._last_phase: str | None = None
        self._steps: _StepScope | None = None
        self._closed = False

    @property
    def is_cancelled(self) -> bool:
        """True once lease renewal fails or the attempt is cancelled."""
        return self.cancel_event.is_set()

    def _mark_cancelled(self) -> None:
        self.cancel_event.set()
        self.cancelled.set()
        self._end_steps()

    def _end_steps(self) -> None:
        self._closed = True
        if self._steps is not None:
            self._steps.close()

    def _check_step(self) -> None:
        require(not self._closed and not self.is_cancelled, "fencing_mismatch")
        require(
            asyncio.get_running_loop() is self._loop and _CURRENT_CONTEXT.get() is self,
            "invalid_state_transition",
        )
        if getattr(asyncio.current_task(), "cancelling", lambda: 0)():
            raise asyncio.CancelledError

    async def step(
        self, key: str, fn: Callable[[], Any], *, label: str | None = None
    ) -> Any:
        """Reuse one committed JSON value, calling fn only after a fenced miss.

        Give the key an explicit version (e.g. "parse@v1"). A crash before
        commit may repeat an external call, so keep side effects idempotent.
        """
        if inspect.iscoroutine(fn):
            fn.close()
            fail("invalid_argument")
        require(callable(fn))
        check_key(key, label)
        self._check_step()
        load = getattr(self._backend, "load_step", None)
        commit = getattr(self._backend, "commit_step", None)
        if not callable(load) or not callable(commit):
            raise _StepStoreError("backend_unavailable")
        if self._steps is None:
            self._steps = _StepScope(set(), set())
        steps = self._steps
        # One event loop, no await between checking and reserving the key.
        require(key not in steps.keys, "invalid_state_transition")
        steps.keys.add(key)
        try:
            with _step_io():
                text = await load(*self._owner, key)
                self._check_step()
                if text is not None:
                    return decode_step(text)
            value = await steps.invoke(fn)
            self._check_step()
            text = encode_step(value)
            with _step_io(committing=True):
                await commit(*self._owner, key, text, label=label)
            return decode_step(text)
        finally:
            steps.keys.remove(key)

    async def set_phase(self, phase: str) -> None:
        """Persist a safe attempt phase label via a fenced heartbeat."""
        label = validate_phase(phase)
        if self.cancel_event.is_set():
            fail("fencing_mismatch")
        async with self._phase_lock:
            if self._last_phase == label:
                return
            try:
                await self._backend.heartbeat(
                    *self._owner, lease_ms=self._lease_ms, phase=label
                )
            except JobLoomError as exc:
                if exc.code == "fencing_mismatch":
                    self._mark_cancelled()
                raise
            self._last_phase = label
            self.job.phase = label
            self.attempt.phase = label

    def set_phase_sync(self, phase: str) -> None:
        """Thread-safe synchronous phase update for def handlers running off-loop."""
        validate_phase(phase)
        require(threading.get_ident() != self._thread_id, "invalid_state_transition")
        fut = asyncio.run_coroutine_threadsafe(self.set_phase(phase), self._loop)
        fut.result(timeout=max(self._lease_ms / 1000, 1.0))

    async def enqueue(
        self, job_type: str, payload: Any = MISSING, **options: Any
    ) -> EnqueueOutcome:
        """Enqueue a follow-up job on the same runtime/backend."""
        if self._enqueue_fn is not None:
            return await self._enqueue_fn(job_type, payload, **options)
        if payload is not MISSING:
            require("payload_json" not in options)
            options["payload_json"] = payload
        try:
            request = EnqueueRequest(job_type, **options)
        except TypeError:
            fail("invalid_argument")
        return await self._backend.enqueue(request)

    def enqueue_sync(
        self, job_type: str, payload: Any = MISSING, **options: Any
    ) -> EnqueueOutcome:
        """Thread-safe synchronous enqueue for def handlers running off-loop."""
        require(threading.get_ident() != self._thread_id, "invalid_state_transition")
        fut = asyncio.run_coroutine_threadsafe(
            self.enqueue(job_type, payload, **options), self._loop
        )
        return fut.result(timeout=max(self._lease_ms / 1000, 1.0))


def current_context() -> HandlerContext:
    """Return the active HandlerContext inside a running Job handler."""
    ctx = _CURRENT_CONTEXT.get()
    require(ctx is not None, "invalid_state_transition")
    return ctx


def set_phase(phase: str) -> Any:
    """Update the active attempt phase via fenced heartbeat.

    Await in async handlers (`await set_phase("step_1")`) or call directly
    in synchronous handlers (`set_phase("step_1")`).
    """
    validate_phase(phase)
    ctx = current_context()
    if threading.get_ident() == ctx._thread_id:
        return ctx.set_phase(phase)
    ctx.set_phase_sync(phase)
    return None


async def invoke(fn: Callable[..., Any], *args: Any) -> Any:
    """Keep synchronous host code off the event loop; async handlers must yield."""
    if inspect.iscoroutinefunction(fn):
        return await fn(*args)
    value = await asyncio.to_thread(fn, *args)
    return await value if inspect.isawaitable(value) else value


@dataclass(slots=True)
class _StepScope:
    """Cancel detached work at handler return, never a storage acknowledgement."""

    keys: set[str]
    waiting: set[asyncio.Future[bool]]

    def close(self) -> None:
        for gate in self.waiting:
            if not gate.done():
                gate.set_result(False)

    async def invoke(self, fn: Callable[[], Any]) -> Any:
        # Cancelling the caller revokes its waiter immediately, even before
        # the caller gets another loop turn. Recheck at actual callback entry.
        gate = asyncio.get_running_loop().create_future()
        self.waiting.add(gate)
        in_thread = None if inspect.iscoroutinefunction(fn) else threading.Event()

        def start():
            if in_thread is not None:
                in_thread.set()
            if gate.done():
                raise asyncio.CancelledError
            return fn()

        async def run():
            if in_thread is None:
                return await start()
            value = await asyncio.to_thread(start)
            in_thread.clear()
            if not gate.done() and inspect.isawaitable(value):
                return await value
            return value

        def finished(_):
            if not gate.done():
                gate.set_result(True)

        pending = asyncio.create_task(run())
        pending.add_done_callback(finished)
        try:
            require(await gate, "fencing_mismatch")
        except (asyncio.CancelledError, JobLoomError):
            # Cancel queued submissions too. Keep a running factory attached
            # until we can dispose of any coroutine it produces.
            if in_thread is None or not in_thread.is_set():
                pending.cancel()
            pending.add_done_callback(self._discard)
            raise
        finally:
            self.waiting.remove(gate)
        value = pending.result()
        if inspect.iscoroutine(value):
            value.close()
            fail("invalid_argument")
        return value

    @staticmethod
    def _discard(done: asyncio.Future) -> None:
        # A sync factory cannot be stopped once running. Close a returned
        # coroutine rather than starting it after the handler was cancelled.
        if not done.cancelled() and done.exception() is None:
            orphan = done.result()
            if inspect.iscoroutine(orphan):
                orphan.close()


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
        self,
        backend: Backend,
        lease_ms: int,
        observe: Callable[[Observation], None],
        enqueue_fn: Callable[..., Awaitable[EnqueueOutcome]] | None = None,
    ):
        self.backend = backend
        self.lease_ms = lease_ms
        self.observe = observe
        self._enqueue_fn = enqueue_fn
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
        self,
        renew: Callable[[], Awaitable[None]],
        action: Callable[[], Awaitable[T]],
        *,
        on_cancel: Callable[[], None] | None = None,
        stop_at: float | None = None,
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

        loop = asyncio.get_running_loop()
        if stop_at is not None and loop.time() >= stop_at:
            if on_cancel:
                on_cancel()
            fail("fencing_mismatch")
        beat = asyncio.create_task(monitor())
        work = asyncio.create_task(action())
        try:
            timeout = None if stop_at is None else max(0, stop_at - loop.time())
            await asyncio.wait(
                (work, beat), return_when=asyncio.FIRST_COMPLETED, timeout=timeout
            )
            done.set()
            if stop_at is not None and loop.time() >= stop_at:
                if on_cancel:
                    on_cancel()
                fail("fencing_mismatch")
            if beat.done() and not work.done() and on_cancel is not None:
                on_cancel()
            await beat
            # A cancelled child is not a request to stop its supervisor.
            # Leave the Attempt unacknowledged; parent cancellation still
            # propagates from the awaits above and cancels both tasks below.
            require(not work.cancelled(), "internal_error")
            return work.result()
        finally:
            done.set()
            if not work.done() and on_cancel is not None:
                on_cancel()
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
        loop = asyncio.get_running_loop()
        stop_at = None
        if claim.attempt.execution_deadline is not None:
            # Charge time spent in transit and waiting for a local slot. This
            # timer signals the handler; the store still fences *every* write.
            observed = loop.time()
            remaining = claim.attempt.execution_deadline - await self._now(job.id)
            stop_at = observed + remaining / 1000
        ctx = HandlerContext(
            job=deepcopy(job),
            attempt=deepcopy(claim.attempt),
            backend=self.backend,
            owner=owner,
            lease_ms=self.lease_ms,
            loop=loop,
            thread_id=threading.get_ident(),
            enqueue_fn=self._enqueue_fn,
        )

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
                if stop_at is not None and loop.time() >= stop_at:
                    ctx._mark_cancelled()
                    fail("fencing_mismatch")
                token = _CURRENT_CONTEXT.set(ctx)
                try:
                    value = await invoke(registration.handler, snapshot)
                except PermanentError as exc:
                    return ExecutionResult.failed(
                        exc.message, error_code=exc.code
                    ), False
                except RetryAfterError as exc:
                    return ExecutionResult.retry(
                        exc.message,
                        retry_after_ms=exc.delay_ms,
                        error_code=exc.code,
                    ), False
                except _StepCommitRejected as exc:
                    return ExecutionResult.failed(
                        "step commit rejected", error_code=exc.code
                    ), False
                except JobLoomError as exc:
                    if exc.code == "fencing_mismatch" or isinstance(
                        exc, _StepStoreError
                    ):
                        raise
                    return ExecutionResult.retry(
                        "handler failed", error_code="handler_error"
                    ), False
                except Exception:  # noqa: BLE001 - never expose handler diagnostics
                    # An unexpected exception can carry request secrets.
                    return ExecutionResult.retry(
                        "handler failed", error_code="handler_error"
                    ), False
                finally:
                    ctx._end_steps()
                    _CURRENT_CONTEXT.reset(token)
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

        result, hit = await self.leased(
            renew, execute, on_cancel=ctx._mark_cancelled, stop_at=stop_at
        )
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
