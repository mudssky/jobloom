"""The async host facade. Construction, registration and mounting never start workers."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Callable,
    Coroutine,
    Iterable,
    Sequence,
)
from contextlib import suppress
from dataclasses import MISSING, replace
from typing import Any

from .calendar import stamp, wall_ms
from .contracts import (
    BackendMode,
    CachePolicy,
    RateLimitPolicy,
    RetryPolicy,
    ScheduleDef,
)
from .errors import JobLoomError, fail, require
from .execution import Executor, JobHandler, ScheduleHandler, error_code
from .memory import MemoryBackend
from .models import (
    ClaimedJob,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    ResourceLimit,
    Run,
    RunItem,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    Worker,
    WorkerFilter,
    WorkerStatus,
    check_int,
    new_id,
    snapshot_json,
    valid_text,
)
from .monitor import Monitor, _Registry
from .progress import Observation
from .scheduler import Scheduler
from .store import Backend

_RETRY = RetryPolicy()
_CACHE = CachePolicy()


class JobLoom:
    """A producer, handler registry and opt-in supervised runtime on one event loop."""

    def __init__(
        self,
        backend: Backend | None = None,
        *,
        service_name: str = "default",
        instance_id: str | None = None,
        queue: str = "default",
        queues: Sequence[str] | None = None,
        concurrency: int = 1,
        lease_ms: int = 30000,
        poll_interval_ms: int = 250,
        scheduler_interval_ms: int = 1000,
        rescue_interval_ms: int = 5000,
        leader_ttl_ms: int = 15000,
        shutdown_timeout_ms: int = 30000,
        scheduler_only: bool = False,
        observer: Callable[[Observation], None] | None = None,
        worker_metadata: Any = None,
    ):
        require(
            valid_text(service_name)
            and valid_text(queue)
            and (instance_id is None or valid_text(instance_id))
        )
        require(
            observer is None
            or callable(observer)
            and not inspect.iscoroutinefunction(observer)
        )
        require(type(scheduler_only) is bool)
        if queues is not None:
            require(
                isinstance(queues, (tuple, list))
                and 1 <= len(queues) <= 64
                and all(valid_text(value) for value in queues)
                and len(set(queues)) == len(queues)
            )
        self._queues = tuple(queues) if queues else ()
        self._rotation = 0
        check_int(concurrency, maximum=4096)
        for ms in (
            lease_ms,
            poll_interval_ms,
            scheduler_interval_ms,
            rescue_interval_ms,
            leader_ttl_ms,
            shutdown_timeout_ms,
        ):
            check_int(ms, maximum=86_400_000)
        require(lease_ms >= 3 and leader_ttl_ms >= scheduler_interval_ms * 3)
        self.backend = backend if backend is not None else MemoryBackend()
        self.instance_id = instance_id or new_id("inst")
        self.service_name = service_name
        self.queue, self.concurrency, self.lease_ms = queue, concurrency, lease_ms
        self._slots = asyncio.Semaphore(concurrency)
        self._poll = poll_interval_ms / 1000
        self._tick = scheduler_interval_ms / 1000
        self._rescue = rescue_interval_ms / 1000
        self._grace = shutdown_timeout_ms / 1000
        self._scheduler_only = scheduler_only
        self._observer = observer
        self._worker_metadata = (
            snapshot_json(worker_metadata) if worker_metadata is not None else None
        )
        self._worker_registered = False
        self._registry: _Registry | None = None
        self._events: asyncio.Queue[Observation] = asyncio.Queue(maxsize=256)
        self._executor = Executor(self.backend, lease_ms, self._emit, self.enqueue)
        self._scheduler = Scheduler(self, leader_ttl_ms)
        self._background: set[asyncio.Task] = set()
        self._stop: asyncio.Event | None = None
        self._done = asyncio.Event()
        self._stopping = False

    def register_job(
        self,
        job_type: str,
        handler: JobHandler,
        *,
        retry: RetryPolicy = _RETRY,
        limit: RateLimitPolicy | None = None,
        cache: CachePolicy = _CACHE,
    ) -> None:
        """Register one handler accepting a Job snapshot. Duplicate names fail."""
        self._executor.register(job_type, handler, retry, limit, cache)

    def task(
        self,
        job_type: str | None = None,
        *,
        retry: RetryPolicy = _RETRY,
        limit: RateLimitPolicy | None = None,
        cache: CachePolicy = _CACHE,
    ) -> Callable[[JobHandler], JobHandler]:
        """Decorate a handler. Without an explicit type its function name is used."""

        def register(handler: JobHandler) -> JobHandler:
            self.register_job(
                handler.__name__ if job_type is None else job_type,
                handler,
                retry=retry,
                limit=limit,
                cache=cache,
            )
            return handler

        return register

    async def register_schedule(
        self, definition: ScheduleDef, handler: ScheduleHandler
    ) -> ScheduleState:
        """Persist a definition and bind its zero-argument handler locally."""
        return await self._scheduler.register(definition, handler)

    def schedule(
        self, definition: ScheduleDef | str | None = None, **options: Any
    ) -> Callable[[ScheduleHandler], ScheduleHandler]:
        """Declare a schedule without I/O. Persist later with prepare() or start()."""

        if "id" in options:
            require(definition is None)
            definition = options.pop("id")

        def register(handler: ScheduleHandler) -> ScheduleHandler:
            self._scheduler.declare(definition, options, handler)
            return handler

        return register

    async def prepare(self) -> None:
        """Persist pending schedule declarations without starting a loop."""
        await self._scheduler.prepare()

    async def enqueue(
        self, job_type: str, payload: Any = MISSING, **options: Any
    ) -> EnqueueOutcome:
        """Submit JSON with optional queue, priority, run_at, keys, receipt and trace."""
        if payload is not MISSING:
            require("payload_json" not in options)
            options["payload_json"] = payload
        options["max_attempts"] = self._executor.budget(
            job_type, options.get("max_attempts")
        )
        try:
            request = EnqueueRequest(job_type, **options)
        except TypeError:
            fail("invalid_argument")
        return await self.backend.enqueue(request)

    async def enqueue_batch(self, items: list[EnqueueRequest]) -> list[Job]:
        """Submit a strict atomic batch, not a loop over individual admissions."""
        require(
            isinstance(items, (list, tuple))
            and all(isinstance(r, EnqueueRequest) for r in items)
        )
        return await self.backend.enqueue_batch(
            [
                replace(
                    r, max_attempts=self._executor.budget(r.job_type, r.max_attempts)
                )
                for r in items
            ]
        )

    async def enqueue_chunks(
        self,
        items: Iterable[EnqueueRequest] | AsyncIterable[EnqueueRequest],
        *,
        chunk_size: int = 256,
    ) -> AsyncIterator[list[Job]]:
        """Yield each confirmed atomic chunk before reading any more inputs.

        A later failure leaves prior chunks committed. Never assume the failed
        chunk rolled back when its acknowledgement is unknown.
        """
        check_int(chunk_size, maximum=1024)

        async def stream():
            if isinstance(items, AsyncIterable):
                async for item in items:
                    yield item
            else:
                require(isinstance(items, Iterable))
                for item in items:
                    yield item

        chunk = []
        async for item in stream():
            require(isinstance(item, EnqueueRequest))
            # Freeze input now; producers may reuse mutable payloads.
            chunk.append(
                item.normalized(self._executor.budget(item.job_type, item.max_attempts))
            )
            if len(chunk) == chunk_size:
                # A synchronous producer and Memory may both run without a
                # suspension. Honor pending cancellation before admission.
                await asyncio.sleep(0)
                yield await self.backend.enqueue_batch(chunk)
                chunk = []
                await asyncio.sleep(0)
        if chunk:
            await asyncio.sleep(0)
            yield await self.backend.enqueue_batch(chunk)

    async def submit_run(
        self,
        task_type: str,
        items: list[RunItem | dict[str, Any]],
        *,
        queue: str = "default",
        run_concurrency: int = 1,
        max_attempts: int | None = None,
        metadata_json: Any = None,
    ) -> Run:
        """Submit one Run of explicit RunItems or mappings of RunItem fields."""
        require(isinstance(items, (list, tuple)))
        try:
            members = [RunItem(**v) if isinstance(v, dict) else v for v in items]
        except TypeError:
            fail("invalid_argument")
        req = SubmitRunRequest(
            task_type,
            members,
            queue,
            run_concurrency,
            self._executor.budget(task_type, max_attempts),
            metadata_json,
        )
        return await self.backend.submit_run(req)

    async def rerun_failed(self, run_id: str, reason: str | None = None) -> Run:
        """Submit a child Run with just the source's dead inputs."""
        return await self.backend.rerun_failed(run_id, reason)

    async def clone_run(self, run_id: str, reason: str | None = None) -> Run:
        """Submit a child Run with every original input."""
        return await self.backend.clone_run(run_id, reason)

    async def list_workers(
        self,
        filter: WorkerFilter | None = None,
        *,
        status: str | WorkerStatus | None = None,
        queue: str | None = None,
        job_type: str | None = None,
    ) -> list[Worker]:
        """List registered workers ordered by worker_id ASC."""
        return await self.backend.list_workers(
            filter, status=status, queue=queue, job_type=job_type
        )

    async def set_resource_limit(
        self,
        resource_key: str,
        max_concurrency: int | None = None,
        min_interval_ms: int | None = None,
    ) -> ResourceLimit:
        """Upsert a shared concurrency_key limit across workers."""
        return await self.backend.set_resource_limit(
            resource_key, max_concurrency, min_interval_ms
        )

    async def delete_resource_limit(self, resource_key: str) -> bool:
        """Remove a shared concurrency_key limit if present."""
        return await self.backend.delete_resource_limit(resource_key)

    async def get_resource_limit(self, resource_key: str) -> ResourceLimit | None:
        """Read one shared concurrency_key limit or None."""
        return await self.backend.get_resource_limit(resource_key)

    async def list_resource_limits(self) -> list[ResourceLimit]:
        """List all configured shared concurrency_key limits."""
        return await self.backend.list_resource_limits()

    async def _claim(self, queue: str | None, types: list[str]) -> ClaimedJob | None:
        queues = (queue,) if queue is not None else self._queues or (self.queue,)
        # Reserve a turn synchronously, before any I/O. Other free slots can
        # poll concurrently without a global claim lock.
        turn = self._rotation if queue is None else 0
        if queue is None:
            self._rotation += 1
        for skip in range(len(queues)):
            if self._stopping or (self._stop is not None and self._stop.is_set()):
                return None
            rows = await self.backend.claim(
                self.instance_id,
                queue=queues[(turn + skip) % len(queues)],
                limit=1,
                lease_ms=self.lease_ms,
                accepted_job_types=types,
            )
            if rows:
                if queue is None and self._rotation == turn + 1:
                    # Advance over holes, but never undo a newer reservation.
                    self._rotation += skip
                return rows[0]
        return None

    async def run_once(self, queue: str | None = None, limit: int = 1) -> int:
        """Settle at most limit attempts. An explicit queue bypasses rotation."""
        try:
            return await self._run_once(queue, limit)
        except Exception as exc:
            # Background workers report through _loop; one-shot errors return
            # to their caller and do not enter the host's diagnostics queue.
            if self._registry is not None:
                self._registry.publish(Observation("error", code=error_code(exc)))
            raise

    async def _run_once(self, queue: str | None = None, limit: int = 1) -> int:
        check_int(limit)
        require(queue is None or valid_text(queue))
        types = list(self._executor.jobs)
        require(bool(types), "registry_not_configured")
        for count in range(limit):
            async with self._slots:
                claim = await self._claim(queue, types)
                if claim is None:
                    return count
                if self._registry is not None:
                    self._registry.wait.record(
                        max(0, claim.attempt.started_at - claim.job.run_at)
                    )
                await self._executor.job(claim)
        return limit

    async def tick(self) -> int:
        """Make one scheduler pass, returning the admitted execution count."""
        return await self._scheduler.tick()

    async def _manual(self, schedule_id: str) -> tuple[ScheduleRun, asyncio.Task]:
        require(
            not self._stopping and not (self._stop and self._stop.is_set()),
            "backend_unavailable",
        )
        # Register the pending admission before its first await so shutdown
        # cannot miss it, or block indefinitely on an admission mutex.
        return await self._spawn(self._scheduler.manual(schedule_id))

    async def trigger_schedule_now(self, schedule_id: str) -> ScheduleRun:
        """Run a registered schedule manually and wait for the final state."""
        _, task = await self._manual(schedule_id)
        return await task

    async def accept_schedule_now(self, schedule_id: str) -> ScheduleRun:
        """Reserve and supervise execution independently of the request lifetime."""
        initial, _ = await self._manual(schedule_id)
        return initial

    def health(self) -> dict[str, Any]:
        """Return a public health snapshot, with no raw backend diagnostic."""
        mode = BackendMode(self.backend.mode)
        local = mode == BackendMode.REDIS_MEMORY_FALLBACK
        degraded = local or self.backend.degraded
        return {
            "service_name": self.service_name,
            "instance_id": self.instance_id,
            "backend_mode": mode.value,
            "leadership": self._scheduler.role,
            "spec_version": "v1",
            "timestamp": stamp(wall_ms()),
            "degraded": degraded,
            "degraded_reason": "local memory fallback"
            if local
            else "backend degraded"
            if degraded
            else None,
        }

    def asgi(self, **options: Any):
        """Return a non-listening ASGI 3.0 callable. Writes are opt-in."""
        from .ops import ASGIApp

        return ASGIApp(self.backend, health=self.health, controller=self, **options)

    def observe(self) -> asyncio.Queue[Observation]:
        """A bounded shared event stream. A slow reader should refresh snapshots."""
        return self._events

    def monitor(self) -> Monitor:
        """Collect local metrics and invalidations from now on, independently of observe()."""
        return Monitor(self)

    def _emit(self, event: Observation) -> None:
        if self._registry is not None:
            self._registry.publish(event)
        if not self._events.full():
            self._events.put_nowait(event)
        if self._observer:
            # Observers run outside storage and cannot change an acknowledged outcome.
            with suppress(Exception, asyncio.CancelledError):
                self._observer(event)

    def _spawn(self, coroutine: Coroutine, *, isolated: bool = False) -> asyncio.Task:
        # Do not let an accepted manual callback inherit browser credentials
        # from framework ContextVars. Keep a strong reference until it settles.
        task = (
            contextvars.Context().run(asyncio.create_task, coroutine)
            if isolated
            else asyncio.create_task(coroutine)
        )
        self._background.add(task)
        task.add_done_callback(self._finish)
        return task

    def _finish(self, task: asyncio.Task) -> None:
        self._background.discard(task)
        if not task.cancelled() and (exc := task.exception()):
            self._emit(Observation("error", code=error_code(exc)))

    async def _reconcile(self) -> None:
        count = len(await self.backend.rescue_expired_leases())
        try:
            if self._scheduler.available():
                count += len(await self.backend.rescue_schedule_leases())
        finally:
            if count:
                self._emit(Observation("rescued", count=count))

    async def _loop(
        self,
        action: Callable,
        pause: float,
        stop: asyncio.Event,
        *,
        worker: bool = False,
    ) -> None:
        while not stop.is_set():
            try:
                result = await action()
                if worker and result:
                    continue
            except Exception as exc:  # noqa: BLE001 - isolate each backend failure, emit only its public code
                self._emit(Observation("error", code=error_code(exc)))
            try:
                await asyncio.wait_for(stop.wait(), pause)
            except asyncio.TimeoutError:
                pass

    def _worker_queues(self) -> list[str]:
        return list(self._queues) if self._queues else [self.queue]

    def _worker_job_types(self) -> list[str]:
        return sorted(self._executor.jobs)

    def _supports_workers(self) -> bool:
        return (
            hasattr(self.backend, "upsert_worker")
            and hasattr(self.backend, "heartbeat_worker")
            and hasattr(self.backend, "deregister_worker")
        )

    async def _register_worker(self) -> None:
        await self.backend.upsert_worker(
            self.instance_id,
            service_name=self.service_name,
            queues=self._worker_queues(),
            job_types=self._worker_job_types(),
            concurrency=self.concurrency,
            metadata_json=self._worker_metadata,
            status=WorkerStatus.ONLINE,
            ttl_ms=self.lease_ms,
        )
        self._worker_registered = True

    async def _heartbeat_worker(self) -> None:
        if not self._worker_registered:
            await self._register_worker()
            return
        try:
            await self.backend.heartbeat_worker(
                self.instance_id,
                status=WorkerStatus.ONLINE,
                ttl_ms=self.lease_ms,
                queues=self._worker_queues(),
                job_types=self._worker_job_types(),
                concurrency=self.concurrency,
            )
        except JobLoomError as exc:
            if exc.code == "not_found":
                await self._register_worker()
            else:
                raise

    async def _worker_heartbeat_loop(self, stop: asyncio.Event) -> None:
        pause = self.lease_ms / 3000
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), pause)
                return
            except asyncio.TimeoutError:
                pass
            try:
                await self._heartbeat_worker()
            except Exception as exc:  # noqa: BLE001 - isolate backend failures
                self._emit(Observation("error", code=error_code(exc)))

    async def start(self, stop: asyncio.Event | None = None) -> None:
        """Run workers, scheduling and lease recovery until stop or cancellation."""
        require(self._stop is None and not self._stopping, "already_exists")
        stop = stop if stop is not None else asyncio.Event()
        require(isinstance(stop, asyncio.Event))
        self._stop = stop
        self._done.clear()
        try:
            if self._scheduler.available():
                await self.prepare()
            if not self._scheduler_only and self._supports_workers():
                try:
                    await self._register_worker()
                except Exception as exc:  # noqa: BLE001 - retry on heartbeat loop if backend is offline
                    self._emit(Observation("error", code=error_code(exc)))
                self._spawn(self._worker_heartbeat_loop(stop))
            if self._executor.jobs and not self._scheduler_only:
                for _ in range(self.concurrency):
                    self._spawn(
                        self._loop(self._run_once, self._poll, stop, worker=True)
                    )
            self._spawn(self._loop(self.tick, self._tick, stop))
            self._spawn(self._loop(self._reconcile, self._rescue, stop))
            await stop.wait()
        finally:
            stop.set()
            try:
                await self._drain()
            finally:
                self._stop = None
                self._done.set()

    async def _drain(self) -> None:
        self._stopping = True
        deadline = asyncio.get_running_loop().time() + self._grace
        if self._worker_registered and self._supports_workers():
            with suppress(Exception):
                await self.backend.heartbeat_worker(
                    self.instance_id,
                    status=WorkerStatus.DRAINING,
                    ttl_ms=self.lease_ms,
                )

        async def wait_until_idle() -> None:
            # A pending admission can create a callback before it completes.
            # Resample the tracked tasks until no admitted work remains.
            while active := {task for task in self._background if not task.done()}:
                remaining = deadline - asyncio.get_running_loop().time()
                _, pending = await asyncio.wait(active, timeout=max(0, remaining))
                if pending:
                    for task in pending:
                        task.cancel()
                    await asyncio.sleep(0)
                    fail("backend_unavailable")

        try:
            await wait_until_idle()
            self._spawn(self._scheduler.release())
            await wait_until_idle()
        finally:
            if self._worker_registered and self._supports_workers():
                self._worker_registered = False
                with suppress(Exception):
                    await self.backend.deregister_worker(self.instance_id)
            self._stopping = False

    async def shutdown(self) -> None:
        """Stop admissions and drain supervised work before closing the backend."""
        if self._stop is not None:
            self._stop.set()
            await self._done.wait()
        else:
            await self._drain()
