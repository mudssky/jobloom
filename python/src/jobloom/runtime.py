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
from typing import Any, TypeVar

from .calendar import stamp, wall_ms
from .config import (
    GLOBAL_SCOPE_ID,
    RUNTIME_NAMESPACE,
    ConfigEntry,
    ConfigSchema,
    EffectiveConfig,
    builtin_runtime_config_schema,
    merge_config_patch,
    normalize_config_object,
    normalize_scope,
    reject_sensitive_config,
    valid_config_namespace,
    validate_config_schema,
    validate_config_write,
)
from .contracts import (
    BackendMode,
    CachePolicy,
    RateLimitPolicy,
    RetryPolicy,
    ScheduleDef,
)
from .dispatch import (
    DispatchPolicy,
    RunFinishHistory,
    ScheduleDefinition,
    ScheduleDelivery,
)
from .dispatch_control import Dispatcher
from .errors import JobLoomError, fail, require
from .execution import Executor, JobHandler, ScheduleHandler, error_code
from .governance import QueuePause, QueuePauseState, ReplayResult, ReplayTarget
from .memory import MemoryBackend
from .models import (
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
    EnqueueTarget,
    FinishPolicy,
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
    encode_json,
    new_id,
    snapshot_json,
    valid_text,
)
from .monitor import Monitor, _Registry
from .progress import Observation
from .queue_policy import QueueCursor, QueuePolicy
from .retention import RetentionPolicy
from .scheduler import Scheduler, _ScanProgress
from .steps import JobSteps
from .store import Backend

_RETRY = RetryPolicy()
_CACHE = CachePolicy()
_T = TypeVar("_T")


def _backend_default_intervals(backend: Backend) -> tuple[int, int]:
    mode = getattr(backend, "mode", BackendMode.MEMORY)
    if mode == BackendMode.SQLITE:
        return 750, 2000
    if mode == BackendMode.POSTGRES:
        notify = bool(getattr(backend, "notify_enabled", False))
        return (2000 if notify else 1000), 2000
    if mode in (BackendMode.REDIS, BackendMode.REDIS_MEMORY_FALLBACK):
        return 500, 2000
    return 250, 1000


class _LeaderTTLTooShort(JobLoomError):
    def __init__(self, interval_ms: int):
        super().__init__("invalid_argument")
        self.interval_ms = interval_ms

    def __str__(self) -> str:
        return (
            f"{self.code}: leader_ttl_ms must be at least {3 * self.interval_ms} "
            f"(3 × scheduler_interval_ms {self.interval_ms})"
        )


class JobLoom:
    """A producer, handler registry and opt-in supervised runtime on one event loop."""

    def __init__(
        self,
        backend: Backend | None = None,
        *,
        service_name: str = "default",
        instance_id: str | None = None,
        queue: str | None = None,
        queues: Sequence[str] | None = None,
        queue_policy: QueuePolicy | None = None,
        concurrency: int = 1,
        lease_ms: int = 30000,
        poll_interval_ms: int | None = None,
        scheduler_interval_ms: int | None = None,
        rescue_interval_ms: int = 5000,
        leader_ttl_ms: int = 15000,
        shutdown_timeout_ms: int = 30000,
        scheduler_only: bool = False,
        dispatch_policy: DispatchPolicy | None = None,
        dispatch_namespace: str | None = None,
        dispatch_leader: bool = False,
        schedule_page_size: int | None = None,
        observer: Callable[[Observation], None] | None = None,
        worker_metadata: Any = None,
        maintenance_policy: RetentionPolicy | None = None,
        maintenance_interval_ms: int | None = None,
    ):
        require(
            valid_text(service_name)
            and (queue is None or valid_text(queue))
            and (instance_id is None or valid_text(instance_id))
        )
        require(
            observer is None
            or callable(observer)
            and not inspect.iscoroutinefunction(observer)
        )
        require(type(scheduler_only) is bool)
        if queue_policy is not None:
            require(
                isinstance(queue_policy, QueuePolicy)
                and queue is None
                and queues is None
            )
        elif queues is not None:
            queue_policy = QueuePolicy("round_robin", queues)
        else:
            queue_policy = QueuePolicy("strict", (queue or "default",))
        self._queues = tuple(queue_policy.queues)
        self._cursor = QueueCursor(queue_policy)
        self.backend = backend if backend is not None else MemoryBackend()
        require((maintenance_policy is None) == (maintenance_interval_ms is None))
        if maintenance_policy is not None:
            require(isinstance(maintenance_policy, RetentionPolicy))
            check_int(maintenance_interval_ms, maximum=86_400_000)
            require(
                getattr(self.backend, "governance_enabled", True),
                "invalid_state_transition",
            )
            require(not getattr(self.backend, "read_only", False), "forbidden")
            require(
                all(
                    callable(getattr(self.backend, method, None))
                    for method in ("cleanup", "try_acquire", "renew", "release")
                ),
                "backend_unavailable",
            )
        self._maintenance_policy = maintenance_policy
        self._maintenance_ms = maintenance_interval_ms
        default_poll, default_sched = _backend_default_intervals(self.backend)
        resolved_poll = default_poll if poll_interval_ms is None else poll_interval_ms
        resolved_sched = (
            default_sched if scheduler_interval_ms is None else scheduler_interval_ms
        )
        check_int(concurrency, maximum=4096)
        for ms in (
            lease_ms,
            resolved_poll,
            resolved_sched,
            rescue_interval_ms,
            leader_ttl_ms,
            shutdown_timeout_ms,
        ):
            check_int(ms, maximum=86_400_000)
        require(lease_ms >= 3)
        if leader_ttl_ms < 3 * resolved_sched:
            raise _LeaderTTLTooShort(resolved_sched)
        self.instance_id = instance_id or new_id("inst")
        self.service_name = service_name
        self.queue, self.concurrency, self.lease_ms = (
            queue or "default",
            concurrency,
            lease_ms,
        )
        self.poll_interval_ms = resolved_poll
        self.scheduler_interval_ms = resolved_sched
        self._leader_ttl_ms = leader_ttl_ms
        self._poll = resolved_poll / 1000
        self._tick = resolved_sched / 1000
        self._dyn_poll = self._poll
        self._dyn_tick = self._tick
        self._local_limit = concurrency
        self._in_flight = 0
        self._draining = False
        self._spawned_workers = 0
        self._config_subscribers: dict[str, list[Callable[[EffectiveConfig], Any]]] = {}
        self._worker_wake = asyncio.Event()
        self._scheduler_wake = asyncio.Event()
        self._slot_release: asyncio.Event | None = None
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
        self._dispatch = Dispatcher(
            self, dispatch_namespace, dispatch_policy, dispatch_leader
        )
        if schedule_page_size is not None:
            check_int(schedule_page_size, maximum=64)
            self._capability("list_due_schedules")
        self._scheduler = Scheduler(self, leader_ttl_ms, schedule_page_size or 64)
        self._background: set[asyncio.Task] = set()
        self._stop: asyncio.Event | None = None
        self._done = asyncio.Event()
        self._stopping = False
        self._epoch = 0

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
        self,
        definition: ScheduleDef,
        handler: ScheduleHandler,
        *,
        expected_revision: int | None = None,
    ) -> ScheduleState:
        """Bind a callback to its observed revision; retired IDs require explicit CAS."""
        return await self._scheduler.register(definition, handler, expected_revision)

    async def declare_schedule(
        self,
        definition: ScheduleDef,
        target: EnqueueTarget,
        *,
        expected_revision: int,
    ) -> ScheduleDefinition:
        """Create with revision zero or replace the exact observed definition."""
        return await self._dispatch.declare(definition, target, expected_revision)

    async def set_schedule_paused(
        self,
        schedule_id: str,
        *,
        expected_revision: int,
        paused: bool,
    ) -> ScheduleDefinition:
        """Pause automatic Enqueue without moving its cursor or cancelling a Job."""
        require(type(paused) is bool)
        return await self._dispatch.change(schedule_id, expected_revision, paused)

    async def unregister_schedule(
        self, schedule_id: str, *, expected_revision: int
    ) -> ScheduleDefinition:
        """Retire one callback or authorized Enqueue, preserving identity and history."""
        return await self._dispatch.change(schedule_id, expected_revision, None)

    async def dispatch_schedule_now(
        self,
        schedule_id: str,
        *,
        expected_revision: int,
        request_id: str,
    ) -> ScheduleDelivery:
        """Deliver a manual intent, not a callback invocation or an execution outcome."""
        return await self._dispatch.manual(schedule_id, expected_revision, request_id)

    async def list_schedule_definitions(
        self, schedule_id: str | None = None
    ) -> list[ScheduleDefinition]:
        """List public definitions. Exact lookup also returns a retained tombstone."""
        return await self._capability("list_schedule_definitions")(schedule_id)

    async def list_schedule_deliveries(
        self,
        schedule_id: str,
        *,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[ScheduleDelivery]:
        """Page delivery receipts and the latest target status."""
        return await self._capability("list_schedule_deliveries")(
            schedule_id, limit=limit, before=before
        )

    async def list_job_steps(self, job_id: str) -> JobSteps:
        """Read committed metadata only; no handler or owner capability is required."""
        return await self._capability("list_job_steps")(job_id)

    async def list_run_finishes(self, run_id: str) -> RunFinishHistory:
        """Return up to 16 terminal generations and the truncation indicator."""
        return await self._capability("list_run_finishes")(run_id)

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
        on_finish: FinishPolicy | None = None,
    ) -> Run:
        """Submit one immutable batch and an optional authorized per-generation finish."""
        require(isinstance(items, (list, tuple)))
        try:
            members = [RunItem(**v) if isinstance(v, dict) else v for v in items]
        except TypeError:
            fail("invalid_argument")
        if on_finish is not None:
            on_finish = await self._dispatch.finish_policy(task_type, queue, on_finish)
        req = SubmitRunRequest(
            task_type,
            members,
            queue,
            run_concurrency,
            self._executor.budget(task_type, max_attempts),
            metadata_json,
            on_finish,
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

    def _capability(self, method: str) -> Callable:
        operation = getattr(self.backend, method, None)
        require(callable(operation), "backend_unavailable")
        return operation

    async def pause_queue(self, queue: str) -> QueuePauseState:
        """Pause starts without revoking leases or refusing admissions."""
        return await self._capability("pause_queue")(queue)

    async def resume_queue(self, queue: str) -> QueuePauseState:
        """Remove only the queue-wide pause."""
        return await self._capability("resume_queue")(queue)

    async def pause_job_type(self, queue: str, job_type: str) -> QueuePauseState:
        """Pause one type in the selected queue only."""
        return await self._capability("pause_job_type")(queue, job_type)

    async def resume_job_type(self, queue: str, job_type: str) -> QueuePauseState:
        """Remove one type pause without overriding the queue pause."""
        return await self._capability("resume_job_type")(queue, job_type)

    async def list_queue_pauses(self, **filters: Any) -> list[QueuePause]:
        """Page through active scopes by pause time and ID."""
        return await self._capability("list_queue_pauses")(**filters)

    async def cooldown_resource(self, resource_key: str, delay_ms: int) -> int:
        """Explicitly extend a shared cooldown, independently of retries."""
        return await self._capability("cooldown_resource")(resource_key, delay_ms)

    async def expire_jobs(self, limit: int = 16) -> int:
        """Settle one page of elapsed waiting Jobs without deleting history."""
        return await self._capability("expire_jobs")(limit)

    async def get_job_by_dedup_key(self, queue: str, dedup_key: str) -> Job | None:
        """Resolve an active binding, not a retained submission receipt."""
        return await self._capability("get_job_by_dedup_key")(queue, dedup_key)

    async def cancel_by_dedup_key(
        self,
        queue: str,
        dedup_key: str,
        expected_job_id: str,
        expected_fencing_token: int,
    ) -> Job:
        """Revoke only the exact Job and token previously observed."""
        return await self._capability("cancel_by_dedup_key")(
            queue, dedup_key, expected_job_id, expected_fencing_token
        )

    async def preview_dead_jobs(self, **filters: Any) -> list[Job]:
        """Preview a filtered page of standalone deaths."""
        return await self._capability("preview_dead_jobs")(**filters)

    async def replay_dead_jobs(
        self, targets: Sequence[ReplayTarget], *, max_per_second: int = 10
    ) -> list[ReplayResult]:
        """Requeue confirmed deaths with independent, paced outcomes."""
        return await self._capability("replay_dead_jobs")(
            targets, max_per_second=max_per_second
        )

    def _stopped(self, epoch: int) -> bool:
        # A foreground tick or queue sweep can outlive a completed shutdown.
        # Resetting the reusable runtime must not re-enable an older call.
        return (
            self._stopping
            or self._epoch != epoch
            or (self._stop is not None and self._stop.is_set())
        )

    async def _claim(
        self, queue: str | None, types: list[str], epoch: int
    ) -> ClaimedJob | None:
        if queue is None:
            queues = self._queues
            turn, start = self._cursor.reserve()
        else:
            queues = (queue,)
            turn = start = 0
        for skip in range(len(queues)):
            if (
                self._stopped(epoch)
                or self._draining
                or self._in_flight > self._local_limit
            ):
                return None
            index = (start + skip) % len(queues)
            rows = await self.backend.claim(
                self.instance_id,
                queue=queues[index],
                limit=1,
                lease_ms=self.lease_ms,
                accepted_job_types=types,
            )
            if rows:
                if skip:
                    self._cursor.won_after_hole(turn, index)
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
        epoch = self._epoch
        for count in range(limit):
            # Both one-shot and supervised calls share the live ceiling. No
            # await between the capacity check and reservation on this loop.
            while self._in_flight >= self._local_limit:
                if self._draining or self._stopped(epoch):
                    return count
                if self._slot_release is None:
                    self._slot_release = asyncio.Event()
                await self._wait_events(None, self._slot_release, self._stop)
            if self._draining or self._stopped(epoch):
                return count
            self._in_flight += 1
            try:
                claim = await self._claim(queue, types, epoch)
                if claim is None:
                    return count
                if self._registry is not None:
                    self._registry.wait.record(
                        max(0, claim.attempt.started_at - claim.job.run_at)
                    )
                await self._executor.job(claim)
            finally:
                self._in_flight -= 1
                self._wake_slots()
        return limit

    def _wake_slots(self) -> None:
        if self._slot_release is not None:
            self._slot_release.set()
            self._slot_release = None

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
        epoch = self._epoch
        count = len(await self.backend.rescue_expired_leases())
        try:
            if self._stopped(epoch):
                return
            if hasattr(self.backend, "expire_jobs") and getattr(
                self.backend, "governance_enabled", True
            ):
                await self.expire_jobs()
            if not self._stopped(epoch) and self._scheduler.available():
                count += len(await self.backend.rescue_schedule_leases())
        finally:
            if count:
                self._emit(Observation("rescued", count=count))

    async def _maintenance_loop(self, stop: asyncio.Event) -> None:
        """One pass per cadence, independent of scheduler leadership and rescue."""
        guard = None
        ttl = max(self._leader_ttl_ms, 3 * self._maintenance_ms)

        async def maintain() -> None:
            nonlocal guard
            if guard is None:
                guard = await self.backend.try_acquire(
                    "maintenance", self.instance_id, ttl
                )
            elif guard.lost.is_set():
                guard = None
            else:
                guard = await self.backend.renew(guard, ttl)
            if guard is not None and not stop.is_set():
                try:
                    await self.backend.cleanup(self._maintenance_policy, guard=guard)
                except JobLoomError as exc:
                    if exc.code == "fencing_mismatch":
                        guard.lost.set()
                        guard = None
                    raise

        try:
            await self._loop(maintain, self._maintenance_ms / 1000, stop)
        finally:
            if guard is not None and not guard.lost.is_set():
                await self.backend.release(guard)

    async def _loop(
        self,
        action: Callable,
        pause: float,
        stop: asyncio.Event,
    ) -> None:
        while not stop.is_set():
            try:
                await action()
            except Exception as exc:  # noqa: BLE001 - isolate each backend failure, emit only its public code
                self._emit(Observation("error", code=error_code(exc)))
            try:
                await asyncio.wait_for(stop.wait(), pause)
            except asyncio.TimeoutError:
                pass

    def _worker_queues(self) -> list[str]:
        return list(self._queues)

    def _worker_job_types(self) -> list[str]:
        return sorted(self._executor.jobs)

    def _supports_workers(self) -> bool:
        return (
            hasattr(self.backend, "upsert_worker")
            and hasattr(self.backend, "heartbeat_worker")
            and hasattr(self.backend, "deregister_worker")
        )

    def _supports_configs(self) -> bool:
        return (
            hasattr(self.backend, "get_config")
            and hasattr(self.backend, "list_configs")
            and hasattr(self.backend, "list_config_schemas")
        )

    async def upsert_config(
        self,
        scope_type: str,
        scope_id: str | None,
        config: dict[str, Any],
        *,
        namespace: str = RUNTIME_NAMESPACE,
        expected_revision: int | None = None,
        updated_by: str | None = None,
    ) -> ConfigEntry:
        """Validate against secret guard and built-in/registered schema, then persist."""
        require(hasattr(self.backend, "upsert_config"), "backend_unavailable")
        st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
        reject_sensitive_config(updated_by)
        canonical = normalize_config_object(config)
        schema = (
            None
            if ns == RUNTIME_NAMESPACE
            else await self.backend.get_config_schema(ns)
        )
        validate_config_write(st, sid, ns, canonical, schema)
        return await self.backend.upsert_config(
            st,
            sid,
            canonical,
            namespace=ns,
            expected_revision=expected_revision,
            updated_by=updated_by,
        )

    async def delete_config(
        self,
        scope_type: str,
        scope_id: str | None,
        *,
        namespace: str = RUNTIME_NAMESPACE,
    ) -> bool:
        """Delete a dynamic config entry."""
        require(hasattr(self.backend, "delete_config"), "backend_unavailable")
        st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
        return await self.backend.delete_config(st, sid, namespace=ns)

    async def list_configs(
        self,
        *,
        namespace: str | None = None,
        scope_type: str | None = None,
        scope_id: str | None = None,
    ) -> list[ConfigEntry]:
        """List matching dynamic config entries."""
        require(hasattr(self.backend, "list_configs"), "backend_unavailable")
        return await self.backend.list_configs(
            namespace=namespace, scope_type=scope_type, scope_id=scope_id
        )

    async def get_effective_config(
        self,
        namespace: str = RUNTIME_NAMESPACE,
        *,
        service_name: str | None = None,
        queue: str | None = None,
        worker_id: str | None = None,
    ) -> EffectiveConfig:
        """Resolve global < service < queue < worker config using RFC 7396 merge."""
        return await self._resolve_config(namespace, service_name, queue, worker_id)

    async def _resolve_config(
        self,
        namespace: str,
        service_name: str | None = None,
        queue: str | None = None,
        worker_id: str | None = None,
        *,
        stop: asyncio.Event | None = None,
    ) -> EffectiveConfig:
        require(hasattr(self.backend, "get_config"), "backend_unavailable")
        require(valid_config_namespace(namespace))
        svc = self.service_name if service_name is None else service_name
        qname = self._worker_queues()[0] if queue is None else queue
        wid = self.instance_id if worker_id is None else worker_id
        merged: dict[str, Any] = {}
        rev_sum = 0
        for st, sid in (
            ("global", GLOBAL_SCOPE_ID),
            ("service", svc),
            ("queue", qname),
            ("worker", wid),
        ):
            if stop is not None and stop.is_set():
                break  # A driver may return a late reply despite cancellation.
            if not sid:
                continue
            entry = await self.backend.get_config(st, sid, namespace=namespace)
            if entry is not None:
                merged = merge_config_patch(merged, entry.config_json)
                rev_sum += entry.revision
        return EffectiveConfig(namespace=namespace, config=merged, revision=rev_sum)

    async def register_config_schema(
        self,
        namespace: str,
        schema: dict[str, Any],
        *,
        description: str | None = None,
    ) -> ConfigSchema:
        """Register a custom JSON Schema for write validation and UI form rendering."""
        require(hasattr(self.backend, "upsert_config_schema"), "backend_unavailable")
        require(valid_config_namespace(namespace) and namespace != RUNTIME_NAMESPACE)
        if description is not None:
            require(valid_text(description))
            reject_sensitive_config(description)
        canonical = validate_config_schema(schema)
        return await self.backend.upsert_config_schema(
            namespace, canonical, description=description
        )

    async def list_config_schemas(self) -> list[ConfigSchema]:
        """List the built-in runtime schema alongside all registered custom schemas."""
        require(hasattr(self.backend, "list_config_schemas"), "backend_unavailable")
        stored = await self.backend.list_config_schemas()
        by_ns = {s.namespace: s for s in stored}
        by_ns[RUNTIME_NAMESPACE] = builtin_runtime_config_schema()
        return [by_ns[k] for k in sorted(by_ns)]

    def on_config_change(
        self, namespace: str, callback: Callable[[EffectiveConfig], Any]
    ) -> None:
        """Subscribe to hot-reloaded effective config changes for namespace."""
        require(valid_config_namespace(namespace) and callable(callback))
        self._config_subscribers.setdefault(namespace, []).append(callback)

    async def _register_worker(self) -> None:
        await self.backend.upsert_worker(
            self.instance_id,
            service_name=self.service_name,
            queues=self._worker_queues(),
            job_types=self._worker_job_types(),
            concurrency=self._local_limit,
            metadata_json=self._worker_metadata,
            status=WorkerStatus.DRAINING if self._draining else WorkerStatus.ONLINE,
            ttl_ms=self.lease_ms,
        )
        self._worker_registered = True

    async def _heartbeat_worker(self, stop: asyncio.Event) -> None:
        if stop.is_set():
            return
        if not self._worker_registered:
            await self._register_worker()
            return
        try:
            await self.backend.heartbeat_worker(
                self.instance_id,
                status=WorkerStatus.DRAINING if self._draining else WorkerStatus.ONLINE,
                ttl_ms=self.lease_ms,
                queues=self._worker_queues(),
                job_types=self._worker_job_types(),
                concurrency=self._local_limit,
            )
        except JobLoomError as exc:
            if exc.code != "not_found":
                raise
            if not stop.is_set():
                await self._register_worker()

    async def _worker_heartbeat_loop(self, stop: asyncio.Event) -> None:
        pause = self.lease_ms / 3000
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), pause)
                return
            except asyncio.TimeoutError:
                pass
            try:
                await self._heartbeat_worker(stop)
            except Exception as exc:  # noqa: BLE001 - isolate backend failures
                self._emit(Observation("error", code=error_code(exc)))

    @staticmethod
    async def _wait_events(
        timeout: float | None, *events: asyncio.Event | None
    ) -> None:
        tasks = [asyncio.create_task(ev.wait()) for ev in events if ev is not None]
        try:
            await asyncio.wait(
                tasks, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _wake_workers(self) -> None:
        # Replace instead of clearing a shared event: one sleeper must not
        # consume another's wakeup while a claim is still in progress.
        self._worker_wake.set()
        self._worker_wake = asyncio.Event()

    def _ensure_workers(self, stop: asyncio.Event) -> None:
        while self._spawned_workers < self._local_limit and not stop.is_set():
            self._spawn(self._worker_loop(stop, self._spawned_workers))
            self._spawned_workers += 1

    async def _worker_loop(self, stop: asyncio.Event, slot: int) -> None:
        while not stop.is_set():
            wake = self._worker_wake
            if self._draining or slot >= self._local_limit:
                await self._wait_events(None, stop, wake)
                continue
            try:
                if await self._run_once():
                    continue
            except Exception as exc:  # noqa: BLE001 - isolate backend failures
                self._emit(Observation("error", code=error_code(exc)))
            await self._wait_events(self._dyn_poll, stop, wake)

    async def _scheduler_loop(self, stop: asyncio.Event) -> None:
        self._scheduler.managed = _ScanProgress(asyncio.current_task())
        while not stop.is_set():
            wake = self._scheduler_wake
            try:
                await self.tick()
            except Exception as exc:  # noqa: BLE001
                self._emit(Observation("error", code=error_code(exc)))
            pause = self._dyn_tick
            if self._scheduler.participating:
                pause = min(pause, self._leader_ttl_ms / 3000)
            await self._wait_events(pause, stop, wake)

    def _apply_runtime_config(
        self, cfg: dict[str, Any], stop: asyncio.Event, workers_enabled: bool
    ) -> None:
        local_limit = self.concurrency
        val = cfg.get("local_limit")
        if type(val) is int and 1 <= val <= 4096:
            local_limit = val
        draining = bool(cfg.get("draining", False))
        poll = self._poll
        poll_ms = cfg.get("poll_interval_ms")
        if type(poll_ms) is int and 1 <= poll_ms <= 86_400_000:
            poll = poll_ms / 1000
        tick = self._tick
        sched_ms = cfg.get("scheduler_interval_ms")
        if (
            type(sched_ms) is int
            and 1 <= sched_ms <= 86_400_000
            and sched_ms * 3 <= self._leader_ttl_ms
        ):
            tick = sched_ms / 1000
        self._local_limit = local_limit
        self._draining = draining
        self._dyn_poll = poll
        if tick != self._dyn_tick:
            self._dyn_tick = tick
            self._scheduler_wake.set()
            self._scheduler_wake = asyncio.Event()
        self._wake_workers()
        self._wake_slots()
        if workers_enabled:
            self._ensure_workers(stop)

    @staticmethod
    async def _startup_check(
        check: Coroutine[Any, Any, _T],
        stop: asyncio.Event,
        *,
        stop_on_cancel: bool = False,
    ) -> _T | None:
        """Join cancelled startup checks before returning control to the host."""
        pending = asyncio.create_task(check)
        stopped = asyncio.create_task(stop.wait())
        try:
            await asyncio.wait((pending, stopped), return_when=asyncio.FIRST_COMPLETED)
            if not stop.is_set():
                return await pending
        except asyncio.CancelledError:
            # After preflight start() owns the stop signal. Set it before
            # cancelling a read that might otherwise continue to the next scope.
            if stop_on_cancel:
                stop.set()
            raise
        finally:
            pending.cancel()
            stopped.cancel()
            await asyncio.gather(pending, stopped, return_exceptions=True)
        return None

    async def _sync_configs_once(
        self,
        previous: dict[str, tuple[int, str]],
        stop: asyncio.Event,
        workers_enabled: bool,
        *,
        initial: bool = False,
    ) -> None:
        namespaces = [RUNTIME_NAMESPACE] + [
            ns for ns in self._config_subscribers if ns != RUNTIME_NAMESPACE
        ]
        for ns in namespaces:
            if stop.is_set():
                return
            try:
                # Only interrupt startup reads, never the host's change callbacks.
                read = self._resolve_config(ns, stop=stop)
                if initial:
                    eff = await self._startup_check(read, stop, stop_on_cancel=True)
                else:
                    eff = await read
            except Exception as exc:  # noqa: BLE001
                self._emit(Observation("error", code=error_code(exc)))
                continue
            if eff is None or stop.is_set():
                return
            snapshot = (eff.revision, encode_json(eff.config))
            if previous.get(ns) == snapshot:
                continue
            previous[ns] = snapshot
            if ns == RUNTIME_NAMESPACE:
                self._apply_runtime_config(eff.config, stop, workers_enabled)
            for cb in list(self._config_subscribers.get(ns, ())):
                if stop.is_set():
                    return
                try:
                    res = cb(replace(eff, config=snapshot_json(eff.config)))
                    if inspect.isawaitable(res):
                        await res
                except Exception as exc:  # noqa: BLE001
                    self._emit(Observation("error", code=error_code(exc)))

    async def _config_watch_loop(
        self,
        previous: dict[str, tuple[int, str]],
        stop: asyncio.Event,
        workers_enabled: bool,
    ) -> None:
        period = max(0.05, min(self.lease_ms / 3000, 5.0))
        wakeup: asyncio.Event | None = getattr(self.backend, "wakeup_event", None)
        while not stop.is_set():
            await self._wait_events(period, stop, wakeup)
            if stop.is_set():
                return
            notified = wakeup is not None and wakeup.is_set()
            if notified:
                wakeup.clear()
            await self._sync_configs_once(previous, stop, workers_enabled)
            if notified:
                self._wake_workers()

    async def start(
        self, stop: asyncio.Event | None = None, *, started: asyncio.Event | None = None
    ) -> None:
        """Run workers, scheduling and lease recovery until stop or cancellation.

        Pass a fresh, unset event as `started` to signal once after preflight
        and loop launch. It is not a health check. Supervise this coroutine
        as well: a failed or cancelled startup leaves the event unset.
        """
        require(self._stop is None and not self._stopping, "already_exists")
        require(not getattr(self.backend, "read_only", False), "forbidden")
        self._dispatch.check_scheduler()
        stop = stop if stop is not None else asyncio.Event()
        require(isinstance(stop, asyncio.Event))
        if started is not None:
            require(
                isinstance(started, asyncio.Event)
                and started is not stop
                and not started.is_set()
            )
        self._stop = stop
        self._done.clear()
        self._local_limit = self.concurrency
        self._draining = False
        self._dyn_poll = self._poll
        self._dyn_tick = self._tick
        self._spawned_workers = 0
        workers_enabled = bool(self._executor.jobs and not self._scheduler_only)
        needs_drain = False
        try:
            await self._scheduler.preflight(stop)
            if stop.is_set():
                return
            needs_drain = True
            if self._supports_configs():
                previous: dict[str, tuple[int, str]] = {}
                await self._sync_configs_once(
                    previous, stop, workers_enabled=False, initial=True
                )
                if stop.is_set():
                    return
                self._spawn(self._config_watch_loop(previous, stop, workers_enabled))
            if not self._scheduler_only and self._supports_workers():
                try:
                    await self._register_worker()
                except Exception as exc:  # noqa: BLE001 - retry on heartbeat loop if backend is offline
                    self._emit(Observation("error", code=error_code(exc)))
                if stop.is_set():
                    return
                self._spawn(self._worker_heartbeat_loop(stop))
            if workers_enabled:
                self._ensure_workers(stop)
            self._spawn(self._scheduler_loop(stop))
            self._spawn(self._loop(self._reconcile, self._rescue, stop))
            if self._maintenance_policy is not None:
                self._spawn(self._maintenance_loop(stop))
            if started is not None and not stop.is_set():
                started.set()
            await stop.wait()
        finally:
            try:
                if needs_drain:
                    stop.set()
                    await self._drain()
            finally:
                self._stop = None
                self._local_limit = self.concurrency
                self._draining = False
                self._wake_slots()
                self._done.set()

    async def _drain(self) -> None:
        self._stopping = True
        self._scheduler.managed = None
        self._epoch += 1
        self._wake_slots()
        deadline = asyncio.get_running_loop().time() + self._grace

        async def mark_draining() -> None:
            with suppress(Exception):
                await self.backend.heartbeat_worker(
                    self.instance_id,
                    status=WorkerStatus.DRAINING,
                    ttl_ms=self.lease_ms,
                )

        async def wait_until_idle() -> None:
            # A pending admission can create a callback before it completes.
            # Resample the tracked tasks until no admitted work remains.
            while active := {
                task
                for task in self._background | self._executor._cancelled
                if not task.done()
            }:
                remaining = deadline - asyncio.get_running_loop().time()
                _, pending = await asyncio.wait(active, timeout=max(0, remaining))
                if pending:
                    for task in pending:
                        task.cancel()
                    await asyncio.sleep(0)
                    fail("backend_unavailable")

        # Presence I/O must not extend the handler grace period. Keep this write
        # out of the cancellation set and join it before deregistration.
        draining = None
        if self._worker_registered and self._supports_workers():
            draining = asyncio.create_task(mark_draining())
        try:
            await wait_until_idle()
            self._spawn(self._scheduler.release())
            await wait_until_idle()
        finally:
            if draining is not None:
                await draining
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
