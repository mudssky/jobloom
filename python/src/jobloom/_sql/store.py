"""Relational backend surface; connection ownership stays with the selected driver."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import Any, TypeVar

from .. import transitions as tx
from ..config import RUNTIME_NAMESPACE, ConfigEntry, ConfigSchema
from ..contracts import BackendMode, DatabaseNamingConfig, ScheduleDef
from ..dispatch import (
    RunFinishHistory,
    ScheduleDefinition,
    ScheduleDelivery,
    due_bounds,
)
from ..errors import require
from ..governance import DeadPage, Governance, QueuePause, QueuePauseState
from ..models import (
    JOB_STATES,
    RUN_STATES,
    Attempt,
    CacheEntry,
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
    EnqueueTarget,
    Job,
    LeaderGuard,
    QueueStats,
    ResourceLimit,
    Run,
    ScheduleOwner,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    Worker,
    WorkerFilter,
    WorkerStatus,
    check_claim,
    check_int,
    prepare_batch,
    valid_id,
)
from ..presence import WorkerPresence
from ..retention import _DISABLED, CleanupResult, RetentionPolicy
from ..steps import JobSteps, check_key, check_write
from . import cleanup, configs, jobs, read, schedules, steps, workers
from .layout import Layout
from .session import Session, retry_busy

T = TypeVar("T")


_DEFAULT_NAMES = DatabaseNamingConfig()


class SQLStore(Governance, WorkerPresence):
    """Shared SQLite and PostgreSQL capabilities, without a mandatory driver."""

    mode: BackendMode
    supports_run_finish = True
    degraded = False

    def __init__(
        self, naming: DatabaseNamingConfig, read_only: bool, history_limit: int = 100
    ):
        self._history_limit = check_int(history_limit, maximum=1000)
        self._layout = Layout(self.mode == BackendMode.POSTGRES, naming)
        self._read_only = read_only
        self._closed = False
        self._notify = False

    def _fire_wakeup(self) -> None:
        pass

    @property
    def read_only(self) -> bool:
        """Read-only handles cannot own runtime or maintenance loops."""
        return self._read_only

    def _session(self) -> AbstractAsyncContextManager[Session]:
        raise NotImplementedError

    def _has_transaction(self, connection: Any) -> bool:
        raise NotImplementedError

    async def close(self) -> None:
        """Close owned connections after the host has drained its workers."""
        raise NotImplementedError

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    @classmethod
    def upgrade_sql(cls, *, naming: DatabaseNamingConfig = _DEFAULT_NAMES) -> str:
        """Return standalone SQL for an empty namespace; never connect."""
        return Layout(cls.mode == BackendMode.POSTGRES, naming).upgrade_sql()

    def _writable(self) -> None:
        require(not self._read_only, "forbidden")
        require(not self._closed, "backend_unavailable")

    async def _prepare(self, auto_migrate: bool) -> None:
        if auto_migrate:
            await self._write(self._layout.prepare, True)
        else:
            async with self._session() as q:
                await self._layout.prepare(q, False)

    async def _owned(
        self, q: Session, fn: Callable[..., Awaitable[T]], *args: Any, **kwargs: Any
    ) -> T:
        self._writable()
        try:
            q.woke = False  # Pooled sessions must not replay a prior commit hint.
            # Capacity and ownership checks after lock waits require a fresh
            # statement snapshot, even if the server defaults to REPEATABLE READ.
            await q.execute(
                "BEGIN ISOLATION LEVEL READ COMMITTED" if q.pg else "BEGIN IMMEDIATE"
            )
            if q.pg:
                await q.execute("""SELECT set_config('lock_timeout','5s',true)
                    WHERE current_setting('lock_timeout')::interval NOT BETWEEN interval '1 ms' AND interval '5 s'""")
            value = await fn(q, *args, **kwargs)
            await q.execute("COMMIT")
            if q.woke:
                self._fire_wakeup()
            return value
        except BaseException:
            # Includes cancellation while aiosqlite is still executing BEGIN
            # on its worker thread. Never return a dirty connection for reuse.
            try:
                await q.connection.rollback()
            except BaseException:  # noqa: BLE001 - discard a failed session before propagating cancellation
                await q.connection.close()
            raise

    async def _write(
        self, fn: Callable[..., Awaitable[T]], *args: Any, **kwargs: Any
    ) -> T:
        self._writable()

        async def attempt() -> T:
            async with self._session() as q:
                return await self._owned(q, fn, *args, **kwargs)

        return await retry_busy(attempt)

    async def now(self) -> int:
        """Read the authority clock in UTC milliseconds."""
        async with self._session() as q:
            return await q.now()

    async def cleanup(
        self, policy: RetentionPolicy = _DISABLED, *, guard: LeaderGuard | None = None
    ) -> CleanupResult:
        """Return counts only after a confirmed commit in this SQL namespace."""
        self._writable()
        require(isinstance(policy, RetentionPolicy))
        return await self._write(cleanup.cleanup, policy, guard)

    async def _set_pause(self, state: QueuePauseState) -> QueuePauseState:
        return await self._write(jobs.set_pause, state)

    async def list_queue_pauses(
        self, *, queue: str | None = None, limit: int = 50, before: Cursor | None = None
    ) -> list[QueuePause]:
        """List active scopes by pause time and ID, newest first."""
        async with self._session() as q:
            return await read.pauses(q, queue, limit, before)

    async def _dead_page(self, query: DeadPage) -> list[Job]:
        async with self._session() as q:
            return await read.dead_page(q, query)

    async def get_job_by_dedup_key(self, queue: str, dedup_key: str) -> Job | None:
        """Return the current active binding, if any."""
        async with self._session() as q:
            return await jobs.bound_job(q, queue, dedup_key)

    async def cancel_by_dedup_key(
        self,
        queue: str,
        dedup_key: str,
        expected_job_id: str,
        expected_fencing_token: int,
    ) -> Job:
        """Cancel only the observed active owner, never its replacement."""
        return await self._write(
            jobs.cancel_bound, queue, dedup_key, expected_job_id, expected_fencing_token
        )

    async def enqueue_in_tx(
        self, connection: Any, request: EnqueueRequest
    ) -> EnqueueOutcome:
        """Borrow an active native transaction, never retry, commit or roll it back."""
        self._writable()
        require(self._has_transaction(connection))
        q = Session(connection, self._layout)
        # pg_notify is transactional: the host still owns commit or rollback.
        return await jobs.admit(q, request.normalized())

    async def enqueue(self, request: EnqueueRequest) -> EnqueueOutcome:
        """Submit one standalone job or return its retained receipt."""
        return await self._write(jobs.admit, request.normalized())

    async def enqueue_batch(self, items: list[EnqueueRequest]) -> list[Job]:
        """Atomically admit a strict batch, even when it spans SQL statements."""
        return await self._write(jobs.batch, prepare_batch(items))

    async def claim(
        self,
        worker_id: str,
        *,
        queue: str = "default",
        limit: int = 1,
        lease_ms: int = 30000,
        accepted_job_types: list[str] | None = None,
    ) -> list[ClaimedJob]:
        """Reserve slots and Attempts in priority order, skipping locked PG rows."""
        check_claim(worker_id, queue, limit, lease_ms, accepted_job_types)
        types = None if accepted_job_types is None else list(accepted_job_types)
        return await self._write(jobs.claim, worker_id, queue, limit, lease_ms, types)

    async def load_step(
        self, job_id: str, attempt_id: str, fencing_token: int, step_key: str
    ) -> str | None:
        """Read and, on a cross-attempt hit, update the single reuse receipt."""
        check_key(step_key)
        return await self._write(
            steps.load, job_id, attempt_id, fencing_token, step_key
        )

    async def commit_step(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        step_key: str,
        result_json: str,
        *,
        label: str | None = None,
    ) -> None:
        """Serialize a checkpoint with other owners and cleanup, never with user work."""
        size = check_write(step_key, result_json, label)
        await self._write(
            steps.commit,
            job_id,
            attempt_id,
            fencing_token,
            step_key,
            result_json,
            size,
            label,
        )

    async def list_job_steps(self, job_id: str) -> JobSteps:
        """Read only metadata, including on read-only connections."""
        require(valid_id(job_id))
        async with self._session() as q:
            return await steps.timeline(q, job_id)

    async def heartbeat(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        *,
        lease_ms: int = 30000,
        phase: str | None = None,
    ) -> None:
        """Extend a live Attempt only; update the job and phase together."""
        await self._write(
            jobs.heartbeat, job_id, attempt_id, fencing_token, lease_ms, phase
        )

    async def complete(
        self, job_id: str, attempt_id: str, fencing_token: int, result_json: Any = None
    ) -> Job:
        """Settle a successful Attempt under the original proof."""
        return await self._write(
            jobs.finish,
            job_id,
            "completed",
            attempt_id=attempt_id,
            token=fencing_token,
            result_json=result_json,
        )

    async def fail_or_retry(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        *,
        error_code: str | None = None,
        error_message: str | None = None,
        retry_at: int | None = None,
    ) -> Job:
        """Close a live Attempt and apply its retry budget."""
        return await self._write(
            jobs.finish,
            job_id,
            "failed",
            attempt_id=attempt_id,
            token=fencing_token,
            error_code=error_code,
            error_message=error_message,
            retry_at=retry_at,
        )

    async def retry_dead_job(
        self, job_id: str, *, expected_fencing_token: int | None = None
    ) -> Job:
        """Reopen a dead job without resetting its lifetime attempt identity."""
        return await self._write(jobs.retry_dead, job_id, expected_fencing_token)

    async def expire_jobs(self, limit: int = 16) -> int:
        """Settle a bounded page of elapsed waiting Jobs across all queues."""
        return await self._write(jobs.expire, limit)

    async def cancel_job(self, job_id: str) -> Job:
        """Revoke unfinished work in one transaction."""
        return await self._write(jobs.finish, job_id, "cancelled")

    async def rescue_expired_leases(self) -> list[str]:
        """Recheck and recover at most 256 expired leases per pass."""
        return await self._write(jobs.rescue)

    async def submit_run(self, request: SubmitRunRequest) -> Run:
        """Create a new immutable batch and all its members."""
        return await self._write(jobs.submit, request)

    async def pause_run(self, run_id: str) -> Run:
        """Suspend new claims without interrupting active Attempts."""
        return await self._write(jobs.control, run_id, "paused")

    async def resume_run(self, run_id: str) -> Run:
        """Reopen admission to a paused nonterminal Run."""
        return await self._write(jobs.control, run_id, "active")

    async def cancel_run(self, run_id: str) -> Run:
        """Cancel unfinished members and revoke their Attempts."""
        return await self._write(jobs.control, run_id, "cancelled")

    async def clone_run(self, run_id: str, reason: str | None = None) -> Run:
        """Create an independent child containing every original input."""
        return await self._write(jobs.child, run_id, "clone", reason)

    async def rerun_failed(self, run_id: str, reason: str | None = None) -> Run:
        """Create a child with just the dead inputs."""
        return await self._write(jobs.child, run_id, "failed", reason)

    async def get_job(self, job_id: str) -> Job:
        """Read one private job snapshot by opaque ID."""
        async with self._session() as q:
            return await q.get(Job, job_id)

    async def get_run(self, run_id: str) -> Run:
        """Read a Run with its current counters."""
        async with self._session() as q:
            return await q.get(Run, run_id)

    async def list_jobs(
        self,
        *,
        queue: str | None = None,
        job_type: str | None = None,
        status: str | None = None,
        run_id: str | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Job]:
        """Filter jobs before applying the descending cursor and limit."""
        require(status is None or status in JOB_STATES)
        async with self._session() as q:
            return await read.page(
                q,
                Job,
                limit,
                before,
                queue=queue,
                job_type=job_type,
                status=status,
                run_id=run_id,
            )

    async def list_runs(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Run]:
        """Page Run snapshots by creation time and bytewise ID."""
        require(status is None or status in RUN_STATES)
        async with self._session() as q:
            return await read.page(q, Run, limit, before, status=status)

    async def list_attempts(
        self, job_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[Attempt]:
        """List a job's retained Attempts or reject a missing parent."""
        async with self._session() as q:
            await q.scalar(f"SELECT 1 FROM {q.jobs} WHERE id=?", job_id)
            return await read.page(q, Attempt, limit, before, job_id=job_id)

    async def queue_stats(self) -> list[QueueStats]:
        """Count retained jobs by queue and lifecycle state."""
        async with self._session() as q:
            return await read.stats(q)

    async def cache_get(self, key: str) -> CacheEntry | None:
        """Return a fresh entry, including JSON null, or None for a miss."""
        async with self._session() as q:
            return await read.cache_get(q, key)

    async def cache_set(
        self, key: str, value_json: Any, expires_at: int | None
    ) -> None:
        """Publish a cache value under an explicit key."""
        await self._write(read.cache_set, key, value_json, expires_at)

    async def upsert_schedule(
        self,
        definition: ScheduleDef,
        initial_next_run_at: int | None,
        *,
        expected_revision: int | None = None,
    ) -> ScheduleState:
        """Replace changed definitions without resetting pause, guard or history."""
        return await self._write(
            schedules.upsert,
            tx.definition_values(definition),
            initial_next_run_at,
            expected_revision,
        )

    async def declare_schedule(
        self,
        definition: ScheduleDef,
        target: EnqueueTarget,
        initial_next_run_at: int,
        *,
        expected_revision: int,
    ) -> ScheduleState:
        """Declare or replace Enqueue under an exact missing/live/retired precondition."""
        return await self._write(
            schedules.upsert,
            tx.enqueue_values(definition, target),
            initial_next_run_at,
            expected_revision,
        )

    async def set_schedule_paused(
        self, schedule_id: str, *, expected_revision: int, paused: bool
    ) -> ScheduleState:
        """Change an Enqueue pause at the observed revision."""
        require(type(paused) is bool)
        return await self._write(
            schedules.change, schedule_id, expected_revision, paused
        )

    async def unregister_schedule(
        self, schedule_id: str, *, expected_revision: int
    ) -> ScheduleState:
        """Keep the current identity and automatic watermark, not its private input."""
        return await self._write(schedules.change, schedule_id, expected_revision, None)

    async def dispatch_schedule(
        self,
        schedule_id: str,
        *,
        instance_id: str,
        expected_revision: int,
        trigger_source: str,
        request_id: str | None = None,
        scheduled_for: int | None = None,
        next_run_at: int | None = None,
        leader: LeaderGuard | None = None,
    ) -> ScheduleDelivery:
        """Admit a Job and the bound finished receipt in the same owned transaction."""
        return await self._write(
            schedules.dispatch,
            schedule_id,
            instance_id,
            expected_revision,
            trigger_source,
            request_id,
            scheduled_for,
            next_run_at,
            leader,
            self._history_limit,
        )

    async def list_due_schedules(
        self,
        cutoff: int,
        *,
        limit: int = 64,
        after: Cursor | None = None,
    ) -> list[ScheduleState]:
        """Fetch a single private seek page, without lookahead or a per-row read."""
        due_bounds(cutoff, limit, after)
        async with self._session() as q:
            predicate = (
                "WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted AND next_run_at IS NOT NULL "
                f"AND next_run_at<=? AND next_run_at<={q.live}"
            )
            args = [q.stamp(cutoff)]
            if after is not None:
                predicate += f" AND (next_run_at,id{q.collation})>(?,?)"
                args.extend((q.stamp(after[0]), after[1]))
            return await q.records(
                ScheduleState,
                predicate + f" ORDER BY next_run_at,id{q.collation} LIMIT ?",
                *args,
                limit,
            )

    async def list_schedule_definitions(
        self, schedule_id: str | None = None
    ) -> list[ScheduleDefinition]:
        """The public inventory excludes tombstones except on exact lookup."""
        if schedule_id is None:
            states = await self.list_schedules()
        else:
            require(valid_id(schedule_id))
            async with self._session() as q:
                states = await q.records(ScheduleState, "WHERE id=?", schedule_id)
        return [ScheduleDefinition.project(row) for row in states]

    async def list_schedule_deliveries(
        self,
        schedule_id: str,
        *,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[ScheduleDelivery]:
        """Page deliveries with a single join for the current target status."""
        async with self._session() as q:
            return await read.deliveries(q, schedule_id, limit, before)

    async def list_run_finishes(self, run_id: str) -> RunFinishHistory:
        """Read sealed generations without reconstructing old counts."""
        async with self._session() as q:
            return await read.finishes(q, run_id)

    async def get_schedule(self, schedule_id: str) -> ScheduleState:
        """Read one definition and its current cursor."""
        async with self._session() as q:
            return await q.get(ScheduleState, schedule_id)

    async def list_schedules(self) -> list[ScheduleState]:
        """List definitions in ascending ID order."""
        async with self._session() as q:
            return await q.records(
                ScheduleState, "WHERE NOT deleted ORDER BY id" + q.collation
            )

    async def list_schedule_runs(
        self, schedule_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[ScheduleRun]:
        """Page executions including active rows."""
        async with self._session() as q:
            await q.scalar(f"SELECT 1 FROM {q.schedules} WHERE id=?", schedule_id)
            return await read.page(
                q, ScheduleRun, limit, before, schedule_id=schedule_id
            )

    async def pause_schedule(self, schedule_id: str) -> ScheduleState:
        """Pause automatic dispatch without moving the cursor."""
        return await self._write(schedules.pause, schedule_id, True)

    async def resume_schedule(self, schedule_id: str) -> ScheduleState:
        """Resume automatic dispatch without moving the cursor."""
        return await self._write(schedules.pause, schedule_id, False)

    async def claim_schedule_run(
        self,
        schedule_id: str,
        *,
        instance_id: str,
        trigger_source: str,
        expected_revision: int | None = None,
        scheduled_for: int | None = None,
        next_run_at: int | None = None,
        leader: LeaderGuard | None = None,
        lease_ms: int = 30000,
    ) -> ScheduleRun:
        """Reserve a manual execution or consume the observed automatic occurrence."""
        return await self._write(
            schedules.claim,
            schedule_id,
            instance_id,
            trigger_source,
            expected_revision,
            scheduled_for,
            next_run_at,
            leader,
            lease_ms,
        )

    async def heartbeat_schedule_run(
        self, owner: ScheduleOwner, *, lease_ms: int = 30000
    ) -> None:
        """Renew a live schedule execution without shortening its lease."""
        await self._write(schedules.heartbeat, owner, lease_ms)

    async def finish_schedule_run(
        self,
        owner: ScheduleOwner,
        status: str,
        *,
        summary: str | None = None,
        error_message: str | None = None,
    ) -> ScheduleRun:
        """Publish a summary exactly once per live execution."""
        return await self._write(
            schedules.finish, owner, status, summary, error_message
        )

    async def rescue_schedule_leases(self) -> list[str]:
        """Fail expired schedule executions without repeating the same tick."""
        return await self._write(schedules.rescue)

    async def try_acquire(
        self, lock_name: str, holder_id: str, ttl_ms: int
    ) -> LeaderGuard | None:
        """Retain the row on release so the next acquisition advances generation."""
        return await self._write(schedules.acquire, lock_name, holder_id, ttl_ms)

    async def renew(self, guard: LeaderGuard, ttl_ms: int) -> LeaderGuard | None:
        """Conditionally extend the exact unexpired generation."""
        current = await self._write(schedules.change_term, guard, ttl_ms)
        if current is None:
            guard.lost.set()
        return current

    async def release(self, guard: LeaderGuard) -> bool:
        """Expire exactly the matching generation."""
        current = await self._write(schedules.change_term, guard, None)
        guard.lost.set()
        return current is not None

    async def _save_worker(
        self, worker_id: str, ttl_ms: int, values: dict[str, Any], *, heartbeat: bool
    ) -> Worker:
        return await self._write(
            workers.save_worker, worker_id, ttl_ms, values, heartbeat
        )

    async def deregister_worker(self, worker_id: str) -> bool:
        """Mark an existing worker offline immediately."""
        return await self._write(workers.deregister_worker, worker_id)

    async def list_workers(
        self,
        filter: WorkerFilter | None = None,
        *,
        status: str | WorkerStatus | None = None,
        queue: str | None = None,
        job_type: str | None = None,
    ) -> list[Worker]:
        """List workers by worker_id ASC, projecting expired rows as offline."""
        async with self._session() as q:
            return await workers.list_workers(
                q, filter, status=status, queue=queue, job_type=job_type
            )

    async def set_resource_limit(
        self,
        resource_key: str,
        max_concurrency: int | None = None,
        min_interval_ms: int | None = None,
    ) -> ResourceLimit:
        """Replace the quota; retain an outstanding cooldown independently."""
        return await self._write(
            workers.set_resource_limit, resource_key, max_concurrency, min_interval_ms
        )

    async def cooldown_resource(self, resource_key: str, delay_ms: int) -> int:
        """Extend a configured resource's shared not-before instant."""
        return await self._write(workers.cooldown_resource, resource_key, delay_ms)

    async def delete_resource_limit(self, resource_key: str) -> bool:
        """Remove a shared resource limit if configured."""
        return await self._write(workers.delete_resource_limit, resource_key)

    async def get_resource_limit(self, resource_key: str) -> ResourceLimit | None:
        """Fetch one shared resource limit or None if unconfigured."""
        async with self._session() as q:
            return await workers.get_resource_limit(q, resource_key)

    async def list_resource_limits(self) -> list[ResourceLimit]:
        """List all configured shared resource limits ordered by resource_key ASC."""
        async with self._session() as q:
            return await workers.list_resource_limits(q)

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
        """Create or update a dynamic config entry with optional optimistic CAS."""
        return await self._write(
            configs.upsert_config,
            scope_type,
            scope_id,
            config,
            namespace=namespace,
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
        """Delete a dynamic config entry if present."""
        return await self._write(configs.delete_config, scope_type, scope_id, namespace)

    async def get_config(
        self,
        scope_type: str,
        scope_id: str | None,
        *,
        namespace: str = RUNTIME_NAMESPACE,
    ) -> ConfigEntry | None:
        """Fetch one dynamic config entry or None if absent."""
        async with self._session() as q:
            return await configs.get_config(q, scope_type, scope_id, namespace)

    async def list_configs(
        self,
        *,
        namespace: str | None = None,
        scope_type: str | None = None,
        scope_id: str | None = None,
    ) -> list[ConfigEntry]:
        """List matching dynamic config entries ordered by (namespace, scope_type, scope_id) ASC."""
        async with self._session() as q:
            return await configs.list_configs(
                q, namespace=namespace, scope_type=scope_type, scope_id=scope_id
            )

    async def upsert_config_schema(
        self,
        namespace: str,
        schema: dict[str, Any],
        *,
        description: str | None = None,
    ) -> ConfigSchema:
        """Persist a JSON Schema for a custom dynamic config namespace."""
        return await self._write(
            configs.upsert_config_schema, namespace, schema, description
        )

    async def get_config_schema(self, namespace: str) -> ConfigSchema | None:
        """Fetch one registered config schema or None if absent."""
        async with self._session() as q:
            return await configs.get_config_schema(q, namespace)

    async def list_config_schemas(self) -> list[ConfigSchema]:
        """List all registered custom config schemas ordered by namespace ASC."""
        async with self._session() as q:
            return await configs.list_config_schemas(q)
