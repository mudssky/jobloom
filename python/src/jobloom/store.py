"""Replaceable asynchronous capabilities. None of these depends on HTTP."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import MISSING
from typing import Any, Protocol

from .contracts import BackendMode, ScheduleDef
from .models import (
    Attempt,
    CacheEntry,
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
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
)


class OpsReader(Protocol):
    """The read-only Ops mount needs only queries, not a worker registry."""

    async def list_jobs(
        self,
        *,
        queue: str | None = None,
        job_type: str | None = None,
        status: str | None = None,
        run_id: str | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Job]: ...
    async def list_attempts(
        self, job_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[Attempt]: ...
    async def list_runs(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Run]: ...
    async def queue_stats(self) -> list[QueueStats]: ...
    async def list_schedules(self) -> list[ScheduleState]: ...
    async def list_schedule_runs(
        self, schedule_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[ScheduleRun]: ...
    async def list_workers(
        self,
        filter: WorkerFilter | None = None,
        *,
        status: str | WorkerStatus | None = None,
        queue: str | None = None,
        job_type: str | None = None,
    ) -> list[Worker]: ...


class QueueStore(Protocol):
    """Each mutation includes its Attempt, active key and parent Run slot."""

    async def enqueue(self, request: EnqueueRequest) -> EnqueueOutcome: ...
    async def enqueue_batch(self, items: list[EnqueueRequest]) -> list[Job]: ...
    async def get_job(self, job_id: str) -> Job: ...
    async def claim(
        self,
        worker_id: str,
        *,
        queue: str = "default",
        limit: int = 1,
        lease_ms: int = 30000,
        accepted_job_types: list[str] | None = None,
    ) -> list[ClaimedJob]: ...
    async def heartbeat(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        *,
        lease_ms: int = 30000,
        phase: str | None = None,
    ) -> None: ...
    async def complete(
        self, job_id: str, attempt_id: str, fencing_token: int, result_json: Any = None
    ) -> Job: ...
    async def fail_or_retry(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        *,
        error_code: str | None = None,
        error_message: str | None = None,
        retry_at: int | None = None,
    ) -> Job: ...
    async def retry_dead_job(self, job_id: str) -> Job: ...
    async def cancel_job(self, job_id: str) -> Job: ...
    async def rescue_expired_leases(self) -> list[str]: ...


class RunStore(Protocol):
    """A child always has fresh membership and its own capacity budget."""

    async def submit_run(self, request: SubmitRunRequest) -> Run: ...
    async def get_run(self, run_id: str) -> Run: ...
    async def pause_run(self, run_id: str) -> Run: ...
    async def resume_run(self, run_id: str) -> Run: ...
    async def cancel_run(self, run_id: str) -> Run: ...
    async def clone_run(self, run_id: str, reason: str | None = None) -> Run: ...
    async def rerun_failed(self, run_id: str, reason: str | None = None) -> Run: ...


class ScheduleStore(Protocol):
    """A dispatch compares the observed tick and revision under the write guard."""

    async def upsert_schedule(
        self, definition: ScheduleDef, initial_next_run_at: int | None
    ) -> ScheduleState: ...
    async def get_schedule(self, schedule_id: str) -> ScheduleState: ...
    async def pause_schedule(self, schedule_id: str) -> ScheduleState: ...
    async def resume_schedule(self, schedule_id: str) -> ScheduleState: ...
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
    ) -> ScheduleRun: ...
    async def heartbeat_schedule_run(
        self, owner: ScheduleOwner, *, lease_ms: int = 30000
    ) -> None: ...
    async def finish_schedule_run(
        self,
        owner: ScheduleOwner,
        status: str,
        *,
        summary: str | None = None,
        error_message: str | None = None,
    ) -> ScheduleRun: ...
    async def rescue_schedule_leases(self) -> list[str]: ...


class LeaderLock(Protocol):
    """Each acquisition, including by the same holder, has a new generation."""

    async def try_acquire(
        self, lock_name: str, holder_id: str, ttl_ms: int
    ) -> LeaderGuard | None: ...
    async def renew(self, guard: LeaderGuard, ttl_ms: int) -> LeaderGuard | None: ...
    async def release(self, guard: LeaderGuard) -> bool: ...


class CacheStore(Protocol):
    """Explicit-key cache. None is a miss, not JSON null."""

    async def cache_get(self, key: str) -> CacheEntry | None: ...
    async def cache_set(
        self, key: str, value_json: Any, expires_at: int | None
    ) -> None: ...


class WorkerStore(Protocol):
    """Worker registry presence and capability discovery."""

    async def upsert_worker(
        self,
        worker_id: str,
        *,
        service_name: str = "default",
        queues: Sequence[str] = (),
        job_types: Sequence[str] = (),
        concurrency: int = 1,
        metadata_json: Any = None,
        status: str | WorkerStatus = WorkerStatus.ONLINE,
        ttl_ms: int = 30000,
    ) -> Worker: ...
    async def heartbeat_worker(
        self,
        worker_id: str,
        *,
        status: str | WorkerStatus | None = None,
        ttl_ms: int = 30000,
        queues: Sequence[str] | None = None,
        job_types: Sequence[str] | None = None,
        concurrency: int | None = None,
        metadata_json: Any = MISSING,
    ) -> Worker: ...
    async def deregister_worker(self, worker_id: str) -> bool: ...
    async def list_workers(
        self,
        filter: WorkerFilter | None = None,
        *,
        status: str | WorkerStatus | None = None,
        queue: str | None = None,
        job_type: str | None = None,
    ) -> list[Worker]: ...


class ResourceLimitStore(Protocol):
    """Cross-process shared concurrency_key quotas and pacing intervals."""

    async def set_resource_limit(
        self,
        resource_key: str,
        max_concurrency: int | None = None,
        min_interval_ms: int | None = None,
    ) -> ResourceLimit: ...
    async def delete_resource_limit(self, resource_key: str) -> bool: ...
    async def get_resource_limit(self, resource_key: str) -> ResourceLimit | None: ...
    async def list_resource_limits(self) -> list[ResourceLimit]: ...


class Backend(
    OpsReader,
    QueueStore,
    RunStore,
    ScheduleStore,
    WorkerStore,
    ResourceLimitStore,
    Protocol,
):
    """Core storage. Leader and cache capabilities are required only when selected."""

    @property
    def mode(self) -> BackendMode: ...
    @property
    def degraded(self) -> bool: ...
    async def now(self) -> int: ...
