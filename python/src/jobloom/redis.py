"""Standalone Redis 7+ with explicit, process-local disposable fallback."""

from __future__ import annotations

import re
from dataclasses import asdict
from typing import Any

from ._redis import wire
from ._redis.shared import SharedStore
from .calendar import MAX_MS, instant
from .contracts import BackendMode, FallbackPolicy
from .errors import require
from .governance import (
    DeadPage,
    QueuePause,
    QueuePauseState,
    check_binding,
    check_maintenance,
)
from .memory import MemoryBackend
from .models import (
    ACTIVE,
    JOB_STATES,
    MAX_DURATION_MS,
    MAX_TOKEN,
    Attempt,
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    LeaderGuard,
    QueueStats,
    check_claim,
    check_int,
    encode_json,
    new_id,
    prepare_batch,
    valid_id,
    valid_text,
)
from .retention import _DISABLED, CleanupResult, RetentionPolicy
from .steps import JobSteps, check_key, check_write, decode_step
from .store import CacheStore


class _Local(MemoryBackend):
    """One local generation, including retained terminal jobs and attempts."""

    backlog = 0

    def _index(self, job: Job, before: str | None) -> None:
        # Update the count *inside* Memory's mutation lock, even on rescue.
        # Its job index is the ownership ledger; no second copy can go stale.
        super()._index(job, before)
        self.backlog += int(job.status in ACTIVE) - int(before in ACTIVE)

    def owns(self, job_id: str) -> bool:
        return job_id in self._jobs


class RedisBackend(SharedStore):
    """Use open() on the host event loop and close after stopping the Worker.

    A transport error after sending a mutation is outcome_unknown, not a
    reason to repeat it here or on another authority. Fallback is opt-in on
    both this backend and each new standalone submission.
    """

    _local: _Local | None = None

    @classmethod
    async def upgrade_storage(
        cls, url: str, *, key_prefix: str = "jobloom", limit: int = 16
    ) -> bool:
        """Advance one offline page through 0004; True means the final marker is installed.

        Fence all old writers first. Never retry an ambiguous response without
        reconciling the upgrade cursor and marker on the original authority.
        """
        require(
            isinstance(key_prefix, str)
            and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", key_prefix)
        )
        check_int(limit, maximum=64)
        async with cls(url, key_prefix, 100, False, 1) as backend:
            return await backend._link.call(
                "upgrade_storage",
                {"from_version": "0001", "to_version": "0004", "limit": limit},
                wire.upgraded,
                probe=True,
            )

    @classmethod
    async def open(
        cls,
        url: str,
        *,
        key_prefix: str = "jobloom",
        fallback: FallbackPolicy = FallbackPolicy.FAIL_CLOSED,
        read_only: bool = False,
        history_limit: int = 100,
        pool_size: int = 8,
    ) -> RedisBackend:
        """Verify the script and layout before exposing the backend to callers."""
        require(
            isinstance(key_prefix, str)
            and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", key_prefix)
        )
        require(type(read_only) is bool and fallback in tuple(FallbackPolicy))
        local = fallback == FallbackPolicy.FALLBACK_MEMORY
        require(not (read_only and local))
        check_int(history_limit, maximum=1000)
        check_int(pool_size, maximum=256)
        backend = cls(url, key_prefix, history_limit, read_only, pool_size)
        try:
            await backend._link.start(local)
            if local:
                backend._local = _Local()
            return backend
        except BaseException:
            await backend.close()
            raise

    async def __aenter__(self) -> RedisBackend:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Stop probing, retire leadership signals and close owned connections."""
        await self._link.close()

    async def cleanup(
        self, policy: RetentionPolicy = _DISABLED, *, guard: LeaderGuard | None = None
    ) -> CleanupResult:
        """Use the Redis rolling pass. Never delete a local fallback Job instead."""
        require(isinstance(policy, RetentionPolicy))
        check_maintenance(guard)
        if guard is not None or policy.workers_ms:
            self._governed()
        args = asdict(policy)
        if guard is not None:
            require(self._matches(guard), "fencing_mismatch")
            args.update(
                lock_name=guard.lock_name,
                holder_id=guard.holder_id,
                generation=str(guard.generation),
            )
        return await self._link.call("cleanup", args, wire.cleanup)

    @property
    def read_only(self) -> bool:
        """Expose whether this handle can start a writable runtime."""
        return self._link.read_only

    @property
    def governance_enabled(self) -> bool:
        """A disposable fallback authority cannot participate in shared governance."""
        return self._local is None

    def _governed(self) -> None:
        # A disconnected fallback authority cannot know a remote pause or
        # cooldown. Disposable traffic belongs to a different namespace.
        require(self.governance_enabled, "invalid_state_transition")

    async def _set_pause(self, state: QueuePauseState) -> QueuePauseState:
        self._governed()
        op = ("pause_" if state.paused else "resume_") + (
            "job_type" if state.job_type else "queue"
        )
        args = {"queue": state.queue, "job_type": state.job_type}
        if state.paused:
            args["id"] = new_id("pause")
        return await self._link.call(
            op, args, lambda raw: wire.row(QueuePauseState, raw)
        )

    async def list_queue_pauses(
        self, *, queue: str | None = None, limit: int = 50, before: Cursor | None = None
    ) -> list[QueuePause]:
        """Read the remote active scopes. Never merge a local view."""
        return await self._link.call(
            "list_queue_pauses",
            wire.page(limit, before, queue=queue),
            wire.many(lambda raw: wire.row(QueuePause, raw)),
        )

    async def cooldown_resource(self, resource_key: str, delay_ms: int) -> int:
        """Extend a shared cooldown once; a lost response is outcome_unknown."""
        self._governed()
        require(valid_text(resource_key))
        check_int(delay_ms, maximum=MAX_DURATION_MS)
        return await self._link.call(
            "cooldown_resource",
            {"resource_key": resource_key, "delay_ms": delay_ms},
            instant,
        )

    async def expire_jobs(self, limit: int = 16) -> int:
        """Settle waiting Jobs in one bounded pass on a fail-closed authority."""
        self._governed()
        check_int(limit, maximum=64)
        return await self._link.call(
            "expire_jobs", {"limit": limit}, lambda n: check_int(n, 0, limit)
        )

    async def get_job_by_dedup_key(self, queue: str, dedup_key: str) -> Job | None:
        """Resolve the active remote binding, not a historical receipt."""
        self._governed()
        require(valid_text(queue) and valid_text(dedup_key))
        return await self._link.call(
            "get_job_by_dedup_key",
            {"queue": queue, "dedup_key": dedup_key},
            lambda raw: wire.job(raw) if raw is not None else None,
        )

    async def cancel_by_dedup_key(
        self,
        queue: str,
        dedup_key: str,
        expected_job_id: str,
        expected_fencing_token: int,
    ) -> Job:
        """Cancel the observed binding atomically; never cancel a new occupant."""
        self._governed()
        check_binding(queue, dedup_key, expected_job_id, expected_fencing_token)
        return await self._link.call(
            "cancel_by_dedup_key",
            {
                "queue": queue,
                "dedup_key": dedup_key,
                "expected_job_id": expected_job_id,
                "expected_fencing_token": str(expected_fencing_token),
            },
            wire.job,
        )

    async def _dead_page(self, query: DeadPage) -> list[Job]:
        args = wire.page(
            query.limit,
            query.before,
            queue=query.queue,
            job_type=query.job_type,
            error_code=query.error_code,
        )
        args.update(
            finished_from=query.finished_from, finished_before=query.finished_before
        )
        return await self._link.call("preview_dead_jobs", args, wire.many(wire.job))

    @property
    def local_backlog(self) -> int:
        """Number of pending, delayed, retrying and running disposable jobs."""
        return self._local.backlog if self._local else 0

    @property
    def mode(self) -> BackendMode:
        """Stay visibly degraded through the full local drain."""
        if self._local and (self._link.offline or self.local_backlog):
            return BackendMode.REDIS_MEMORY_FALLBACK
        return BackendMode.REDIS

    @property
    def degraded(self) -> bool:
        """Connectivity and pending local work are separate health signals."""
        return not self._link.online or self.local_backlog > 0

    def _owner(self, job_id: str) -> _Local | None:
        require(not self._link.closed, "backend_unavailable")
        return self._local if self._local and self._local.owns(job_id) else None

    async def job_now(self, job_id: str) -> int:
        """Keep retry timing on the same authority as the lease."""
        return await (self._owner(job_id) or self).now()

    def job_cache(self, job_id: str) -> CacheStore | None:
        """Disposable local work can neither read nor populate the shared cache."""
        return None if self._owner(job_id) else self

    async def enqueue(self, request: EnqueueRequest) -> EnqueueOutcome:
        """Choose Memory only *before* a send, never for a shared receipt."""
        r = request.normalized()
        if r.execution_timeout_ms is not None or r.expires_at is not None:
            self._governed()
        if self._local and self._link.offline and r.disposable and not r.submission_id:
            return await self._local.enqueue(r)
        return await self._link.call("enqueue", wire.job_input(r), wire.outcome)

    async def enqueue_batch(self, items: list[EnqueueRequest]) -> list[Job]:
        """Admit exactly one bounded, strict batch on Redis."""
        require(isinstance(items, (tuple, list)) and len(items) <= 1024)
        rows = [wire.job_input(r) for r in prepare_batch(items)]
        if any(
            r.execution_timeout_ms is not None or r.expires_at is not None
            for r in items
        ):
            self._governed()
        return await self._link.call(
            "enqueue_batch", {"items": rows}, wire.many(wire.job)
        )

    async def claim(
        self,
        worker_id: str,
        *,
        queue: str = "default",
        limit: int = 1,
        lease_ms: int = 30000,
        accepted_job_types: list[str] | None = None,
    ) -> list[ClaimedJob]:
        """Drain eligible local jobs first. Never mix authorities in a claim."""
        check_claim(worker_id, queue, limit, lease_ms, accepted_job_types)
        require(limit <= 256 and len(accepted_job_types or ()) <= 1024)
        require(not self._link.closed, "backend_unavailable")
        if self._local and self.mode == BackendMode.REDIS_MEMORY_FALLBACK:
            local = await self._local.claim(
                worker_id,
                queue=queue,
                limit=limit,
                lease_ms=lease_ms,
                accepted_job_types=accepted_job_types,
            )
            if local or self._link.offline:
                return local
        return await self._link.call(
            "claim",
            {
                "worker_id": worker_id,
                "queue": queue,
                "limit": limit,
                "lease_duration_ms": lease_ms,
                "accepted_job_types": list(accepted_job_types)
                if accepted_job_types is not None
                else None,
            },
            wire.many(wire.claim),
        )

    async def load_step(
        self, job_id: str, attempt_id: str, fencing_token: int, step_key: str
    ) -> str | None:
        """Read on Redis only. Reuse evidence makes this a fenced mutation."""
        require(self._local is None, "backend_unavailable")
        check_key(step_key)
        text = await self._link.call(
            "load_step",
            {**wire.owner(job_id, attempt_id, fencing_token), "step_key": step_key},
            wire.step_result,
        )
        if text is not None:
            decode_step(text)
        return text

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
        """Store the exact portable JSON text once; never switch to local fallback."""
        require(self._local is None, "backend_unavailable")
        check_write(step_key, result_json, label)
        await self._link.call(
            "commit_step",
            {
                **wire.owner(job_id, attempt_id, fencing_token),
                "step_key": step_key,
                "result_json": result_json,
                "label": label,
            },
            wire.ack,
        )

    async def list_job_steps(self, job_id: str) -> JobSteps:
        """Read one remote timeline without consulting disposable work."""
        require(self._local is None, "backend_unavailable")
        require(valid_id(job_id))
        return await self._link.call(
            "list_job_steps",
            {"job_id": job_id},
            lambda raw: wire.timeline(job_id, raw),
        )

    async def heartbeat(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        *,
        lease_ms: int = 30000,
        phase: str | None = None,
    ) -> None:
        """Extend only this lease and persist any phase with its Attempt."""
        if local := self._owner(job_id):
            return await local.heartbeat(
                job_id, attempt_id, fencing_token, lease_ms=lease_ms, phase=phase
            )
        await self._link.call(
            "heartbeat",
            {
                **wire.owner(job_id, attempt_id, fencing_token),
                "lease_duration_ms": check_int(lease_ms, maximum=MAX_MS),
                "phase": phase,
            },
            wire.ack,
        )

    async def complete(
        self, job_id: str, attempt_id: str, fencing_token: int, result_json: Any = None
    ) -> Job:
        """Commit success with the exact Attempt and lifetime fencing token."""
        if local := self._owner(job_id):
            return await local.complete(job_id, attempt_id, fencing_token, result_json)
        return await self._link.call(
            "complete",
            {
                **wire.owner(job_id, attempt_id, fencing_token),
                "result_json": encode_json(result_json),
            },
            wire.job,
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
        """Record the failed attempt. Omit retry_at for a permanent failure."""
        if local := self._owner(job_id):
            return await local.fail_or_retry(
                job_id,
                attempt_id,
                fencing_token,
                error_code=error_code,
                error_message=error_message,
                retry_at=retry_at,
            )
        require(error_message is None or isinstance(error_message, str))
        return await self._link.call(
            "fail_or_retry",
            {
                **wire.owner(job_id, attempt_id, fencing_token),
                "error_code": error_code,
                "error_message": error_message or "handler failed",
                "retry_at": instant(retry_at) if retry_at is not None else None,
            },
            wire.job,
        )

    async def retry_dead_job(
        self, job_id: str, *, expected_fencing_token: int | None = None
    ) -> Job:
        """Reset the budget without switching authority or resetting fencing."""
        if expected_fencing_token is not None:
            self._governed()
            check_int(expected_fencing_token, 0, MAX_TOKEN)
            return await self._link.call(
                "retry_dead_job",
                {
                    "job_id": job_id,
                    "expected_fencing_token": str(expected_fencing_token),
                },
                wire.job,
            )
        if local := self._owner(job_id):
            return await local.retry_dead_job(job_id)
        return await self._link.call("retry_dead_job", {"job_id": job_id}, wire.job)

    async def cancel_job(self, job_id: str) -> Job:
        """Revoke active ownership on the original authority."""
        if local := self._owner(job_id):
            return await local.cancel_job(job_id)
        return await self._link.call("cancel_job", {"job_id": job_id}, wire.job)

    async def rescue_expired_leases(self) -> list[str]:
        """Reconcile local expirations independently of remote availability."""
        require(not self._link.closed, "backend_unavailable")
        local = []
        if self._local and self.mode == BackendMode.REDIS_MEMORY_FALLBACK:
            local = await self._local.rescue_expired_leases()
            if self._link.offline:
                return local
        return local + await self._rescue("rescue_expired_leases")

    async def get_job(self, job_id: str) -> Job:
        """Resolve an exact ID. An unavailable remote job is not a local miss."""
        if local := self._owner(job_id):
            return await local.get_job(job_id)
        return await self._link.call("get_job", {"job_id": job_id}, wire.job)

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
        """Merge retained local history after applying the same exclusive cursor."""
        require(status is None or status in JOB_STATES)
        filters = dict(queue=queue, job_type=job_type, status=status, run_id=run_id)
        args = wire.page(limit, before, **filters)
        local = []
        if self._local and run_id is None:
            local = await self._local.list_jobs(limit=limit, before=before, **filters)
            if self._link.offline:
                return local
        rows = await self._link.call("list_jobs", args, wire.many(wire.job))
        if not local:
            return rows
        return sorted(rows + local, key=lambda j: (j.created_at, j.id), reverse=True)[
            :limit
        ]

    async def list_attempts(
        self, job_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[Attempt]:
        """Return the original authority's newest retained Attempts first."""
        if local := self._owner(job_id):
            return await local.list_attempts(job_id, limit=limit, before=before)
        return await self._link.call(
            "list_attempts",
            wire.page(limit, before, job_id=job_id),
            wire.many(wire.attempt),
        )

    async def queue_stats(self) -> list[QueueStats]:
        """Include retained local history; offline counts cover only local work."""
        rows = []
        if not (self._local and self._link.offline):
            rows = await self._link.call("queue_stats", {}, wire.many(wire.stats))
        if not self._local:
            return rows
        totals = {s.queue: s for s in rows}
        for row in await self._local.queue_stats():
            target = totals.setdefault(row.queue, QueueStats(row.queue))
            for key in JOB_STATES:
                setattr(target, key, getattr(target, key) + getattr(row, key))
        return [totals[q] for q in sorted(totals)]
