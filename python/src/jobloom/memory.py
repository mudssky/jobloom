"""Single-event-loop, in-process backend. A lock protects each whole transition."""

from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from collections.abc import Callable, Iterable
from copy import deepcopy
from dataclasses import replace
from heapq import nlargest
from typing import Any, TypeVar

from . import transitions as tx
from .calendar import instant, wall_ms
from .contracts import BackendMode, ScheduleDef
from .errors import require
from .models import (
    ACTIVE,
    JOB_STATES,
    MAX_TOKEN,
    RUN_STATES,
    Attempt,
    CacheEntry,
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    LeaderGuard,
    QueueStats,
    Run,
    RunItem,
    ScheduleOwner,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    check_claim,
    check_int,
    check_page,
    prepare_batch,
    snapshot_json,
    valid_text,
)
from .ready import ReadyIndex
from .retention import _DISABLED, CleanupResult, RetentionPolicy, _TerminalIndex

T = TypeVar("T")


def _page(rows: Iterable[T], limit: int, before: Cursor | None, attr: str) -> list[T]:
    check_page(limit, before)

    def key(row: T) -> Cursor:
        return getattr(row, attr), row.id

    eligible = (r for r in rows if before is None or key(r) < before)
    return deepcopy(nlargest(limit, eligible, key=key))


class MemoryBackend:
    """A volatile authority. Pass a controllable millisecond clock only in tests."""

    mode = BackendMode.MEMORY
    degraded = False

    def __init__(self, *, clock: Callable[[], int] = wall_ms, history_limit: int = 100):
        self._clock = clock
        self._lock = asyncio.Lock()
        self._jobs: dict[str, Job] = {}
        self._attempts: dict[str, list[Attempt]] = defaultdict(list)
        self._runs: dict[str, Run] = {}
        self._members: dict[str, list[Job]] = defaultdict(list)
        self._active: dict[tuple[str, str], Job] = {}
        self._receipts: dict[tuple[str, str], Job] = {}
        self._running: set[str] = set()
        self._waiting = ReadyIndex()
        self._stats: dict[str, QueueStats] = {}
        self._schedules: dict[str, ScheduleState] = {}
        self._executions: dict[str, ScheduleRun] = {}
        self._finished: dict[str, deque[ScheduleRun]] = defaultdict(deque)
        self._ticks: set[tuple[str, int]] = set()
        self._history_limit = check_int(history_limit, maximum=1000)
        self._terminal = _TerminalIndex()
        self._leaders: dict[str, LeaderGuard] = {}
        self._cache: dict[str, tuple[CacheEntry, int | None]] = {}

    async def now(self) -> int:
        """Return the authoritative millisecond timestamp."""
        return instant(self._clock())

    async def cleanup(self, policy: RetentionPolicy = _DISABLED) -> CleanupResult:
        """Remove eligible units under the same lock as retry, cancel and clone."""
        require(isinstance(policy, RetentionPolicy))
        async with self._lock:
            return self._terminal.clean(self, policy, self._clock())

    def _job(self, job_id: str) -> Job:
        require(job_id in self._jobs, "not_found")
        return self._jobs[job_id]

    def _run(self, run_id: str) -> Run:
        require(run_id in self._runs, "not_found")
        return self._runs[run_id]

    def _index(self, job: Job, before: str | None) -> None:
        """Update the active key, queue and parent counters exactly once."""
        stats = self._stats.setdefault(job.queue, QueueStats(job.queue))
        if before is not None:
            setattr(stats, before, getattr(stats, before) - 1)
            if before == "running":
                self._running.remove(job.id)
            if job.run_id:
                tx.update_run(
                    self._runs[job.run_id], before, job.status, job.updated_at
                )
        setattr(stats, job.status, getattr(stats, job.status) + 1)
        if job.status == "running":
            self._running.add(job.id)
        elif job.status in ("pending", "retry_wait"):
            self._waiting.push(job)
        self._terminal.record(job, self._runs.get(job.run_id))
        if job.dedup_key:
            key = (job.queue, job.dedup_key)
            if job.status in ACTIVE:
                self._active[key] = job
            else:
                self._active.pop(key, None)

    def _insert(
        self, request: EnqueueRequest, now: int, parent: str | None = None
    ) -> Job:
        job = tx.pending(request, now, parent)
        self._jobs[job.id] = job
        if job.submission_id:
            self._receipts[job.queue, job.submission_id] = job
        if parent:
            self._members[parent].append(job)
        self._index(job, None)
        return job

    async def enqueue(self, request: EnqueueRequest) -> EnqueueOutcome:
        """Check the lifetime receipt before any active-key promotion."""
        r = request.normalized()
        async with self._lock:
            now = self._clock()
            if r.submission_id and (
                seen := self._receipts.get((r.queue, r.submission_id))
            ):
                return EnqueueOutcome(deepcopy(seen), True)
            if r.dedup_key and (job := self._active.get((r.queue, r.dedup_key))):
                require(not r.submission_id, "already_exists")
                promoted = tx.bump(job, r, now)
                if promoted:
                    self._waiting.push(job)
                return EnqueueOutcome(deepcopy(job), True, promoted)
            return EnqueueOutcome(deepcopy(self._insert(r, now)))

    def _preflight(self, requests: list[EnqueueRequest]) -> None:
        for r in requests:
            require(
                (r.queue, r.dedup_key) not in self._active
                and (r.queue, r.submission_id) not in self._receipts,
                "already_exists",
            )

    async def enqueue_batch(self, items: list[EnqueueRequest]) -> list[Job]:
        """Admit all independent jobs in input order, or change nothing."""
        requests = prepare_batch(items)
        async with self._lock:
            self._preflight(requests)
            now = self._clock()
            return deepcopy([self._insert(r, now) for r in requests])

    async def claim(
        self,
        worker_id: str,
        *,
        queue: str = "default",
        limit: int = 1,
        lease_ms: int = 30000,
        accepted_job_types: list[str] | None = None,
    ) -> list[ClaimedJob]:
        """A None filter is an explicit wildcard. An empty list accepts nothing."""
        check_claim(worker_id, queue, limit, lease_ms, accepted_job_types)
        async with self._lock:
            now = self._clock()
            until = tx.deadline(now, lease_ms)
            out = []
            for job in self._waiting.take(
                self._jobs, self._runs, queue, accepted_job_types, now, limit
            ):
                before = job.status
                attempt = tx.assign(job, worker_id, until, now)
                self._attempts[job.id].append(attempt)
                self._index(job, before)
                out.append(ClaimedJob(job, attempt))
            return deepcopy(out)

    def _owned(
        self, job_id: str, attempt_id: str, token: int, now: int
    ) -> tuple[Job, Attempt]:
        job = self._job(job_id)
        tx.check_owner(job, attempt_id, token, now)
        return job, self._attempts[job_id][-1]

    async def heartbeat(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        *,
        lease_ms: int = 30000,
        phase: str | None = None,
    ) -> None:
        """Extend the live lease without shortening or reviving it."""
        require(phase is None or isinstance(phase, str))
        async with self._lock:
            now = self._clock()
            job, attempt = self._owned(job_id, attempt_id, fencing_token, now)
            job.locked_until = max(job.locked_until, tx.deadline(now, lease_ms))
            if phase:
                job.phase = attempt.phase = phase
            job.updated_at = now

    async def complete(
        self, job_id: str, attempt_id: str, fencing_token: int, result_json: Any = None
    ) -> Job:
        """Confirm the original Attempt and release its capacity slot."""
        result = snapshot_json(result_json)
        async with self._lock:
            now = self._clock()
            job, attempt = self._owned(job_id, attempt_id, fencing_token, now)
            tx.finish(job, attempt, now, "completed", result_json=result)
            self._index(job, "running")
            return deepcopy(job)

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
        """A missing retry deadline is a permanent failure."""
        require(
            all(v is None or isinstance(v, str) for v in (error_code, error_message))
        )
        async with self._lock:
            now = self._clock()
            job, attempt = self._owned(job_id, attempt_id, fencing_token, now)
            tx.finish(
                job,
                attempt,
                now,
                "failed",
                error_code=error_code,
                error_message=error_message,
                retry_at=retry_at,
            )
            self._index(job, "running")
            return deepcopy(job)

    async def rescue_expired_leases(self) -> list[str]:
        """Recover expired attempts without consuming another attempt."""
        async with self._lock:
            now = self._clock()
            expired = sorted(
                k for k in self._running if self._jobs[k].locked_until <= now
            )
            for key in expired:
                job = self._jobs[key]
                tx.finish(
                    job,
                    self._attempts[key][-1],
                    now,
                    "lost",
                    error_code="lease_expired",
                    error_message="worker lease expired",
                    retry_at=now,
                )
                self._index(job, "running")
            return expired

    async def retry_dead_job(self, job_id: str) -> Job:
        """Reset the budget, never the lifetime fencing identity."""
        async with self._lock:
            job = self._job(job_id)
            require(
                job.status == "dead"
                and (
                    not job.run_id
                    or self._runs[job.run_id].control_status != "cancelled"
                ),
                tx.INVALID,
            )
            require((job.queue, job.dedup_key) not in self._active, "already_exists")
            tx.retry_dead(job, self._clock())
            self._index(job, "dead")
            return deepcopy(job)

    def _cancel(self, job: Job, now: int) -> None:
        before = job.status
        require(before in ACTIVE, tx.INVALID)
        if before != "running":
            self._waiting.remove(job)
        attempt = self._attempts[job.id][-1] if before == "running" else None
        tx.cancel(job, attempt, now)
        self._index(job, before)

    async def cancel_job(self, job_id: str) -> Job:
        """Revoke ownership and close the live Attempt, if any."""
        async with self._lock:
            job = self._job(job_id)
            self._cancel(job, self._clock())
            return deepcopy(job)

    async def get_job(self, job_id: str) -> Job:
        """Return a detached snapshot, not a mutable storage reference."""
        async with self._lock:
            return deepcopy(self._job(job_id))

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
        """Apply all exact filters before the cursor and limit."""
        require(status is None or status in JOB_STATES)
        async with self._lock:
            source = (
                self._jobs.values() if run_id is None else self._members.get(run_id, ())
            )
            rows = (
                j
                for j in source
                if (queue is None or j.queue == queue)
                and (job_type is None or j.job_type == job_type)
                and (status is None or j.status == status)
            )
            return _page(rows, limit, before, "created_at")

    async def list_attempts(
        self, job_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[Attempt]:
        """List all retained Attempts for an existing job, newest first."""
        async with self._lock:
            self._job(job_id)
            return _page(self._attempts.get(job_id, ()), limit, before, "started_at")

    async def queue_stats(self) -> list[QueueStats]:
        """Include delayed jobs in their pending or retry state."""
        async with self._lock:
            return [replace(self._stats[k]) for k in sorted(self._stats)]

    def _batch(
        self,
        req: SubmitRunRequest,
        parent: str | None = None,
        kind: str | None = None,
        reason: str | None = None,
    ) -> Run:
        requests = req.prepare()
        self._preflight(requests)
        now = self._clock()
        run = tx.new_run(req, now, parent, kind, reason)
        self._runs[run.id] = run
        for r in requests:
            self._insert(r, now, run.id)
        return deepcopy(run)

    async def submit_run(self, request: SubmitRunRequest) -> Run:
        """Validate and admit the entire Run together."""
        async with self._lock:
            return self._batch(request)

    async def get_run(self, run_id: str) -> Run:
        """Inspect one Run and its materialized counters."""
        async with self._lock:
            return deepcopy(self._run(run_id))

    async def list_runs(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Run]:
        """List batches by lifecycle, independent of control status."""
        require(status is None or status in RUN_STATES)
        async with self._lock:
            return _page(
                (
                    r
                    for r in self._runs.values()
                    if status is None or status == r.status
                ),
                limit,
                before,
                "created_at",
            )

    async def _control(self, run_id: str, target: str) -> Run:
        async with self._lock:
            run = self._run(run_id)
            require(
                run.finished_at is None and run.control_status != target, tx.INVALID
            )
            now = self._clock()
            run.control_status, run.updated_at = target, now
            if target == "cancelled":
                for job in self._members[run_id]:
                    if job.status in ACTIVE:
                        self._cancel(job, now)
            return deepcopy(run)

    async def pause_run(self, run_id: str) -> Run:
        """Stop new admissions without interrupting work in flight."""
        return await self._control(run_id, "paused")

    async def resume_run(self, run_id: str) -> Run:
        """Resume a paused, nonterminal Run."""
        return await self._control(run_id, "active")

    async def cancel_run(self, run_id: str) -> Run:
        """Cancel only unfinished members and preserve prior outcomes."""
        return await self._control(run_id, "cancelled")

    async def _copy_run(self, run_id: str, kind: str, reason: str | None) -> Run:
        require(reason is None or isinstance(reason, str))
        async with self._lock:
            parent = self._run(run_id)
            members = self._members[run_id]
            items = [
                RunItem.from_job(j)
                for j in members
                if kind == "clone" or j.status == "dead"
            ]
            return self._batch(
                SubmitRunRequest(
                    parent.task_type,
                    items,
                    parent.queue,
                    parent.run_concurrency,
                    members[0].max_attempts,
                    parent.metadata_json,
                ),
                run_id,
                kind,
                reason,
            )

    async def clone_run(self, run_id: str, reason: str | None = None) -> Run:
        """Create a child containing all inputs."""
        return await self._copy_run(run_id, "clone", reason)

    async def rerun_failed(self, run_id: str, reason: str | None = None) -> Run:
        """Create a child containing only dead inputs."""
        return await self._copy_run(run_id, "failed", reason)

    def _schedule(self, schedule_id: str) -> ScheduleState:
        require(schedule_id in self._schedules, "not_found")
        return self._schedules[schedule_id]

    async def upsert_schedule(
        self, definition: ScheduleDef, initial_next_run_at: int | None
    ) -> ScheduleState:
        """Only definition changes advance the revision and replace the cursor."""
        values = tx.definition_values(definition)
        async with self._lock:
            current = self._schedules.get(definition.id)
            state = tx.upsert(current, values, initial_next_run_at, self._clock())
            self._schedules[state.id] = state
            return deepcopy(state)

    async def get_schedule(self, schedule_id: str) -> ScheduleState:
        """Read the latest definition and cursor."""
        async with self._lock:
            return deepcopy(self._schedule(schedule_id))

    async def list_schedules(self) -> list[ScheduleState]:
        """List registered definitions in identifier order."""
        async with self._lock:
            return [deepcopy(self._schedules[k]) for k in sorted(self._schedules)]

    async def _pause(self, schedule_id: str, pause: bool) -> ScheduleState:
        async with self._lock:
            state = self._schedule(schedule_id)
            state.paused, state.updated_at = pause, self._clock()
            return deepcopy(state)

    async def pause_schedule(self, schedule_id: str) -> ScheduleState:
        """Pause automatic dispatch only."""
        return await self._pause(schedule_id, True)

    async def resume_schedule(self, schedule_id: str) -> ScheduleState:
        """Resume automatic dispatch without shifting the anchor."""
        return await self._pause(schedule_id, False)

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
        """Atomically consume one observed automatic tick, or reserve a manual execution."""
        async with self._lock:
            state = self._schedule(schedule_id)
            now = self._clock()
            tx.validate_tick(
                state,
                trigger_source,
                expected_revision,
                scheduled_for,
                next_run_at,
                now,
            )
            if trigger_source == "schedule":
                require((state.id, scheduled_for) not in self._ticks, tx.INVALID)
                if state.mode == "leader":
                    require(
                        leader is not None
                        and leader.lock_name == "scheduler"
                        and leader.holder_id == instance_id
                        and self._owns(leader, now),
                        tx.STALE,
                    )
            # A concurrent definition can become exclusive before earlier runs finish.
            if not state.allow_concurrent:
                require(
                    not any(
                        r.schedule_id == state.id for r in self._executions.values()
                    ),
                    "schedule_already_running",
                )
            row = tx.start_execution(
                state,
                instance_id,
                trigger_source,
                scheduled_for,
                next_run_at,
                now,
                lease_ms,
            )
            if scheduled_for is not None:
                self._ticks.add((state.id, scheduled_for))
            self._executions[row.id] = row
            return replace(row)

    def _live_execution(self, owner: ScheduleOwner, now: int) -> ScheduleRun:
        self._schedule(owner.schedule_id)
        row = self._executions.get(owner.run_id)
        require(
            row is not None and row.owner == owner and row.locked_until > now, tx.STALE
        )
        return row

    async def heartbeat_schedule_run(
        self, owner: ScheduleOwner, *, lease_ms: int = 30000
    ) -> None:
        """Renew the named live execution, not the schedule definition."""
        async with self._lock:
            now = self._clock()
            row = self._live_execution(owner, now)
            row.locked_until = max(row.locked_until, tx.deadline(now, lease_ms))

    def _finish_execution(
        self,
        row: ScheduleRun,
        status: str,
        now: int,
        summary: str | None = None,
        error_message: str | None = None,
    ) -> None:
        tx.finish_execution(
            self._schedule(row.schedule_id), row, status, now, summary, error_message
        )
        del self._executions[row.id]
        history = self._finished[row.schedule_id]
        history.append(row)
        self._terminal.history[row.id] = row
        if len(history) > self._history_limit:
            del self._terminal.history[history.popleft().id]

    async def finish_schedule_run(
        self,
        owner: ScheduleOwner,
        status: str,
        *,
        summary: str | None = None,
        error_message: str | None = None,
    ) -> ScheduleRun:
        """Only the matching live execution can change its summary and guard."""
        async with self._lock:
            now = self._clock()
            row = self._live_execution(owner, now)
            self._finish_execution(row, status, now, summary, error_message)
            return replace(row)

    async def rescue_schedule_leases(self) -> list[str]:
        """Fail abandoned executions without replaying their occurrences."""
        async with self._lock:
            now = self._clock()
            expired = sorted(
                k for k, v in self._executions.items() if v.locked_until <= now
            )
            for k in expired:
                self._finish_execution(
                    self._executions[k], "failed", now, error_message="lease_expired"
                )
            return expired

    async def list_schedule_runs(
        self, schedule_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[ScheduleRun]:
        """Combine live executions with a bounded history of finished rows."""
        async with self._lock:
            self._schedule(schedule_id)
            rows = [
                v for v in self._executions.values() if v.schedule_id == schedule_id
            ]
            rows.extend(self._finished.get(schedule_id, ()))
            return _page(rows, limit, before, "started_at")

    def _owns(self, guard: LeaderGuard, now: int) -> bool:
        current = self._leaders.get(guard.lock_name)
        if current is None:
            return False
        if current.expires_at <= now:
            current.lost.set()
        return (
            not current.lost.is_set()
            and not guard.lost.is_set()
            and current.holder_id == guard.holder_id
            and current.generation == guard.generation
        )

    async def try_acquire(
        self, lock_name: str, holder_id: str, ttl_ms: int
    ) -> LeaderGuard | None:
        """Acquire an unowned term; the generation survives expiry and release."""
        require(valid_text(lock_name) and valid_text(holder_id))
        async with self._lock:
            now = self._clock()
            until = tx.deadline(now, ttl_ms)
            previous = self._leaders.get(lock_name)
            if previous and self._owns(previous, now):
                return None
            generation = previous.generation + 1 if previous else 1
            require(generation <= MAX_TOKEN, tx.INVALID)
            guard = LeaderGuard(lock_name, holder_id, generation, until)
            self._leaders[lock_name] = guard
            return guard

    async def renew(self, guard: LeaderGuard, ttl_ms: int) -> LeaderGuard | None:
        """Renew a live term, returning None on loss."""
        async with self._lock:
            now = self._clock()
            until = tx.deadline(now, ttl_ms)
            if not self._owns(guard, now):
                return None
            current = self._leaders[guard.lock_name]
            current = replace(current, expires_at=max(until, current.expires_at))
            self._leaders[guard.lock_name] = current
            return current

    async def release(self, guard: LeaderGuard) -> bool:
        """Invalidate exactly the supplied term."""
        async with self._lock:
            now = self._clock()
            if not self._owns(guard, now):
                return False
            current = self._leaders[guard.lock_name]
            current.lost.set()
            self._leaders[guard.lock_name] = replace(current, expires_at=now)
            return True

    async def cache_get(self, key: str) -> CacheEntry | None:
        """Return a detached hit, including a cached JSON null."""
        require(valid_text(key))
        async with self._lock:
            found = self._cache.get(key)
            if found and (found[1] is None or found[1] > self._clock()):
                return deepcopy(found[0])
            self._cache.pop(key, None)
            return None

    async def cache_set(
        self, key: str, value_json: Any, expires_at: int | None
    ) -> None:
        """Replace one explicit cache entry."""
        require(valid_text(key))
        entry = CacheEntry(snapshot_json(value_json))
        if expires_at is not None:
            expires_at = instant(expires_at)
        async with self._lock:
            if expires_at is not None and expires_at <= self._clock():
                self._cache.pop(key, None)
            else:
                self._cache[key] = (entry, expires_at)
