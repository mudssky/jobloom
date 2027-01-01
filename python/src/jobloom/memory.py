"""Single-event-loop, in-process backend. A lock protects each whole transition."""

from __future__ import annotations

import asyncio
import json
from bisect import insort
from collections import Counter, defaultdict, deque
from collections.abc import Callable, Iterable
from copy import deepcopy
from dataclasses import replace
from heapq import nlargest
from typing import Any, TypeVar

from . import transitions as tx
from .calendar import instant, wall_ms
from .config import (
    GLOBAL_SCOPE_ID,
    RUNTIME_NAMESPACE,
    ConfigEntry,
    ConfigSchema,
    extract_runtime_global_limit,
    normalize_config_object,
    normalize_scope,
    reject_sensitive_config,
    valid_config_namespace,
    valid_scope_type,
    validate_config_schema,
    validate_config_write,
)
from .contracts import BackendMode, ScheduleDef
from .dispatch import (
    FINISH_LIMIT,
    RunFinish,
    RunFinishHistory,
    ScheduleDefinition,
    ScheduleDelivery,
    admission,
    check_receipt,
    compatible,
    due_bounds,
    intent,
    validate_history,
)
from .errors import require
from .governance import (
    DeadPage,
    Governance,
    QueuePause,
    QueuePauseState,
    check_binding,
    check_maintenance,
)
from .models import (
    ACTIVE,
    JOB_STATES,
    MAX_DURATION_MS,
    MAX_TOKEN,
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
    RunItem,
    ScheduleOwner,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    Worker,
    WorkerFilter,
    WorkerStatus,
    check_claim,
    check_int,
    check_page,
    check_resource_limit,
    new_id,
    normalize_worker_filter,
    prepare_batch,
    snapshot_json,
    valid_id,
    valid_text,
)
from .presence import WorkerPresence, worker_snapshot
from .ready import ReadyIndex
from .retention import (
    _DISABLED,
    CleanupResult,
    ExpiryIndex,
    RetentionPolicy,
    _TerminalIndex,
)
from .steps import (
    MAX_STEPS,
    MAX_TOTAL,
    JobStep,
    JobSteps,
    check_key,
    check_write,
    decode_step,
    validate_timeline,
)

T = TypeVar("T")


def _page(rows: Iterable[T], limit: int, before: Cursor | None, attr: str) -> list[T]:
    check_page(limit, before)

    def key(row: T) -> Cursor:
        return getattr(row, attr), row.id

    eligible = (r for r in rows if before is None or key(r) < before)
    return deepcopy(nlargest(limit, eligible, key=key))


class MemoryBackend(Governance, WorkerPresence):
    """A volatile authority. Pass a controllable millisecond clock only in tests."""

    mode = BackendMode.MEMORY
    supports_run_finish = True
    degraded = False

    def __init__(self, *, clock: Callable[[], int] = wall_ms, history_limit: int = 100):
        self._clock = clock
        self._lock = asyncio.Lock()
        self._jobs: dict[str, Job] = {}
        self._attempts: dict[str, list[Attempt]] = defaultdict(list)
        self._steps: dict[str, dict[str, tuple[str, JobStep]]] = {}
        self._runs: dict[str, Run] = {}
        self._finishes: dict[str, deque[RunFinish]] = defaultdict(
            lambda: deque(maxlen=FINISH_LIMIT)
        )
        self._members: dict[str, list[Job]] = defaultdict(list)
        self._active: dict[tuple[str, str], Job] = {}
        self._receipts: dict[tuple[str, str], Job] = {}
        self._leases = ExpiryIndex()
        self._running_by_key: Counter[str] = Counter()
        self._waiting = ReadyIndex()
        self._expiry = ExpiryIndex()
        self._pauses: dict[tuple[str, str | None], QueuePause] = {}
        self._stats: dict[str, QueueStats] = {}
        self._schedules: dict[str, ScheduleState] = {}
        self._due_schedules = ExpiryIndex()
        self._executions: dict[str, ScheduleRun] = {}
        self._finished: dict[str, deque[ScheduleRun]] = defaultdict(deque)
        self._ticks: set[tuple[str, int]] = set()
        self._history_limit = check_int(history_limit, maximum=1000)
        self._terminal = _TerminalIndex()
        self._leaders: dict[str, LeaderGuard] = {}
        self._cache: dict[str, tuple[CacheEntry, int | None]] = {}
        self._workers: dict[str, Worker] = {}
        self._worker_expiry = ExpiryIndex()
        self._resource_limits: dict[str, ResourceLimit] = {}
        self._configs: dict[tuple[str, str, str], ConfigEntry] = {}
        self._config_schemas: dict[str, ConfigSchema] = {}

    async def now(self) -> int:
        """Return the authoritative millisecond timestamp."""
        return instant(self._clock())

    async def cleanup(
        self, policy: RetentionPolicy = _DISABLED, *, guard: LeaderGuard | None = None
    ) -> CleanupResult:
        """Remove eligible units under the same lock as retry, cancel and clone."""
        require(isinstance(policy, RetentionPolicy))
        async with self._lock:
            now = self._clock()
            check_maintenance(guard)
            term = self._leaders.get("maintenance")
            live = term is not None and term.expires_at > now
            if guard is None:
                require(not live, tx.STALE)
            else:
                require(
                    live
                    and (guard.holder_id, guard.generation)
                    == (term.holder_id, term.generation),
                    tx.STALE,
                )
            result = self._terminal.clean(self, policy, now)
            if not policy.workers_ms:
                return result
            removed = 0
            for expiry, wid in self._worker_expiry.due(
                now - policy.workers_ms, policy.limit
            ):
                row = self._workers[wid]
                if (
                    row.worker_id == wid
                    and row.last_heartbeat_at <= row.expires_at == expiry
                ):
                    self._worker_expiry.set(wid, None)
                    del self._workers[wid]
                    removed += 1
            return replace(result, workers=removed)

    async def _set_pause(self, state: QueuePauseState) -> QueuePauseState:
        async with self._lock:
            key = state.queue, state.job_type
            if not state.paused:
                self._pauses.pop(key, None)
            elif key not in self._pauses:
                self._pauses[key] = QueuePause(
                    new_id("pause"), state.queue, self._clock(), state.job_type
                )
            return state

    async def list_queue_pauses(
        self, *, queue: str | None = None, limit: int = 50, before: Cursor | None = None
    ) -> list[QueuePause]:
        """List active scopes, including pauses on an empty queue."""
        require(queue is None or valid_text(queue))
        async with self._lock:
            rows = (
                p for p in self._pauses.values() if queue is None or p.queue == queue
            )
            return _page(rows, limit, before, "paused_at")

    async def _dead_page(self, query: DeadPage) -> list[Job]:
        async with self._lock:
            rows = (j for j in self._terminal.jobs.values() if query.matches(j))
            return _page(rows, query.limit, query.before, "finished_at")

    def _job(self, job_id: str) -> Job:
        require(job_id in self._jobs, "not_found")
        return self._jobs[job_id]

    def _run(self, run_id: str) -> Run:
        require(run_id in self._runs, "not_found")
        return self._runs[run_id]

    def _index(self, job: Job, before: str | None) -> None:
        """Update the active key, queue and parent counters exactly once."""
        stats = self._stats.setdefault(job.queue, QueueStats(job.queue))
        if job.expires_at is not None:
            self._expiry.set(
                job.id,
                job.expires_at if job.status in ("pending", "retry_wait") else None,
            )
        if before is not None:
            setattr(stats, before, getattr(stats, before) - 1)
            if before == "running":
                self._leases.set(job.id, None)
                if job.concurrency_key:
                    self._running_by_key[job.concurrency_key] -= 1
                    if self._running_by_key[job.concurrency_key] <= 0:
                        del self._running_by_key[job.concurrency_key]
            if job.run_id:
                finish = tx.update_run(
                    self._runs[job.run_id], before, job.status, job.updated_at
                )
                if finish:
                    receipt, target = finish
                    self._finishes[job.run_id].appendleft(receipt)
                    if target:
                        self._insert_target(target)
        setattr(stats, job.status, getattr(stats, job.status) + 1)
        if job.status == "running":
            self._leases.set(job.id, job.locked_until)
            if job.concurrency_key:
                self._running_by_key[job.concurrency_key] += 1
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

    def _insert_target(self, job: Job) -> None:
        # The target is validated at declaration. Unlike ordinary enqueue
        # it cannot depend on a caller's retry policy or bump a dedup hit.
        job.payload_json = json.loads(job.payload_json.text)
        self._jobs[job.id] = job
        self._index(job, None)

    def _status(self, job_id: str | None) -> str | None:
        return self._jobs[job_id].status if job_id in self._jobs else None

    async def list_run_finishes(self, run_id: str) -> RunFinishHistory:
        """Return the bounded snapshots with current, independently retained statuses."""
        async with self._lock:
            self._run(run_id)
            return validate_history(
                run_id,
                [
                    replace(row, job_status=self._status(row.job_id))
                    for row in self._finishes.get(run_id, ())
                ],
            )

    async def enqueue(self, request: EnqueueRequest) -> EnqueueOutcome:
        """Check the lifetime receipt before any active-key promotion."""
        r = request.normalized()
        async with self._lock:
            now = self._clock()
            if r.submission_id and (
                seen := self._receipts.get((r.queue, r.submission_id))
            ):
                return EnqueueOutcome(deepcopy(seen), True)
            tx.validate_start(r, now)
            if r.dedup_key and (job := self._active.get((r.queue, r.dedup_key))):
                require(not r.submission_id, "already_exists")
                promoted = tx.bump(job, r, now)
                if promoted:
                    self._waiting.push(job)
                return EnqueueOutcome(deepcopy(job), True, promoted)
            return EnqueueOutcome(deepcopy(self._insert(r, now)))

    def _preflight(
        self, requests: list[EnqueueRequest], now: int, *, clone: bool = False
    ) -> None:
        for r in requests:
            tx.validate_start(r, now, clone=clone)
            require(
                (r.queue, r.dedup_key) not in self._active
                and (r.queue, r.submission_id) not in self._receipts,
                "already_exists",
            )

    async def enqueue_batch(self, items: list[EnqueueRequest]) -> list[Job]:
        """Admit all independent jobs in input order, or change nothing."""
        requests = prepare_batch(items)
        async with self._lock:
            now = self._clock()
            self._preflight(requests, now)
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
            limit = self._clamp_global_limit(queue, limit)
            if limit <= 0 or (queue, None) in self._pauses:
                return []
            out = []
            selected, key_next = self._waiting.take(
                self._jobs,
                self._runs,
                queue,
                accepted_job_types,
                now,
                limit,
                limits=self._resource_limits,
                running_by_key=self._running_by_key,
                pauses=self._pauses,
            )
            for job in selected:
                before = job.status
                attempt = tx.assign(job, worker_id, until, now)
                self._attempts[job.id].append(attempt)
                self._index(job, before)
                out.append(ClaimedJob(job, attempt))
            for ck, next_at in key_next.items():
                if rl := self._resource_limits.get(ck):
                    rl.next_allowed_at = next_at
                    rl.updated_at = now
            return deepcopy(out)

    def _owned(
        self, job_id: str, attempt_id: str, token: int, now: int
    ) -> tuple[Job, Attempt]:
        job = self._job(job_id)
        tx.check_owner(job, attempt_id, token, now)
        return job, self._attempts[job_id][-1]

    def _step_attempt(self, job_id: str, attempt_id: str, token: int, now: int) -> int:
        tx.check_owner(self._job(job_id), attempt_id, token, now)
        history = self._attempts.get(job_id)
        require(bool(history), tx.STALE)
        attempt = history[-1]
        require(
            attempt.job_id == job_id
            and attempt.id == attempt_id
            and attempt.status == "running"
            and attempt.fencing_token == token
            and (
                attempt.execution_deadline is None or now < attempt.execution_deadline
            ),
            tx.STALE,
        )
        return attempt.attempt_no

    async def load_step(
        self, job_id: str, attempt_id: str, fencing_token: int, step_key: str
    ) -> str | None:
        """Read one committed value and remember the latest cross-attempt hit."""
        check_key(step_key)
        async with self._lock:
            now = self._clock()
            attempt = self._step_attempt(job_id, attempt_id, fencing_token, now)
            entry = self._steps.get(job_id, {}).get(step_key)
            if entry is None:
                return None
            text, row = entry
            decode_step(text)
            last = row.reused_attempt or row.committed_attempt
            require(attempt >= last, tx.INVALID)
            if attempt > last:
                self._steps[job_id][step_key] = (
                    text,
                    replace(row, reused_attempt=attempt, reused_at=now),
                )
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
        """Check ownership and both budgets under the Job mutation lock."""
        size = check_write(step_key, result_json, label)
        async with self._lock:
            now = self._clock()
            attempt = self._step_attempt(job_id, attempt_id, fencing_token, now)
            steps = self._steps.get(job_id, {})
            if step_key in steps:
                text, row = steps[step_key]
                require(text == result_json and row.label == label, tx.INVALID)
                return
            require(
                len(steps) < MAX_STEPS
                and size + sum(s.size_bytes for _, s in steps.values()) <= MAX_TOTAL,
                tx.INVALID,
            )
            steps[step_key] = (
                result_json,
                JobStep(len(steps) + 1, size, attempt, now, label),
            )
            self._steps[job_id] = steps

    async def list_job_steps(self, job_id: str) -> JobSteps:
        """Read a metadata snapshot in insertion order; the records are immutable."""
        require(valid_id(job_id))
        async with self._lock:
            rows = [s for _, s in self._steps.get(job_id, {}).values()]
            return validate_timeline(
                JobSteps(job_id, job_id in self._jobs, rows), job_id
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
        """Extend the live lease without shortening or reviving it."""
        require(phase is None or isinstance(phase, str))
        async with self._lock:
            now = self._clock()
            job, attempt = self._owned(job_id, attempt_id, fencing_token, now)
            tx.renew(job, attempt, now, lease_ms)
            self._leases.set(job.id, job.locked_until)
            if phase:
                job.phase = attempt.phase = phase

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
        """Recover up to 256 lost attempts without consuming another attempt."""
        async with self._lock:
            now = self._clock()
            expired = sorted(key for _, key in self._leases.due(now, 256))
            for key in expired:
                job = self._jobs[key]
                tx.finish(
                    job,
                    self._attempts[key][-1],
                    now,
                    "lost",
                    retry_at=now,
                )
                self._index(job, "running")
            return expired

    async def expire_jobs(self, limit: int = 16) -> int:
        """Cancel due waiting Jobs without spending an Attempt, across all queues."""
        check_int(limit, maximum=64)
        async with self._lock:
            now = self._clock()
            due = self._expiry.due(now, limit)
            for _, key in due:
                job = self._jobs[key]
                before = job.status
                self._waiting.remove(job)
                tx.expire(job, now)
                self._index(job, before)
            return len(due)

    async def retry_dead_job(
        self, job_id: str, *, expected_fencing_token: int | None = None
    ) -> Job:
        """Reset the budget, never the lifetime fencing identity."""
        async with self._lock:
            job = self._job(job_id)
            require(
                job.status == "dead"
                and (
                    not job.run_id
                    or (
                        self._runs[job.run_id].control_status != "cancelled"
                        and self._runs[job.run_id].terminal_generation < MAX_TOKEN
                    )
                ),
                tx.INVALID,
            )
            now = self._clock()
            tx.check_retry(job, now, expected_fencing_token)
            require((job.queue, job.dedup_key) not in self._active, "already_exists")
            tx.retry_dead(job, now)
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

    async def get_job_by_dedup_key(self, queue: str, dedup_key: str) -> Job | None:
        """Read just the current active owner, not a historical receipt."""
        require(valid_text(queue) and valid_text(dedup_key))
        async with self._lock:
            return deepcopy(self._active.get((queue, dedup_key)))

    async def cancel_by_dedup_key(
        self,
        queue: str,
        dedup_key: str,
        expected_job_id: str,
        expected_fencing_token: int,
    ) -> Job:
        """Revoke only the observed owner under the mutation lock."""
        check_binding(queue, dedup_key, expected_job_id, expected_fencing_token)
        async with self._lock:
            job = self._active.get((queue, dedup_key))
            require(job is not None, "not_found")
            require(
                job.id == expected_job_id
                and job.fencing_token == expected_fencing_token,
                tx.INVALID,
            )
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
        now = self._clock()
        self._preflight(requests, now, clone=parent is not None)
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
        self,
        definition: ScheduleDef,
        initial_next_run_at: int | None,
        *,
        expected_revision: int | None = None,
    ) -> ScheduleState:
        """Only definition changes advance the revision and replace the cursor."""
        return await self._put_schedule(
            tx.definition_values(definition), initial_next_run_at, expected_revision
        )

    async def declare_schedule(
        self,
        definition: ScheduleDef,
        target: EnqueueTarget,
        initial_next_run_at: int,
        *,
        expected_revision: int,
    ) -> ScheduleState:
        """Replace a private target only at an exact observed revision."""
        return await self._put_schedule(
            tx.enqueue_values(definition, target),
            initial_next_run_at,
            expected_revision,
        )

    def _index_schedule(self, state: ScheduleState) -> None:
        live = state.enabled and not state.paused and not state.deleted
        self._due_schedules.set(state.id, state.next_run_at if live else None)

    async def _put_schedule(
        self, values: dict, initial: int | None, expected: int | None
    ) -> ScheduleState:
        async with self._lock:
            current = self._schedules.get(values["id"])
            state = tx.upsert(
                replace(current) if current else None,
                values,
                initial,
                self._clock(),
                expected,
            )
            self._schedules[state.id] = state
            self._index_schedule(state)
            return deepcopy(state)

    async def get_schedule(self, schedule_id: str) -> ScheduleState:
        """Read the latest definition and cursor."""
        async with self._lock:
            return replace(self._schedule(schedule_id))

    async def list_schedules(self) -> list[ScheduleState]:
        """List registered definitions in identifier order."""
        async with self._lock:
            return [
                replace(self._schedules[k])
                for k in sorted(self._schedules)
                if not self._schedules[k].deleted
            ]

    async def list_schedule_definitions(
        self, schedule_id: str | None = None
    ) -> list[ScheduleDefinition]:
        """Only an exact ID can reveal a tombstone."""
        async with self._lock:
            if schedule_id is not None:
                require(valid_id(schedule_id))
                row = self._schedules.get(schedule_id)
                return [ScheduleDefinition.project(row)] if row else []
            return [
                ScheduleDefinition.project(self._schedules[k])
                for k in sorted(self._schedules)
                if not self._schedules[k].deleted
            ]

    async def list_due_schedules(
        self,
        cutoff: int,
        *,
        limit: int = 64,
        after: Cursor | None = None,
    ) -> list[ScheduleState]:
        """Seek one detached page in the same exact-deadline index as leases."""
        due_bounds(cutoff, limit, after)
        async with self._lock:
            page = self._due_schedules.due(min(cutoff, self._clock()), limit, after)
            return [replace(self._schedules[key]) for _, key in page]

    async def set_schedule_paused(
        self, schedule_id: str, *, expected_revision: int, paused: bool
    ) -> ScheduleState:
        """Pause or resume an Enqueue schedule without changing its cursor."""
        require(type(paused) is bool)
        return await self._change_schedule(schedule_id, expected_revision, paused)

    async def unregister_schedule(
        self, schedule_id: str, *, expected_revision: int
    ) -> ScheduleState:
        """Retire either kind without deleting history or cancelling admitted work."""
        return await self._change_schedule(schedule_id, expected_revision, None)

    async def _change_schedule(
        self, identifier: str, expected: int, paused: bool | None
    ) -> ScheduleState:
        async with self._lock:
            state = self._schedule(identifier)
            running = paused is None and any(
                r.schedule_id == identifier for r in self._executions.values()
            )
            tx.change_schedule(state, expected, paused, self._clock(), running=running)
            self._index_schedule(state)
            return replace(state)

    async def _pause(self, schedule_id: str, pause: bool) -> ScheduleState:
        async with self._lock:
            state = self._schedule(schedule_id)
            require(state.target_kind == "callback" and not state.deleted, tx.INVALID)
            state.paused, state.updated_at = pause, self._clock()
            self._index_schedule(state)
            return deepcopy(state)

    async def pause_schedule(self, schedule_id: str) -> ScheduleState:
        """Pause automatic dispatch only."""
        return await self._pause(schedule_id, True)

    async def resume_schedule(self, schedule_id: str) -> ScheduleState:
        """Resume automatic dispatch without shifting the anchor."""
        return await self._pause(schedule_id, False)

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
        """Bind the observed occurrence and target in one authority operation."""
        require(valid_text(instance_id))
        manual = intent(trigger_source, request_id, leader)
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
                enqueue=True,
            )
            if not manual and state.mode == "leader":
                require(
                    leader is not None
                    and leader.lock_name == "scheduler"
                    and leader.holder_id == instance_id
                    and self._owns(leader, now),
                    tx.STALE,
                )
            if manual:
                require(manual not in self._executions, "already_exists")
                previous = self._terminal.history.get(manual)
                if previous:
                    check_receipt(previous, schedule_id, expected_revision)
                    return ScheduleDelivery.project(
                        previous, self._status(previous.job_id)
                    )
            request = admission(json.loads(state.target_json))
            existing = self._active.get((request.queue, request.dedup_key))
            if existing:
                compatible(existing, request, now)
                job = existing
            else:
                job = tx.pending(request, now)
                self._insert_target(job)
            row = tx.deliver(
                state,
                instance_id,
                manual,
                scheduled_for,
                next_run_at,
                now,
                job.id,
                existing is not None,
            )
            self._remember_execution(row)
            self._index_schedule(state)
            return ScheduleDelivery.project(row, job.status)

    async def list_schedule_deliveries(
        self,
        schedule_id: str,
        *,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[ScheduleDelivery]:
        """Retained delivery receipts with live status, even after unregister."""
        async with self._lock:
            self._schedule(schedule_id)
            rows = (r for r in self._finished.get(schedule_id, ()) if r.job_id)
            return [
                ScheduleDelivery.project(r, self._status(r.job_id))
                for r in _page(rows, limit, before, "started_at")
            ]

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
                self._index_schedule(state)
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
        self._remember_execution(row)

    def _remember_execution(self, row: ScheduleRun) -> None:
        history = self._finished[row.schedule_id]
        if row.delivery_outcome:
            insort(history, row, key=lambda r: (r.started_at, r.id))
        else:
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

    async def _save_worker(
        self, worker_id: str, ttl_ms: int, values: dict[str, Any], *, heartbeat: bool
    ) -> Worker:
        async with self._lock:
            old = self._workers.get(worker_id)
            require(not heartbeat or old is not None, "not_found")
            row = worker_snapshot(worker_id, ttl_ms, values, self._clock(), old)
            self._worker_expiry.set(worker_id, row.expires_at)
            self._workers[worker_id] = row
            return deepcopy(row)

    async def deregister_worker(self, worker_id: str) -> bool:
        """Mark an existing worker offline immediately."""
        require(valid_id(worker_id))
        async with self._lock:
            worker = self._workers.get(worker_id)
            if worker is None:
                return False
            now = self._clock()
            self._worker_expiry.set(worker_id, now)
            worker.status = "offline"
            worker.expires_at = now
            worker.updated_at = now
            return True

    async def list_workers(
        self,
        filter: WorkerFilter | None = None,
        *,
        status: str | WorkerStatus | None = None,
        queue: str | None = None,
        job_type: str | None = None,
    ) -> list[Worker]:
        """List workers by worker_id ASC, projecting expired online/draining as offline."""
        st, qf, tf = normalize_worker_filter(
            filter, status=status, queue=queue, job_type=job_type
        )
        async with self._lock:
            now = self._clock()
            out: list[Worker] = []
            for wid in sorted(self._workers):
                w = deepcopy(self._workers[wid])
                if w.status != "offline" and w.expires_at <= now:
                    w.status = "offline"
                if (
                    (st is None or w.status == st)
                    and (qf is None or qf in w.queues)
                    and (tf is None or tf in w.job_types)
                ):
                    out.append(w)
            return out

    async def set_resource_limit(
        self,
        resource_key: str,
        max_concurrency: int | None = None,
        min_interval_ms: int | None = None,
    ) -> ResourceLimit:
        """Replace the quota. Omitting pacing clears only its ordinary deadline."""
        rk, mc, mi = check_resource_limit(
            resource_key, max_concurrency, min_interval_ms
        )
        async with self._lock:
            now = self._clock()
            prev = self._resource_limits.get(rk)
            limit = ResourceLimit(
                resource_key=rk,
                max_concurrency=mc,
                min_interval_ms=mi,
                next_allowed_at=prev.next_allowed_at if prev and mi else None,
                cooldown_until=prev.cooldown_until if prev else None,
                updated_at=now,
            )
            self._resource_limits[rk] = limit
            return deepcopy(limit)

    async def cooldown_resource(self, resource_key: str, delay_ms: int) -> int:
        """Extend the configured key's cooldown and return its UTC deadline."""
        require(valid_text(resource_key))
        check_int(delay_ms, maximum=MAX_DURATION_MS)
        async with self._lock:
            now = self._clock()
            until = tx.deadline(now, delay_ms)
            rl = self._resource_limits.get(resource_key)
            require(rl is not None, "not_found")
            if (rl.cooldown_until or 0) < until:
                rl.cooldown_until, rl.updated_at = until, now
            return rl.cooldown_until

    async def delete_resource_limit(self, resource_key: str) -> bool:
        """Remove a shared resource limit if configured."""
        require(valid_text(resource_key))
        async with self._lock:
            if rl := self._resource_limits.get(resource_key):
                require((rl.cooldown_until or 0) <= self._clock(), tx.INVALID)
            return self._resource_limits.pop(resource_key, None) is not None

    async def get_resource_limit(self, resource_key: str) -> ResourceLimit | None:
        """Fetch one shared resource limit or None if unconfigured."""
        require(valid_text(resource_key))
        async with self._lock:
            rl = self._resource_limits.get(resource_key)
            return deepcopy(rl) if rl is not None else None

    async def list_resource_limits(self) -> list[ResourceLimit]:
        """List all configured shared resource limits ordered by resource_key ASC."""
        async with self._lock:
            return [
                deepcopy(self._resource_limits[k])
                for k in sorted(self._resource_limits)
            ]

    def _clamp_global_limit(self, queue: str, limit: int) -> int:
        q_row = self._configs.get((RUNTIME_NAMESPACE, "queue", queue))
        if q_row is not None:
            cap = extract_runtime_global_limit(q_row.config_json)
            if cap is not None:
                running = self._stats[queue].running if queue in self._stats else 0
                rem = cap - running
                if rem <= 0:
                    return 0
                limit = min(limit, rem)
        g_row = self._configs.get((RUNTIME_NAMESPACE, "global", GLOBAL_SCOPE_ID))
        if g_row is not None:
            cap = extract_runtime_global_limit(g_row.config_json)
            if cap is not None:
                rem = cap - len(self._leases)
                if rem <= 0:
                    return 0
                limit = min(limit, rem)
        return limit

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
        st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
        if updated_by is not None:
            require(valid_text(updated_by))
            reject_sensitive_config(updated_by)
        if expected_revision is not None:
            check_int(expected_revision, minimum=0)
        canonical = normalize_config_object(config)
        async with self._lock:
            now = self._clock()
            validate_config_write(st, sid, ns, canonical, self._config_schemas.get(ns))
            key = (ns, st, sid)
            prev = self._configs.get(key)
            cur = prev.revision if prev is not None else 0
            if expected_revision is not None:
                require(cur == expected_revision, "invalid_state_transition")
            entry = ConfigEntry(
                scope_type=st,
                scope_id=sid,
                namespace=ns,
                config_json=canonical,
                revision=cur + 1,
                updated_by=updated_by,
                updated_at=now,
            )
            self._configs[key] = entry
            return deepcopy(entry)

    async def delete_config(
        self,
        scope_type: str,
        scope_id: str | None,
        *,
        namespace: str = RUNTIME_NAMESPACE,
    ) -> bool:
        st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
        async with self._lock:
            return self._configs.pop((ns, st, sid), None) is not None

    async def get_config(
        self,
        scope_type: str,
        scope_id: str | None,
        *,
        namespace: str = RUNTIME_NAMESPACE,
    ) -> ConfigEntry | None:
        st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
        async with self._lock:
            entry = self._configs.get((ns, st, sid))
            return deepcopy(entry) if entry is not None else None

    async def list_configs(
        self,
        *,
        namespace: str | None = None,
        scope_type: str | None = None,
        scope_id: str | None = None,
    ) -> list[ConfigEntry]:
        if namespace is not None:
            require(valid_config_namespace(namespace))
        if scope_type is not None:
            require(valid_scope_type(scope_type))
        if scope_id is not None:
            require(valid_text(scope_id))
        async with self._lock:
            rows = [
                deepcopy(entry)
                for (ns, st, sid), entry in sorted(self._configs.items())
                if (namespace is None or ns == namespace)
                and (scope_type is None or st == scope_type)
                and (scope_id is None or sid == scope_id)
            ]
            return rows

    async def upsert_config_schema(
        self,
        namespace: str,
        schema: dict[str, Any],
        *,
        description: str | None = None,
    ) -> ConfigSchema:
        require(valid_config_namespace(namespace) and namespace != RUNTIME_NAMESPACE)
        if description is not None:
            require(valid_text(description))
            reject_sensitive_config(description)
        canonical = validate_config_schema(schema)
        async with self._lock:
            now = self._clock()
            entry = ConfigSchema(
                namespace=namespace,
                schema_json=canonical,
                description=description,
                updated_at=now,
            )
            self._config_schemas[namespace] = entry
            return deepcopy(entry)

    async def get_config_schema(self, namespace: str) -> ConfigSchema | None:
        require(valid_config_namespace(namespace))
        async with self._lock:
            entry = self._config_schemas.get(namespace)
            return deepcopy(entry) if entry is not None else None

    async def list_config_schemas(self) -> list[ConfigSchema]:
        async with self._lock:
            return [
                deepcopy(self._config_schemas[k]) for k in sorted(self._config_schemas)
            ]
