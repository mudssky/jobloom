"""Opt-in, bounded terminal retention, independent of core Backend capabilities."""

from __future__ import annotations

from bisect import bisect_left, bisect_right, insort
from collections import OrderedDict
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, TypeVar

from .models import JOB_STATES, Job, LeaderGuard, Run, ScheduleRun, check_int

if TYPE_CHECKING:
    from .memory import MemoryBackend


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    """UTC millisecond windows. A zero window keeps that class indefinitely."""

    jobs_ms: int = 0
    dead_ms: int = 0
    receipts_ms: int = 0
    schedule_runs_ms: int = 0
    limit: int = 16
    workers_ms: int = 0

    def __post_init__(self) -> None:
        for value in (
            self.jobs_ms,
            self.dead_ms,
            self.receipts_ms,
            self.schedule_runs_ms,
            self.workers_ms,
        ):
            check_int(value, 0, 315360000000)
        check_int(self.limit, maximum=64)

    def _eligible(
        self,
        now: int,
        status: str,
        finished_at: int | None,
        receipt: str | None,
        parent_finished: int = 0,
    ) -> bool:
        if finished_at is None or status not in ("completed", "cancelled", "dead"):
            return False
        age = now - max(finished_at, parent_finished)
        window = self.dead_ms if status == "dead" else self.jobs_ms
        return 0 < window <= age and (not receipt or 0 < self.receipts_ms <= age)


@dataclass(frozen=True, slots=True)
class CleanupResult:
    """Confirmed deletions, including Run members in the jobs count."""

    jobs: int = 0
    runs: int = 0
    schedule_runs: int = 0
    workers: int = 0


_DISABLED = RetentionPolicy()


class CleanupStore(Protocol):
    """Optional capability. No background sweep, implicit retry or public mutation."""

    async def cleanup(
        self, policy: RetentionPolicy = _DISABLED, *, guard: LeaderGuard | None = None
    ) -> CleanupResult: ...


class ExpiryIndex:
    """Exact Memory deadlines; a heartbeat replaces rather than appends a key."""

    def __init__(self):
        self._entries: list[tuple[int, str]] = []
        self._times: dict[str, int] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def set(self, key: str, new: int | None) -> None:
        old = self._times.get(key)
        if old == new:
            return
        if old is not None:
            self._entries.pop(bisect_left(self._entries, (old, key)))
            del self._times[key]
        if new is not None:
            insort(self._entries, (new, key))
            self._times[key] = new

    def due(
        self, cutoff: int, limit: int, after: tuple[int, str] | None = None
    ) -> list[tuple[int, str]]:
        start = bisect_right(self._entries, after) if after else 0
        return [
            item for item in self._entries[start : start + limit] if item[0] <= cutoff
        ]


T = TypeVar("T", Job, Run, ScheduleRun)


def _rolling(index: OrderedDict[str, T]) -> Iterator[T]:
    # Never restart at a protected head. A deleted key does not shift a
    # surviving key out of a later bounded sweep.
    for _ in range(min(len(index), 64)):
        key, item = index.popitem(last=False)
        index[key] = item
        yield item


class _TerminalIndex:
    """References to terminal Memory units only, updated inside its mutation lock."""

    def __init__(self):
        self.jobs: OrderedDict[str, Job] = OrderedDict()
        self.runs: OrderedDict[str, Run] = OrderedDict()
        self.history: OrderedDict[str, ScheduleRun] = OrderedDict()

    def record(self, job: Job, parent: Run | None) -> None:
        if parent is not None:
            if parent.finished_at is None:
                self.runs.pop(parent.id, None)
            else:
                self.runs[parent.id] = parent
        elif job.finished_at is None:
            self.jobs.pop(job.id, None)
        else:
            self.jobs[job.id] = job

    @staticmethod
    def _drop(store: MemoryBackend, job: Job) -> None:
        del store._jobs[job.id]
        store._attempts.pop(job.id, None)
        store._steps.pop(job.id, None)
        for index, key in (
            (store._receipts, job.submission_id),
            (store._active, job.dedup_key),
        ):
            # A new admission may already own the old Job's active key.
            if key and index.get((job.queue, key)) is job:
                del index[job.queue, key]
        stats = store._stats[job.queue]
        setattr(stats, job.status, getattr(stats, job.status) - 1)
        if not any(getattr(stats, name) for name in JOB_STATES):
            del store._stats[job.queue]

    def clean(
        self, store: MemoryBackend, policy: RetentionPolicy, now: int
    ) -> CleanupResult:
        jobs = runs = history = 0
        if policy.jobs_ms or policy.dead_ms:
            for j in _rolling(self.jobs):
                if policy._eligible(now, j.status, j.finished_at, j.submission_id):
                    self._drop(store, j)
                    del self.jobs[j.id]
                    jobs += 1
                    if jobs == policy.limit:
                        break

        budget = 1024
        if policy.jobs_ms:
            for run in _rolling(self.runs):
                members = store._members.get(run.id, ())
                if (
                    run.running_items
                    or run.status
                    not in ("completed", "failed", "partial_failed", "cancelled")
                    or run.finished_at is None
                    or now - run.finished_at < policy.jobs_ms
                    or len(members) != run.total_items
                    or not 1 <= len(members) <= 1024
                ):
                    continue
                if len(members) > budget:
                    self.runs.move_to_end(run.id, last=False)
                    break
                budget -= len(members)
                if not all(
                    j.run_id == run.id
                    and j.active_attempt_id is None
                    and policy._eligible(
                        now, j.status, j.finished_at, j.submission_id, run.finished_at
                    )
                    for j in members
                ):
                    continue
                for j in members:
                    self._drop(store, j)
                del store._members[run.id], store._runs[run.id], self.runs[run.id]
                store._finishes.pop(run.id, None)
                jobs += len(members)
                runs += 1
                if runs == policy.limit:
                    break

        if policy.schedule_runs_ms:
            for row in _rolling(self.history):
                if (
                    row.finished_at is not None
                    and row.status != "running"
                    and row.finished_at <= now - policy.schedule_runs_ms
                ):
                    store._finished[row.schedule_id].remove(row)
                    del self.history[row.id]
                    history += 1
                    if history == policy.limit:
                        break
        return CleanupResult(jobs, runs, history)
