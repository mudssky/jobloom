"""Memory queue: one independently skippable stream per (type, Run)."""

from __future__ import annotations

from collections import Counter
from heapq import heappop, heappush

from .errors import fail
from .models import MAX_TOKEN, Job, Run

Rank = tuple[int, int, str]


class _Stream:
    def __init__(self):
        self._ready: list[Rank] = []
        self._delayed: list[tuple[int, Rank]] = []
        self.ranks: dict[str, Rank] = {}

    def push(self, job: Job) -> None:
        rank = (-job.priority, job.run_at, job.id)
        self.ranks[job.id] = rank
        heappush(self._delayed, (job.run_at, rank))
        # Bound tombstones from repeated in-place promotions or cancellations.
        if len(self._ready) + len(self._delayed) > len(self.ranks) * 2 + 64:
            self._ready.clear()
            self._delayed.clear()
            for entry in self.ranks.values():
                heappush(self._delayed, (entry[1], entry))

    def head(self, now: int) -> Rank | None:
        while self._delayed and self._delayed[0][0] <= now:
            _, rank = heappop(self._delayed)
            if self.ranks.get(rank[2]) == rank:
                heappush(self._ready, rank)
        while self._ready:
            rank = self._ready[0]
            if self.ranks.get(rank[2]) != rank:
                heappop(self._ready)
            elif rank[1] > now:
                # Wall time may move backwards after promotion.
                heappush(self._delayed, (rank[1], heappop(self._ready)))
            else:
                return rank
        return None


class ReadyIndex:
    """Merge only eligible stream heads. No scan of retained terminal jobs."""

    def __init__(self):
        self._queues: dict[str, dict[tuple[str, str | None], _Stream]] = {}

    def push(self, job: Job) -> None:
        streams = self._queues.setdefault(job.queue, {})
        streams.setdefault((job.job_type, job.run_id), _Stream()).push(job)

    def remove(self, job: Job) -> None:
        streams = self._queues[job.queue]
        key = (job.job_type, job.run_id)
        stream = streams[key]
        del stream.ranks[job.id]
        if not stream.ranks:
            del streams[key]
        if not streams:
            del self._queues[job.queue]

    def take(
        self,
        jobs: dict[str, Job],
        runs: dict[str, Run],
        queue: str,
        types: list[str] | None,
        now: int,
        limit: int,
    ) -> list[Job]:
        selected: list[Job] = []
        reserved: Counter[str] = Counter()
        allowed = set(types) if types is not None else None
        candidates: list[tuple[Rank, _Stream]] = []
        for (kind, parent), stream in self._queues.get(queue, {}).items():
            if allowed is not None and kind not in allowed:
                continue
            if parent is not None:
                run = runs[parent]
                if (
                    run.control_status != "active"
                    or run.running_items >= run.run_concurrency
                ):
                    continue
            head = stream.head(now)
            if head is not None:
                heappush(candidates, (head, stream))
        while candidates and len(selected) < limit:
            rank, stream = heappop(candidates)
            job = jobs[rank[2]]
            if job.fencing_token == MAX_TOKEN or job.attempts >= job.max_attempts:
                for taken in selected:
                    self.push(taken)
                fail("invalid_state_transition")
            self.remove(job)
            selected.append(job)
            if job.run_id:
                run = runs[job.run_id]
                reserved[run.id] += 1
                if run.running_items + reserved[run.id] >= run.run_concurrency:
                    continue
            head = stream.head(now)
            if head is not None:
                heappush(candidates, (head, stream))
        return selected
