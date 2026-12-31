"""Memory queue: one independently skippable stream per (type, Run)."""

from __future__ import annotations

from collections import Counter
from heapq import heappop, heappush

from .errors import fail
from .models import MAX_TOKEN, Job, ResourceLimit, Run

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
        *,
        limits: dict[str, ResourceLimit] | None = None,
        running_by_key: Counter[str] | None = None,
    ) -> tuple[list[Job], dict[str, int]]:
        selected: list[Job] = []
        reserved: Counter[str] = Counter()
        key_picked: Counter[str] = Counter()
        key_next: dict[str, int] = {}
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
        scan_cap = max(limit * 16, 64)
        scanned = 0
        skipped: list[tuple[_Stream, Rank]] = []
        try:
            while candidates and len(selected) < limit and scanned < scan_cap:
                scanned += 1
                rank, stream = heappop(candidates)
                job = jobs[rank[2]]
                ck = job.concurrency_key
                rl = limits.get(ck) if (ck and limits) else None
                key_ok = True
                if rl is not None:
                    if rl.max_concurrency is not None:
                        live = running_by_key[ck] if running_by_key is not None else 0
                        if live + key_picked[ck] >= rl.max_concurrency:
                            key_ok = False
                    if key_ok and rl.min_interval_ms is not None:
                        gate = key_next.get(ck, rl.next_allowed_at or 0)
                        if gate > now:
                            key_ok = False
                if not key_ok:
                    heappop(stream._ready)
                    skipped.append((stream, rank))
                    head = stream.head(now)
                    if head is not None:
                        heappush(candidates, (head, stream))
                    continue
                if job.fencing_token == MAX_TOKEN or job.attempts >= job.max_attempts:
                    for taken in selected:
                        self.push(taken)
                    fail("invalid_state_transition")
                self.remove(job)
                selected.append(job)
                if rl is not None and ck is not None:
                    key_picked[ck] += 1
                    if rl.min_interval_ms is not None:
                        key_next[ck] = now + rl.min_interval_ms
                if job.run_id:
                    run = runs[job.run_id]
                    reserved[run.id] += 1
                    if run.running_items + reserved[run.id] >= run.run_concurrency:
                        continue
                head = stream.head(now)
                if head is not None:
                    heappush(candidates, (head, stream))
        finally:
            for stream, rank in skipped:
                heappush(stream._ready, rank)
        return selected, key_next
