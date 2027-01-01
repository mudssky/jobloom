"""Memory queue: merge eligible (type, Run, resource) streams by their heads."""

from __future__ import annotations

from collections import Counter
from heapq import heappop, heappush

from . import transitions as tx
from .errors import require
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
        self._queues: dict[str, dict[tuple[str, str | None, str | None], _Stream]] = {}

    def push(self, job: Job) -> None:
        streams = self._queues.setdefault(job.queue, {})
        streams.setdefault(
            (job.job_type, job.run_id, job.concurrency_key), _Stream()
        ).push(job)

    def remove(self, job: Job) -> None:
        streams = self._queues[job.queue]
        key = (job.job_type, job.run_id, job.concurrency_key)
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
        limits: dict[str, ResourceLimit],
        running_by_key: Counter[str],
        pauses: dict,
    ) -> tuple[list[Job], dict[str, int]]:
        selected: list[Job] = []
        reserved: Counter[str] = Counter()
        key_picked: Counter[str] = Counter()
        key_next: dict[str, int] = {}
        allowed = set(types) if types is not None else None
        candidates: list[tuple[Rank, _Stream]] = []
        for (kind, parent, key), stream in self._queues.get(queue, {}).items():
            if (allowed is not None and kind not in allowed) or (queue, kind) in pauses:
                continue
            # One indexed gate check excludes the entire stream, however deep.
            if (
                key
                and (rl := limits.get(key))
                and not rl.allows_start(now, running_by_key[key])
            ):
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
        scan_cap = min(4096, max(limit * 16, 256))
        scanned = 0
        popped: list[tuple[_Stream, Rank]] = []
        consumed: set[str] = set()
        try:
            while candidates and len(selected) < limit and scanned < scan_cap:
                scanned += 1
                rank, stream = heappop(candidates)
                job = jobs[rank[2]]
                ck = job.concurrency_key
                rl = limits.get(ck) if ck else None
                if rl and (
                    ck in key_next
                    or not rl.allows_start(now, running_by_key[ck] + key_picked[ck])
                ):
                    continue
                if job.run_id:
                    run = runs[job.run_id]
                    if run.running_items + reserved[run.id] >= run.run_concurrency:
                        continue
                popped.append((stream, heappop(stream._ready)))
                if not tx.expired(job, now):
                    require(
                        job.fencing_token < MAX_TOKEN
                        and job.attempts < job.max_attempts,
                        tx.INVALID,
                    )
                    tx.execution_deadline(job, now)
                    selected.append(job)
                    if rl:
                        key_picked[ck] += 1
                        if rl.min_interval_ms:
                            key_next[ck] = tx.deadline(now, rl.min_interval_ms)
                    if job.run_id:
                        reserved[job.run_id] += 1
                head = stream.head(now)
                if head is not None:
                    heappush(candidates, (head, stream))
            consumed = {j.id for j in selected}
        finally:
            # Validation of any later token/deadline may fail. Until then this
            # pass owns no slots and the initial heaps must remain intact.
            for stream, rank in popped:
                if rank[2] not in consumed:
                    heappush(stream._ready, rank)
        for job in selected:
            self.remove(job)
        return selected, key_next
