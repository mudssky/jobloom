"""Optional queue controls. Storage owns every check that can race a write."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import datetime

from .calendar import instant
from .errors import JobLoomError, require, validate_error_code
from .models import (
    MAX_TOKEN,
    Cursor,
    Job,
    LeaderGuard,
    check_int,
    check_page,
    valid_id,
    valid_text,
)


@dataclass(frozen=True, slots=True)
class QueuePause:
    """One active scope. A missing job_type applies to the entire queue."""

    id: str
    queue: str
    paused_at: int
    job_type: str | None = None


@dataclass(frozen=True, slots=True)
class QueuePauseState:
    """The requested scope's state, not a prediction of eligibility."""

    queue: str
    paused: bool
    job_type: str | None = None


@dataclass(frozen=True, slots=True)
class ReplayTarget:
    """A confirmed standalone death, not an instruction to rerun a query."""

    id: str
    fencing_token: int

    def __post_init__(self) -> None:
        require(valid_id(self.id) and len(self.id) <= 255)
        check_int(self.fencing_token, 0, MAX_TOKEN)


@dataclass(frozen=True, slots=True)
class ReplayResult:
    """An acknowledged requeue or a stable error code, in selection order."""

    id: str
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


@dataclass(frozen=True, slots=True)
class DeadPage:
    """Normalized storage filters. Apply these before the exclusive cursor."""

    queue: str | None
    job_type: str | None
    error_code: str | None
    finished_from: int | None
    finished_before: int | None
    limit: int
    before: Cursor | None

    def matches(self, job: Job) -> bool:
        return (
            job.status == "dead"
            and job.run_id is None
            and job.finished_at is not None
            and (self.queue is None or self.queue == job.queue)
            and (self.job_type is None or self.job_type == job.job_type)
            and (self.error_code is None or self.error_code == job.last_error_code)
            and (self.finished_from is None or self.finished_from <= job.finished_at)
            and (self.finished_before is None or job.finished_at < self.finished_before)
        )


def check_binding(queue: str, key: str, expected_id: str, token: int) -> None:
    require(valid_text(queue) and valid_text(key) and valid_id(expected_id))
    check_int(token, 0, MAX_TOKEN)


def check_maintenance(guard: LeaderGuard | None) -> None:
    """Reject a known-lost local proof. Storage must also verify the live term."""
    if guard is not None:
        require(isinstance(guard, LeaderGuard), "invalid_argument")
        require(
            guard.lock_name == "maintenance" and not guard.lost.is_set(),
            "fencing_mismatch",
        )


async def paced_targets(
    targets: Sequence[ReplayTarget],
    rate: int,
    disconnected: asyncio.Future | None = None,
) -> AsyncIterator[ReplayTarget]:
    """Validate the whole batch first, then interrupt only between writes."""
    check_int(rate, maximum=100)
    require(isinstance(targets, (list, tuple)) and 1 <= len(targets) <= 100)
    selection = tuple(targets)
    require(all(isinstance(t, ReplayTarget) for t in selection))
    require(len({t.id for t in selection}) == len(selection))
    interval = ((1000 + rate - 1) // rate) / 1000
    clock = asyncio.get_running_loop().time
    next_start = clock()
    for target in selection:
        if disconnected is not None:
            # Also give an already queued disconnect a turn before the first ID.
            await asyncio.sleep(0)
        while (delay := next_start - clock()) > 0:
            if disconnected is None:
                await asyncio.sleep(delay)
            elif await _disconnected_during(disconnected, delay):
                return
        if disconnected is not None and disconnected.done():
            return
        next_start = clock() + interval
        yield target


async def _disconnected_during(signal: asyncio.Future, delay: float) -> bool:
    # wait_for would cancel the shared listener on the first timeout.
    await asyncio.wait({signal}, timeout=delay)
    return signal.done()


class Governance:
    """Common validation and pacing for built-in stores, separate from legacy Backend."""

    async def _set_pause(self, state: QueuePauseState) -> QueuePauseState:
        raise NotImplementedError

    async def pause_queue(self, queue: str) -> QueuePauseState:
        """Block new reservations in this queue, including administrative claims."""
        require(valid_text(queue))
        return await self._set_pause(QueuePauseState(queue, True))

    async def resume_queue(self, queue: str) -> QueuePauseState:
        """Remove only the queue-wide restriction."""
        require(valid_text(queue))
        return await self._set_pause(QueuePauseState(queue, False))

    async def pause_job_type(self, queue: str, job_type: str) -> QueuePauseState:
        """Block this exact type in this queue only."""
        require(valid_text(queue) and valid_text(job_type))
        return await self._set_pause(QueuePauseState(queue, True, job_type))

    async def resume_job_type(self, queue: str, job_type: str) -> QueuePauseState:
        """Remove the type restriction without touching any queue restriction."""
        require(valid_text(queue) and valid_text(job_type))
        return await self._set_pause(QueuePauseState(queue, False, job_type))

    async def _dead_page(self, query: DeadPage) -> list[Job]:
        raise NotImplementedError

    async def preview_dead_jobs(
        self,
        *,
        queue: str | None = None,
        job_type: str | None = None,
        error_code: str | None = None,
        finished_from: int | datetime | None = None,
        finished_before: int | datetime | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Job]:
        """Newest standalone deaths in a half-open time window; not a reservation."""
        check_page(limit, before)
        require(limit <= 101)  # allow one lookahead for an HTTP page of 100
        require(all(v is None or valid_text(v) for v in (queue, job_type, error_code)))
        if error_code is not None:
            validate_error_code(error_code)
        start = instant(finished_from) if finished_from is not None else None
        end = instant(finished_before) if finished_before is not None else None
        require(start is None or end is None or start < end)
        return await self._dead_page(
            DeadPage(queue, job_type, error_code, start, end, limit, before)
        )

    async def retry_dead_job(
        self, job_id: str, *, expected_fencing_token: int | None = None
    ) -> Job:
        """With a proof, retry only the exact standalone death that was selected."""
        raise NotImplementedError

    async def replay_dead_jobs(
        self, targets: Sequence[ReplayTarget], *, max_per_second: int = 10
    ) -> list[ReplayResult]:
        """Pace independent conditional writes. Never repeat a lost acknowledgement."""
        results = []
        async for target in paced_targets(targets, max_per_second):
            try:
                await self.retry_dead_job(
                    target.id, expected_fencing_token=target.fencing_token
                )
                results.append(ReplayResult(target.id))
            except JobLoomError as exc:
                results.append(ReplayResult(target.id, exc.code))
        return results
