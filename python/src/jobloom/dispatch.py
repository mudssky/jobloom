"""Shared dispatch values. Private inputs stay separate from public receipts."""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, fields
from typing import Any, Protocol

from .calendar import instant, normalize_timezone
from .contracts import ScheduleDef
from .errors import fail, require
from .models import (
    ACTIVE,
    JOB_STATES,
    MAX_TOKEN,
    RUN_STATES,
    Cursor,
    EnqueueRequest,
    EnqueueTarget,
    FinishPolicy,
    Job,
    LeaderGuard,
    Run,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    check_int,
    check_page,
    encode_json,
    valid_id,
    valid_text,
)

MAX_INPUT = 16 * 1024
FINISH_LIMIT = 16
TERMINAL = RUN_STATES[2:]
INVALID = "invalid_state_transition"


@dataclass(frozen=True, slots=True)
class DispatchRequest:
    """One host decision, scoped to a service and its configured authority.

    The calendar and target are detached copies. Replacing a live definition
    requires approval of both the current and proposed values.
    """

    namespace: str
    service_name: str
    action: str
    target: EnqueueTarget | FinishPolicy | None = field(repr=False)
    schedule: ScheduleDef | None = None
    revision: int | None = None
    task_type: str | None = None
    source_queue: str | None = None
    proposed: bool = False
    payload_text: str | None = field(default=None, repr=False)


DispatchPolicy = Callable[[DispatchRequest], bool | Awaitable[bool]]


@dataclass(frozen=True, slots=True)
class ScheduleView:
    """A public Schedule snapshot. No private or synthetic storage columns."""

    id: str
    name: str
    timezone: str
    mode: str
    allow_concurrent: bool
    enabled: bool
    paused: bool
    consecutive_failures: int
    cron_expr: str | None = None
    interval_seconds: int | None = None
    running_run_id: str | None = None
    next_run_at: int | None = None
    last_run_at: int | None = None
    last_status: str | None = None
    last_duration_ms: int | None = None


@dataclass(frozen=True, slots=True)
class ScheduleDefinition:
    """Public definition or tombstone without input or business keys."""

    id: str
    revision: int
    kind: str
    deleted: bool
    schedule: ScheduleView | None = None
    queue: str | None = None
    job_type: str | None = None

    @classmethod
    def project(cls, state: ScheduleState) -> ScheduleDefinition:
        """Project a detached live definition or the exact retired identity."""
        target = json.loads(state.target_json) if state.target_json else {}
        fields_by_name = {f.name: getattr(state, f.name) for f in fields(ScheduleView)}
        fields_by_name["timezone"] = (
            normalize_timezone(state.timezone) or state.timezone
        )
        return cls(
            state.id,
            state.revision,
            state.target_kind,
            state.deleted,
            None if state.deleted else ScheduleView(**fields_by_name),
            target.get("queue"),
            target.get("job_type"),
        )


@dataclass(frozen=True, slots=True)
class ScheduleDelivery:
    """A retained receipt plus the target's current, independently expiring status."""

    id: str
    schedule_id: str
    revision: int
    trigger_source: str
    scheduled_for: int | None
    started_at: int
    outcome: str
    job_id: str
    job_status: str | None

    @classmethod
    def project(cls, run: ScheduleRun, status: str | None) -> ScheduleDelivery:
        """Map a finished dispatch without exposing private execution details."""
        require(run.job_id and run.schedule_revision and run.delivery_outcome, INVALID)
        return cls(
            run.id,
            run.schedule_id,
            run.schedule_revision,
            run.trigger_source,
            run.scheduled_for,
            run.started_at,
            run.delivery_outcome,
            run.job_id,
            status,
        )


@dataclass(frozen=True, slots=True)
class RunFinish:
    """Snapshot sealed at one terminal generation, never recomputed on retry."""

    run_id: str
    terminal_generation: int
    status: str
    total_items: int
    completed_items: int
    failed_items: int
    cancelled_items: int
    finished_at: int
    job_id: str | None = None
    job_status: str | None = None

    @property
    def outcome(self) -> str:
        """A condition miss has a summary but no Job association."""
        return "enqueued" if self.job_id else "skipped"

    def snapshot(self) -> dict[str, Any]:
        """Portable envelope, independent of Job retention and future execution."""
        return {
            "run_id": self.run_id,
            "terminal_generation": str(self.terminal_generation),
            "status": self.status,
            "total_items": self.total_items,
            "completed_items": self.completed_items,
            "failed_items": self.failed_items,
            "cancelled_items": self.cancelled_items,
            "finished_at_ms": self.finished_at,
        }


@dataclass(frozen=True, slots=True)
class RunFinishHistory:
    """Newest 16 summaries. A reopened Run can already have a history."""

    finishes: list[RunFinish]

    @property
    def truncated(self) -> bool:
        """Older summaries were evicted without resetting the ordinal."""
        return bool(
            self.finishes and self.finishes[0].terminal_generation > FINISH_LIMIT
        )


class DispatchStore(Protocol):
    """Optional capability; legacy readers and callback stores need not implement it."""

    async def declare_schedule(
        self,
        definition: ScheduleDef,
        target: EnqueueTarget,
        initial_next_run_at: int,
        *,
        expected_revision: int,
    ) -> ScheduleState: ...
    async def set_schedule_paused(
        self,
        schedule_id: str,
        *,
        expected_revision: int,
        paused: bool,
    ) -> ScheduleState: ...
    async def unregister_schedule(
        self,
        schedule_id: str,
        *,
        expected_revision: int,
    ) -> ScheduleState: ...
    async def list_schedule_definitions(
        self,
        schedule_id: str | None = None,
    ) -> list[ScheduleDefinition]: ...
    async def list_due_schedules(
        self,
        cutoff: int,
        *,
        limit: int = 64,
        after: Cursor | None = None,
    ) -> list[ScheduleState]: ...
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
    ) -> ScheduleDelivery: ...
    async def list_schedule_deliveries(
        self,
        schedule_id: str,
        *,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[ScheduleDelivery]: ...


class RunFinishStore(Protocol):
    """Optional opt-in to atomic finish admission, not implied by a history reader."""

    supports_run_finish: bool

    async def submit_run(self, request: SubmitRunRequest) -> Run: ...
    async def list_run_finishes(self, run_id: str) -> RunFinishHistory: ...


def target_fields(
    target: EnqueueTarget | FinishPolicy, *, finish: bool = False
) -> dict:
    """Validate before admission and preserve the private JSON as UTF-8 text."""
    require(type(target) is (FinishPolicy if finish else EnqueueTarget))
    require(valid_text(target.queue) and valid_text(target.job_type))
    if isinstance(target.payload_json, StoredPayload):
        payload = target.payload_json.text
        require(type(payload) is str)
        try:
            encode_json(json.loads(payload))
        except (ValueError, TypeError, RecursionError):
            fail("invalid_argument")
    else:
        payload = encode_json(target.payload_json)
    require(len(payload.encode()) <= MAX_INPUT)
    result = {
        "queue": target.queue,
        "job_type": target.job_type,
        "payload_json": payload,
    }
    if target.concurrency_key is not None:
        require(valid_text(target.concurrency_key))
        result["concurrency_key"] = target.concurrency_key
    if isinstance(target, FinishPolicy):
        when = target.when
        if when is not None:
            require(
                isinstance(when, (list, tuple))
                and 1 <= len(when) <= 4
                and all(v in TERMINAL for v in when)
                and len(set(when)) == len(when)
            )
            result["when"] = list(when)
    elif target.dedup_key is not None:
        require(valid_text(target.dedup_key))
        result["dedup_key"] = target.dedup_key
    return result


@dataclass(frozen=True, slots=True)
class StoredPayload:
    """Already validated JSON text. SQL drivers must not round-trip business numbers."""

    text: str = field(repr=False)


def admission(data: dict, finish: RunFinish | None = None) -> EnqueueRequest:
    """Only trusted persisted fields can produce an ordinary standalone Job."""
    raw = data["payload_json"]
    if finish is not None:
        raw = '{"input":' + raw + ',"run":' + encode_json(finish.snapshot()) + "}"
    return EnqueueRequest(
        data["job_type"],
        StoredPayload(raw),
        queue=data["queue"],
        max_attempts=3,
        concurrency_key=data.get("concurrency_key"),
        dedup_key=data.get("dedup_key"),
    )


def compatible(job: Job, request: EnqueueRequest, now: int) -> None:
    require(
        job.status in ACTIVE
        and job.run_id is None
        and job.job_type == request.job_type
        and job.queue == request.queue
        and job.dedup_key == request.dedup_key
        and (job.expires_at is None or job.expires_at > now),
        "already_exists",
    )


def due_bounds(cutoff: int, limit: int, after: Cursor | None) -> None:
    check_int(limit, maximum=64)
    check_page(limit, after)
    require(instant(cutoff) == cutoff)


def intent(
    source: str, request_id: str | None, leader: LeaderGuard | None = None
) -> str | None:
    if source == "schedule":
        require(request_id is None)
        return None
    require(
        source == "manual"
        and leader is None
        and isinstance(request_id, str)
        and re.fullmatch("[0-9a-f]{32}", request_id)
    )
    return "srun_" + request_id


def confirm_delivery(
    state: ScheduleState,
    row: ScheduleDelivery,
    manual_id: str | None = None,
) -> None:
    """A mismatched acknowledgement is not a safe reason to generate a new intent."""
    require(
        row.schedule_id == state.id
        and row.revision == state.revision
        and valid_id(row.id)
        and valid_id(row.job_id)
        and row.outcome in ("enqueued", "deduplicated")
        and (row.job_status is None or row.job_status in JOB_STATES)
        and (
            (
                row.id == manual_id
                and row.trigger_source == "manual"
                and row.scheduled_for is None
            )
            if manual_id
            else (
                row.trigger_source == "schedule"
                and row.scheduled_for == state.next_run_at
            )
        ),
        "outcome_unknown",
    )


def check_receipt(row: ScheduleRun, schedule_id: str, revision: int) -> None:
    require(
        row.trigger_source == "manual"
        and row.schedule_id == schedule_id
        and row.schedule_revision == revision
        and row.job_id,
        "already_exists",
    )


def validate_history(run_id: str, rows: list[RunFinish]) -> RunFinishHistory:
    """Reject gaps, impossible counts or an association belonging to another parent."""
    latest = rows[0].terminal_generation if rows else 0
    require(
        valid_id(run_id)
        and type(latest) is int
        and 0 <= latest <= MAX_TOKEN
        and len(rows) == min(latest, FINISH_LIMIT),
        INVALID,
    )
    for offset, row in enumerate(rows):
        require(
            row.run_id == run_id
            and type(row.terminal_generation) is int
            and row.terminal_generation == latest - offset,
            INVALID,
        )
        total, completed = row.total_items, row.completed_items
        counts = (completed, row.failed_items, row.cancelled_items)
        require(
            type(total) is int
            and all(type(n) is int for n in counts)
            and min(counts) >= 0
            and sum(counts) == total > 0,
            INVALID,
        )
        if row.status == "cancelled":
            require(row.cancelled_items > 0, INVALID)
        else:
            expected = (
                "completed"
                if completed == total
                else "partial_failed"
                if completed
                else "failed"
            )
            require(row.status == expected, INVALID)
        if row.job_id is None:
            require(row.job_status is None, INVALID)
        else:
            require(
                valid_id(row.job_id)
                and (row.job_status is None or row.job_status in JOB_STATES),
                INVALID,
            )
    return RunFinishHistory(rows)
