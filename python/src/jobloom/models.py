"""Typed request and storage snapshots. All stored instants are UTC milliseconds."""

from __future__ import annotations

import asyncio
import json
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import datetime
from enum import Enum
from typing import Any
from uuid import uuid4

from .calendar import MAX_MS, instant
from .contracts import Priority, ScheduleDef
from .errors import fail, require

MAX_INT = 2**31 - 1
MAX_TOKEN = 2**63 - 1
MAX_DURATION_MS = 86_400_000
JOB_STATES = ("pending", "running", "retry_wait", "completed", "dead", "cancelled")
RUN_STATES = (
    "pending",
    "running",
    "completed",
    "failed",
    "partial_failed",
    "cancelled",
)
WORKER_STATUSES = ("online", "draining", "offline")
ACTIVE = ("pending", "retry_wait", "running")
Cursor = tuple[int, str]


class WorkerStatus(str, Enum):
    """Lifecycle presence status of a registered worker instance."""

    ONLINE = "online"
    DRAINING = "draining"
    OFFLINE = "offline"


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


def valid_text(value: Any) -> bool:
    return (
        isinstance(value, str)
        and bool(value.strip())
        and not any(unicodedata.category(c) in ("Cc", "Cs") for c in value)
    )


def valid_id(value: Any) -> bool:
    return (
        valid_text(value)
        and value not in (".", "..")
        and "/" not in value
        and "\\" not in value
    )


def optional(value: str | None) -> str | None:
    require(
        value is None or isinstance(value, str) and (not value or valid_text(value))
    )
    return value or None


def check_int(value: int, minimum: int = 1, maximum: int = MAX_INT) -> int:
    require(type(value) is int and minimum <= value <= maximum)
    return value


def check_page(limit: int, before: Cursor | None) -> None:
    check_int(limit, maximum=201)
    if before is not None:
        require(isinstance(before, tuple) and len(before) == 2 and valid_id(before[1]))
        require(type(before[0]) is int)
        instant(before[0])


def check_claim(
    worker_id: str,
    queue: str,
    limit: int,
    lease_ms: int,
    accepted_job_types: list[str] | None,
) -> None:
    require(valid_text(worker_id) and valid_text(queue))
    check_int(limit)
    check_int(lease_ms, maximum=MAX_TOKEN)
    if accepted_job_types is not None:
        require(
            isinstance(accepted_job_types, (list, tuple))
            and all(valid_text(v) for v in accepted_job_types)
        )


def _json_types(value: Any) -> bool:
    if type(value) is dict:
        return all(type(k) is str and _json_types(v) for k, v in value.items())
    if type(value) is list:
        return all(_json_types(v) for v in value)
    return value is None or type(value) in (bool, str, int, float)


def encode_json(value: Any) -> str:
    """Validate portable JSON, including keys, Unicode and finite numbers."""
    try:
        require(_json_types(value))
        raw = json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        )
        raw.encode("utf-8")
        return raw
    except (ValueError, TypeError, RecursionError, OverflowError):
        fail("invalid_argument")


def snapshot_json(value: Any) -> Any:
    return json.loads(encode_json(value))


@dataclass(slots=True)
class EnqueueRequest:
    """One independent admission. An empty optional key is absent."""

    job_type: str
    payload_json: Any = field(default_factory=dict, repr=False)
    queue: str = "default"
    item_key: str | None = None
    dedup_key: str | None = None
    concurrency_key: str | None = None
    submission_id: str | None = None
    cache_key: str | None = None
    trace_parent: str | None = None
    disposable: bool = False
    priority: int = 0
    max_attempts: int | None = None
    run_at: int | datetime | None = None
    execution_timeout_ms: int | None = None
    expires_at: int | datetime | None = None

    def normalized(self, default_attempts: int = 3) -> EnqueueRequest:
        require(
            valid_text(self.job_type)
            and valid_text(self.queue)
            and type(self.disposable) is bool
        )
        priority = (
            self.priority.value
            if isinstance(self.priority, Priority)
            else self.priority
        )
        if self.execution_timeout_ms is not None:
            check_int(self.execution_timeout_ms, maximum=MAX_DURATION_MS)
        return replace(
            self,
            priority=check_int(priority, -(2**31)),
            max_attempts=check_int(
                default_attempts if self.max_attempts is None else self.max_attempts
            ),
            run_at=instant(self.run_at) if self.run_at is not None else None,
            expires_at=instant(self.expires_at)
            if self.expires_at is not None
            else None,
            item_key=optional(self.item_key),
            dedup_key=optional(self.dedup_key),
            concurrency_key=optional(self.concurrency_key),
            submission_id=optional(self.submission_id),
            cache_key=optional(self.cache_key),
            trace_parent=optional(self.trace_parent),
            payload_json=snapshot_json(self.payload_json),
        )


@dataclass(slots=True)
class RunItem:
    """A batch member inherits the Run's type, queue and retry budget."""

    payload_json: Any = field(default_factory=dict, repr=False)
    item_key: str | None = None
    dedup_key: str | None = None
    concurrency_key: str | None = None
    priority: int = 0
    trace_parent: str | None = None
    cache_key: str | None = None
    execution_timeout_ms: int | None = None
    expires_at: int | datetime | None = None

    @classmethod
    def from_job(cls, job: Job) -> RunItem:
        return cls(**{f.name: getattr(job, f.name) for f in fields(cls)})


@dataclass(frozen=True, slots=True)
class _Target:
    queue: str
    job_type: str
    payload_json: Any = field(default_factory=dict, repr=False)
    concurrency_key: str | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class EnqueueTarget(_Target):
    """Private Schedule input. A compatible active key binds without promotion."""

    dedup_key: str | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class FinishPolicy(_Target):
    """Standalone Job admitted for selected terminal generations (default: all)."""

    when: Sequence[str] | None = None

    def __post_init__(self) -> None:
        if isinstance(self.when, list):
            object.__setattr__(self, "when", tuple(self.when))


@dataclass(slots=True)
class SubmitRunRequest:
    """One atomic Run; membership cannot be appended after admission."""

    task_type: str
    items: list[RunItem]
    queue: str = "default"
    run_concurrency: int = 1
    max_attempts: int = 3
    metadata_json: Any = field(default=None, repr=False)
    on_finish: FinishPolicy | None = field(default=None, repr=False)

    def prepare(self) -> list[EnqueueRequest]:
        check_int(self.run_concurrency)
        check_int(self.max_attempts)
        require(isinstance(self.items, (list, tuple)) and bool(self.items))
        require(all(isinstance(item, RunItem) for item in self.items))
        return prepare_batch(
            [
                EnqueueRequest(
                    self.task_type,
                    item.payload_json,
                    queue=self.queue,
                    max_attempts=self.max_attempts,
                    item_key=item.item_key,
                    dedup_key=item.dedup_key,
                    concurrency_key=item.concurrency_key,
                    cache_key=item.cache_key,
                    trace_parent=item.trace_parent,
                    priority=item.priority,
                    execution_timeout_ms=item.execution_timeout_ms,
                    expires_at=item.expires_at,
                )
                for item in self.items
            ]
        )


def prepare_batch(items: list[EnqueueRequest]) -> list[EnqueueRequest]:
    require(isinstance(items, (list, tuple)) and bool(items))
    require(all(isinstance(item, EnqueueRequest) for item in items))
    requests = [item.normalized() for item in items]
    for attr in ("dedup_key", "submission_id"):
        keys = [(r.queue, getattr(r, attr)) for r in requests if getattr(r, attr)]
        require(len(keys) == len(set(keys)), "already_exists")
    return requests


@dataclass(slots=True, kw_only=True)
class Job:
    """A detached Job snapshot. Updates to a handler's copy confer no ownership."""

    id: str
    job_type: str
    queue: str
    created_at: int
    updated_at: int
    run_at: int
    max_attempts: int
    payload_json: Any = field(repr=False)
    status: str = "pending"
    run_id: str | None = None
    item_key: str | None = None
    dedup_key: str | None = None
    concurrency_key: str | None = None
    submission_id: str | None = None
    cache_key: str | None = None
    trace_parent: str | None = None
    priority: int = 0
    phase: str | None = None
    attempts: int = 0
    fencing_token: int = 0
    active_attempt_id: str | None = None
    locked_by: str | None = None
    locked_until: int | None = None
    result_json: Any = field(default=None, repr=False)
    last_error_code: str | None = None
    last_error_message: str | None = field(default=None, repr=False)
    started_at: int | None = None
    finished_at: int | None = None
    execution_timeout_ms: int | None = None
    expires_at: int | None = None


@dataclass(slots=True, kw_only=True)
class Attempt:
    """One acquisition; attempt_no never resets during manual retry."""

    id: str
    job_id: str
    worker_id: str
    attempt_no: int
    fencing_token: int
    started_at: int
    status: str = "running"
    phase: str | None = None
    error_code: str | None = None
    error_message: str | None = field(default=None, repr=False)
    result_json: Any = field(default=None, repr=False)
    finished_at: int | None = None
    execution_deadline: int | None = None


@dataclass(slots=True, kw_only=True)
class Run:
    """Batch lifecycle and independent control state."""

    id: str
    task_type: str
    queue: str
    run_concurrency: int
    total_items: int
    created_at: int
    updated_at: int
    status: str = "pending"
    control_status: str = "active"
    parent_run_id: str | None = None
    rerun_kind: str | None = None
    rerun_reason: str | None = field(default=None, repr=False)
    running_items: int = 0
    completed_items: int = 0
    failed_items: int = 0
    cancelled_items: int = 0
    metadata_json: Any = field(default=None, repr=False)
    started_at: int | None = None
    finished_at: int | None = None
    on_finish_json: str | None = field(default=None, repr=False)
    terminal_generation: int = 0


@dataclass(slots=True)
class EnqueueOutcome:
    """A new, deduplicated or priority-promoted admission."""

    job: Job
    deduplicated: bool = False
    priority_bumped: bool = False


@dataclass(slots=True)
class ClaimedJob:
    """The original ownership tuple is required on every worker write."""

    job: Job
    attempt: Attempt

    @property
    def owner(self) -> tuple[str, str, int]:
        return self.job.id, self.attempt.id, self.attempt.fencing_token


@dataclass(slots=True)
class QueueStats:
    """Counts of retained jobs, including delayed items."""

    queue: str
    pending: int = 0
    running: int = 0
    retry_wait: int = 0
    completed: int = 0
    dead: int = 0
    cancelled: int = 0


class _StoredCalendar(ScheduleDef):
    """An unsupported zone or Cron may be inspected and repaired, never executed."""

    __slots__ = ()

    def __post_init__(self) -> None:
        self._validate_calendar(stored=True)


@dataclass(slots=True, kw_only=True)
class ScheduleState(_StoredCalendar):
    """Definition with durable cursor, reentry guard and last outcome."""

    updated_at: int
    revision: int = 1
    paused: bool = False
    enabled: bool = True
    next_run_at: int | None = None
    running_run_id: str | None = None
    last_run_at: int | None = None
    last_status: str | None = None
    last_duration_ms: int | None = None
    consecutive_failures: int = 0
    last_summary: str | None = field(default=None, repr=False)
    last_error: str | None = field(default=None, repr=False)
    target_kind: str = "callback"
    target_json: str | None = field(default=None, repr=False)
    retired_once: bool = False
    last_scheduled_for: int | None = None
    deleted: bool = False

    def _policy_calendar(self) -> ScheduleDef:
        # The host needs the spelling it is replacing, not the private
        # storage fields or a silently corrected new declaration.
        return _StoredCalendar(
            **{f.name: getattr(self, f.name) for f in fields(ScheduleDef)}
        )


@dataclass(frozen=True, slots=True)
class ScheduleOwner:
    """Identity of one execution, not simply its parent schedule."""

    schedule_id: str
    run_id: str
    instance_id: str


@dataclass(slots=True, kw_only=True)
class ScheduleRun:
    """A leased manual, event or automatic execution."""

    id: str
    schedule_id: str
    instance_id: str
    trigger_source: str
    started_at: int
    locked_until: int | None
    scheduled_for: int | None = None
    status: str = "running"
    summary: str | None = field(default=None, repr=False)
    error_message: str | None = field(default=None, repr=False)
    finished_at: int | None = None
    duration_ms: int | None = None
    schedule_revision: int | None = None
    delivery_outcome: str | None = None
    job_id: str | None = None

    @property
    def owner(self) -> ScheduleOwner:
        return ScheduleOwner(self.schedule_id, self.id, self.instance_id)


@dataclass(frozen=True, slots=True)
class LeaderGuard:
    """The event signals detected loss; it is never proof of current ownership."""

    lock_name: str
    holder_id: str
    generation: int
    expires_at: int
    lost: asyncio.Event = field(
        default_factory=asyncio.Event, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        require(valid_text(self.lock_name) and valid_text(self.holder_id))
        check_int(self.generation, maximum=MAX_TOKEN)
        instant(self.expires_at)


@dataclass(slots=True)
class CacheEntry:
    """A hit, including JSON null. A missing entry is represented by None."""

    value_json: Any = field(repr=False)


def normalize_worker_status(status: str | WorkerStatus) -> str:
    value = status.value if isinstance(status, WorkerStatus) else status
    require(isinstance(value, str) and value in WORKER_STATUSES)
    return value


def check_worker_list(items: Sequence[str], *, maximum: int) -> list[str]:
    require(
        isinstance(items, (list, tuple))
        and len(items) <= maximum
        and all(valid_text(v) for v in items)
    )
    return list(items)


@dataclass(slots=True, kw_only=True)
class Worker:
    """A registered worker instance and its advertised capabilities."""

    worker_id: str
    service_name: str = "default"
    queues: list[str] = field(default_factory=list)
    job_types: list[str] = field(default_factory=list)
    concurrency: int = 1
    metadata_json: Any = field(default=None, repr=False)
    status: str = "online"
    started_at: int
    last_heartbeat_at: int
    expires_at: int
    updated_at: int


@dataclass(frozen=True, slots=True)
class WorkerFilter:
    """Exact conjunctive filters for listing registered workers."""

    status: str | WorkerStatus | None = None
    queue: str | None = None
    job_type: str | None = None


def normalize_worker_filter(
    flt: WorkerFilter | None = None,
    *,
    status: str | WorkerStatus | None = None,
    queue: str | None = None,
    job_type: str | None = None,
) -> tuple[str | None, str | None, str | None]:
    if flt is not None:
        require(isinstance(flt, WorkerFilter))
        require(status is None and queue is None and job_type is None)
        status, queue, job_type = flt.status, flt.queue, flt.job_type
    norm_status = normalize_worker_status(status) if status is not None else None
    if queue is not None:
        require(valid_text(queue))
    if job_type is not None:
        require(valid_text(job_type))
    return norm_status, queue, job_type


@dataclass(slots=True, kw_only=True)
class ResourceLimit:
    """Cross-process shared concurrency and pacing quota for a concurrency_key."""

    resource_key: str
    max_concurrency: int | None = None
    min_interval_ms: int | None = None
    next_allowed_at: int | None = None
    cooldown_until: int | None = None
    updated_at: int

    def allows_start(self, now: int, running: int) -> bool:
        """Both start gates open at equality, independently of the quota."""
        return (
            (self.max_concurrency is None or running < self.max_concurrency)
            and (self.cooldown_until is None or self.cooldown_until <= now)
            and (self.next_allowed_at is None or self.next_allowed_at <= now)
        )


def check_resource_limit(
    resource_key: str,
    max_concurrency: int | None,
    min_interval_ms: int | None,
) -> tuple[str, int | None, int | None]:
    require(valid_text(resource_key))
    require(max_concurrency is not None or min_interval_ms is not None)
    if max_concurrency is not None:
        check_int(max_concurrency, 1, MAX_INT)
    if min_interval_ms is not None:
        check_int(min_interval_ms, 0, MAX_MS)
    return resource_key, max_concurrency, min_interval_ms
