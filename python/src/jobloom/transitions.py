"""Pure row transitions. The caller owns atomicity, indexes and clock sampling."""

from __future__ import annotations

import json
from dataclasses import fields, replace
from typing import Any

from .calendar import instant, supported_calendar
from .contracts import ScheduleDef
from .dispatch import RunFinish, admission, target_fields
from .errors import fail, require
from .models import (
    MAX_INT,
    MAX_TOKEN,
    Attempt,
    EnqueueRequest,
    EnqueueTarget,
    Job,
    Run,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    check_int,
    encode_json,
    new_id,
    snapshot_json,
    valid_id,
    valid_text,
)

INVALID = "invalid_state_transition"
STALE = "fencing_mismatch"


def deadline(now: int, lease_ms: int) -> int:
    return instant(now + check_int(lease_ms, maximum=MAX_TOKEN))


def validate_start(request: EnqueueRequest, now: int, *, clone: bool = False) -> None:
    """After receipt lookup, before changing even the first member of a batch."""
    if request.expires_at is not None:
        require(
            request.expires_at > max(now, request.run_at or 0),
            INVALID if clone else "invalid_argument",
        )


def expired(job: Job, now: int) -> bool:
    return job.expires_at is not None and job.expires_at <= now


def expire(job: Job, now: int) -> None:
    """Expiry is not a manual cancellation: there is no new Attempt or token."""
    job.status, job.finished_at, job.updated_at = "cancelled", now, now
    job.last_error_code, job.last_error_message = "job_expired", None


def execution_deadline(job: Job, now: int) -> int | None:
    if job.execution_timeout_ms is not None:
        return deadline(now, job.execution_timeout_ms)
    return None


def renew(job: Job, attempt: Attempt, now: int, lease_ms: int) -> None:
    """A heartbeat extends only the renewable part of this Attempt."""
    until = max(job.locked_until, deadline(now, lease_ms))
    job.locked_until = min(until, attempt.execution_deadline or until)
    job.updated_at = now


def pending(request: EnqueueRequest, now: int, parent: str | None = None) -> Job:
    r = request
    return Job(
        id=new_id("job"),
        job_type=r.job_type,
        queue=r.queue,
        run_id=parent,
        item_key=r.item_key,
        dedup_key=r.dedup_key,
        concurrency_key=r.concurrency_key,
        cache_key=r.cache_key,
        submission_id=r.submission_id,
        trace_parent=r.trace_parent,
        payload_json=r.payload_json,
        priority=r.priority,
        max_attempts=r.max_attempts,
        execution_timeout_ms=r.execution_timeout_ms,
        expires_at=r.expires_at,
        run_at=now if r.run_at is None else r.run_at,
        created_at=now,
        updated_at=now,
    )


def bump(job: Job, request: EnqueueRequest, now: int) -> bool:
    if (
        job.status not in ("pending", "retry_wait")
        or expired(job, now)
        or request.priority <= job.priority
    ):
        return False
    job.priority, job.updated_at = request.priority, now
    if job.status == "pending":
        job.run_at = min(job.run_at, now if request.run_at is None else request.run_at)
    return True


def new_run(
    req: SubmitRunRequest,
    now: int,
    parent: str | None,
    kind: str | None,
    reason: str | None,
) -> Run:
    return Run(
        id=new_id("run"),
        task_type=req.task_type,
        queue=req.queue,
        run_concurrency=req.run_concurrency,
        total_items=len(req.items),
        metadata_json=snapshot_json(req.metadata_json),
        on_finish_json=encode_json(target_fields(req.on_finish, finish=True))
        if req.on_finish is not None
        else None,
        parent_run_id=parent,
        rerun_kind=kind,
        rerun_reason=reason,
        created_at=now,
        updated_at=now,
    )


def update_run(
    run: Run, previous: str, status: str, now: int
) -> tuple[RunFinish, Job | None] | None:
    """Apply exactly one Job status delta, including a DLQ transition back to pending."""
    counters = {
        "running": "running_items",
        "completed": "completed_items",
        "cancelled": "cancelled_items",
        "dead": "failed_items",
    }
    for state, delta in ((previous, -1), (status, 1)):
        if attr := counters.get(state):
            setattr(run, attr, getattr(run, attr) + delta)
    if status == "running" and run.started_at is None:
        run.started_at = now
    run.updated_at = now
    if run.completed_items + run.cancelled_items + run.failed_items < run.total_items:
        run.finished_at = None
        run.status = "running" if run.started_at is not None else "pending"
    elif run.finished_at is None:
        run.finished_at = now
        if run.control_status == "cancelled":
            run.status = "cancelled"
        elif run.completed_items == run.total_items:
            run.status = "completed"
        elif not run.completed_items:
            run.status = "failed"
        else:
            run.status = "partial_failed"
        return seal_run(run)
    return None


def seal_run(run: Run) -> tuple[RunFinish, Job | None] | None:
    """Called once on the terminal edge, including whole-Run cancellation."""
    if run.on_finish_json is None:
        return None
    require(
        run.terminal_generation < MAX_TOKEN and run.finished_at is not None, INVALID
    )
    run.terminal_generation += 1
    receipt = RunFinish(
        run.id,
        run.terminal_generation,
        run.status,
        run.total_items,
        run.completed_items,
        run.failed_items,
        run.cancelled_items,
        run.finished_at,
    )
    policy = json.loads(run.on_finish_json)
    if "when" in policy and run.status not in policy["when"]:
        return receipt, None
    job = pending(admission(policy, receipt), run.finished_at)
    return replace(receipt, job_id=job.id), job


def assign(job: Job, worker_id: str, until: int, now: int) -> Attempt:
    require(job.fencing_token < MAX_TOKEN and job.attempts < job.max_attempts, INVALID)
    cutoff = execution_deadline(job, now)
    job.fencing_token += 1
    job.attempts += 1
    job.active_attempt_id, job.locked_by, job.locked_until = (
        new_id("att"),
        worker_id,
        min(until, cutoff or until),
    )
    job.status, job.updated_at, job.phase = "running", now, None
    if job.started_at is None:
        job.started_at = now
    return Attempt(
        id=job.active_attempt_id,
        job_id=job.id,
        worker_id=worker_id,
        started_at=now,
        execution_deadline=cutoff,
        attempt_no=job.fencing_token,
        fencing_token=job.fencing_token,
    )


def check_owner(job: Job, attempt_id: str, token: int, now: int) -> None:
    require(
        job.status == "running"
        and job.active_attempt_id == attempt_id
        and type(token) is int
        and job.fencing_token == token
        and job.locked_until is not None
        and job.locked_until > now,
        STALE,
    )


def finish(
    job: Job,
    attempt: Attempt,
    now: int,
    outcome: str,
    *,
    result_json: Any = None,
    error_code: str | None = None,
    error_message: str | None = None,
    retry_at: int | None = None,
) -> None:
    """Settle completion, failure or lease rescue without spending another attempt."""
    if retry_at is not None:
        retry_at = instant(retry_at)
    if outcome == "completed":
        job.result_json = attempt.result_json = result_json
        job.status = "completed"
    else:
        if outcome == "lost":
            if attempt.execution_deadline == job.locked_until:
                error_code, error_message = "execution_timeout", "execution timed out"
            else:
                error_code, error_message = "lease_expired", "worker lease expired"
        job.last_error_code = attempt.error_code = error_code
        job.last_error_message = attempt.error_message = error_message
        if retry_at is None or job.attempts >= job.max_attempts:
            job.status = "dead"
        elif expired(job, now):
            expire(job, now)
        else:
            job.status, job.run_at = "retry_wait", retry_at
            if outcome != "lost":
                outcome = "retry"
    attempt.status, attempt.finished_at = outcome, now
    job.active_attempt_id = job.locked_by = job.locked_until = None
    job.updated_at = now
    if job.status != "retry_wait":
        job.finished_at = now


def cancel(job: Job, attempt: Attempt | None, now: int) -> None:
    if attempt:
        attempt.status, attempt.finished_at = "lost", now
    # At the signed maximum the cleared owner already revokes the lease.
    job.fencing_token = min(MAX_TOKEN, job.fencing_token + 1)
    job.active_attempt_id = job.locked_by = job.locked_until = None
    job.status, job.finished_at, job.updated_at = "cancelled", now, now


def check_retry(job: Job, now: int, expected: int | None) -> None:
    require(job.status == "dead" and not expired(job, now), INVALID)
    if expected is not None:
        check_int(expected, 0, MAX_TOKEN)
        require(job.run_id is None and job.fencing_token == expected, INVALID)


def retry_dead(job: Job, now: int) -> None:
    job.attempts, job.status, job.run_at, job.updated_at = 0, "pending", now, now
    job.finished_at = job.result_json = job.phase = None
    job.last_error_code = job.last_error_message = None


def definition_values(definition: ScheduleDef) -> dict[str, Any]:
    require(isinstance(definition, ScheduleDef))
    values = {f.name: getattr(definition, f.name) for f in fields(ScheduleDef)}
    try:
        validated = ScheduleDef(**values)
    except ValueError:
        fail("invalid_argument")
    require(
        valid_id(validated.id)
        and valid_text(validated.name)
        and (validated.description is None or isinstance(validated.description, str))
    )
    values["name"] = validated.name
    values["timezone"] = validated.timezone
    return values


def enqueue_values(definition: ScheduleDef, target: EnqueueTarget) -> dict[str, Any]:
    values = definition_values(definition)
    require(not values["allow_concurrent"])
    return {
        **values,
        "target_kind": "enqueue",
        "target_json": encode_json(target_fields(target)),
    }


def upsert(
    current: ScheduleState | None,
    values: dict[str, Any],
    initial: int | None,
    now: int,
    expected: int | None = None,
) -> ScheduleState:
    kind = values.get("target_kind", "callback")
    if expected is not None:
        check_int(expected, 0)
        require(expected == (current.revision if current else 0), INVALID)
    elif kind == "enqueue" or (current and current.retired_once):
        fail(INVALID)
    if current:
        require(current.target_kind == kind, INVALID)
    if initial is not None:
        initial = instant(initial)
    if kind == "enqueue":
        require(initial is not None)
        require(
            initial > now
            and (
                not current
                or current.last_scheduled_for is None
                or initial > current.last_scheduled_for
            ),
            INVALID,
        )
    if current is None:
        return ScheduleState(**values, next_run_at=initial, updated_at=now)
    if (
        kind == "callback"
        and not current.deleted
        and all(getattr(current, k) == v for k, v in values.items())
    ):
        return current
    require(current.revision < MAX_INT, INVALID)
    if current.deleted:
        current.deleted, current.enabled, current.paused = False, True, False
    for k, v in values.items():
        setattr(current, k, v)
    current.revision += 1
    current.next_run_at, current.updated_at = initial, now
    return current


def change_schedule(
    state: ScheduleState,
    expected: int,
    paused: bool | None,
    now: int,
    *,
    running: bool = False,
) -> None:
    """None retires either kind; a boolean conditionally pauses only Enqueue."""
    require(not state.deleted and state.revision == check_int(expected), INVALID)
    if paused is not None:
        require(type(paused) is bool)
        require(state.target_kind == "enqueue", INVALID)
        if state.paused == paused:
            return
    else:
        require(not running, "schedule_already_running")
    require(state.revision < MAX_INT, INVALID)
    state.revision += 1
    state.updated_at = now
    if paused is None:
        state.deleted = state.retired_once = True
        state.enabled = state.paused = False
        state.target_json = state.next_run_at = state.running_run_id = None
    else:
        state.paused = paused


def validate_tick(
    state: ScheduleState,
    source: str,
    revision: int | None,
    scheduled_for: int | None,
    next_run_at: int | None,
    now: int,
    *,
    enqueue: bool = False,
) -> None:
    require(
        state.enabled
        and not state.deleted
        and supported_calendar(state.timezone, state.cron_expr)
        and state.target_kind == ("enqueue" if enqueue else "callback"),
        INVALID,
    )
    if enqueue or state.retired_once or revision is not None:
        require(revision is not None and state.revision == check_int(revision), INVALID)
    if source == "schedule":
        check_int(revision)
        require(
            instant(scheduled_for) == scheduled_for
            and instant(next_run_at) == next_run_at
        )
        require(
            not state.paused
            and state.revision == revision
            and state.next_run_at == scheduled_for
            and (
                state.last_scheduled_for is None
                or scheduled_for > state.last_scheduled_for
            )
            and scheduled_for <= now < next_run_at,
            INVALID,
        )
    else:
        require(
            source in ("manual", "event")
            and scheduled_for is None
            and next_run_at is None
        )


def deliver(
    state: ScheduleState,
    instance_id: str,
    run_id: str | None,
    scheduled_for: int | None,
    next_run_at: int | None,
    now: int,
    job_id: str,
    deduplicated: bool,
) -> ScheduleRun:
    """A delivery is finished on admission. It has no execution lease."""
    row = ScheduleRun(
        id=run_id or new_id("srun"),
        schedule_id=state.id,
        instance_id=instance_id,
        trigger_source="manual" if run_id else "schedule",
        scheduled_for=scheduled_for,
        started_at=now,
        locked_until=None,
        schedule_revision=state.revision,
        job_id=job_id,
        delivery_outcome="deduplicated" if deduplicated else "enqueued",
    )
    if scheduled_for is not None:
        state.next_run_at, state.last_scheduled_for = next_run_at, scheduled_for
    finish_execution(state, row, "completed", now)
    return row


def start_execution(
    state: ScheduleState,
    instance_id: str,
    source: str,
    scheduled_for: int | None,
    next_run_at: int | None,
    now: int,
    lease_ms: int,
) -> ScheduleRun:
    require(valid_text(instance_id))
    row = ScheduleRun(
        id=new_id("srun"),
        schedule_id=state.id,
        instance_id=instance_id,
        trigger_source=source,
        scheduled_for=scheduled_for,
        started_at=now,
        locked_until=deadline(now, lease_ms),
    )
    if source == "schedule":
        state.next_run_at = next_run_at
    if not state.allow_concurrent:
        state.running_run_id = row.id
    state.updated_at = now
    return row


def finish_execution(
    state: ScheduleState,
    row: ScheduleRun,
    status: str,
    now: int,
    summary: str | None = None,
    error_message: str | None = None,
) -> None:
    require(status in ("completed", "failed", "skipped"))
    require(all(v is None or isinstance(v, str) for v in (summary, error_message)))
    row.status, row.finished_at, row.locked_until = status, now, None
    row.duration_ms = max(0, now - row.started_at)
    row.summary, row.error_message = summary, error_message
    if state.running_run_id == row.id:
        state.running_run_id = None
    state.last_run_at, state.last_status, state.last_duration_ms = (
        now,
        status,
        row.duration_ms,
    )
    state.last_summary, state.last_error, state.updated_at = summary, error_message, now
    if status == "failed":
        state.consecutive_failures += 1
    elif status == "completed":
        state.consecutive_failures = 0
