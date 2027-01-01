"""Closed, scalar-only v1 projections shared by reads and writes."""

from __future__ import annotations

import base64
import binascii
import re
from datetime import datetime
from typing import Any

from .calendar import instant, stamp, wall_ms
from .contracts import BackendMode
from .dispatch import (
    RunFinishHistory,
    ScheduleDefinition,
    ScheduleDelivery,
    validate_history,
)
from .errors import PROBLEMS, JobLoomError, fail, require
from .models import (
    JOB_STATES,
    MAX_INT,
    MAX_TOKEN,
    WORKER_STATUSES,
    Cursor,
    valid_id,
    valid_text,
)
from .steps import JobSteps, validate_timeline

_FIELDS = {
    view: tuple(names.split())
    for view, names in {
        "job": (
            "id run_id queue job_type priority status attempts max_attempts "
            "fencing_token created_at run_at started_at finished_at"
        ),
        "attempt": "id job_id attempt_no fencing_token status started_at finished_at",
        "run": (
            "id task_type queue status control_status parent_run_id rerun_kind "
            "run_concurrency total_items completed_items failed_items cancelled_items "
            "running_items created_at started_at finished_at"
        ),
        "queue": "queue pending running retry_wait completed dead cancelled",
        "pause": "id queue job_type paused_at",
        "pause_state": "queue job_type paused",
        "dead": "id queue job_type finished_at fencing_token",
        "schedule": (
            "id name cron_expr interval_seconds timezone mode allow_concurrent "
            "enabled paused running_run_id next_run_at last_run_at last_status "
            "last_duration_ms consecutive_failures"
        ),
        "execution": (
            "id schedule_id trigger_source instance_id status scheduled_for "
            "started_at finished_at duration_ms"
        ),
    }.items()
}
_LABELS = {
    "job": ("phase", "last_error_code"),
    "attempt": ("phase", "error_code"),
    "dead": ("last_error_code",),
}


def row(view: str, record: Any, labels: frozenset[str]) -> dict[str, Any]:
    output = {}
    for name in _FIELDS[view]:
        value = getattr(record, name)
        if value is None:
            continue
        require(type(value) in (int, bool, str), "internal_error")
        if name.endswith("_at") or name == "scheduled_for":
            value = stamp(value)
        elif name in ("attempt_no", "fencing_token"):
            require(type(value) is int and 0 <= value <= MAX_TOKEN, "internal_error")
            value = str(value)
        output[name] = value
    for field in _LABELS.get(view, ()):
        value = getattr(record, field, None)
        if isinstance(value, str) and value in labels:
            output[field] = value
    return output


def steps(history: JobSteps, identifier: str, labels: frozenset[str]) -> dict[str, Any]:
    """Never derive a public label from a business key, even for writers."""
    validate_timeline(history, identifier)
    return {
        "job_id": identifier,
        "present": history.present,
        "steps": [
            {
                "ordinal": item.ordinal,
                "label": item.label if item.label in labels else None,
                "size_bytes": item.size_bytes,
                "committed_attempt": str(item.committed_attempt),
                "committed_at": stamp(item.committed_at),
                "reused_attempt": str(item.reused_attempt)
                if item.reused_attempt is not None
                else None,
                "reused_at": stamp(item.reused_at)
                if item.reused_at is not None
                else None,
            }
            for item in history.steps
        ],
    }


def definition(record: ScheduleDefinition) -> dict[str, Any]:
    """No payload, receipt key or execution summary is ever an Ops field."""
    require(
        valid_id(record.id)
        and record.kind in ("callback", "enqueue")
        and type(record.revision) is int
        and 1 <= record.revision <= MAX_INT
        and type(record.deleted) is bool,
        "internal_error",
    )
    data = {
        "id": record.id,
        "revision": record.revision,
        "kind": record.kind,
        "deleted": record.deleted,
    }
    if not record.deleted:
        state = record.schedule
        require(state is not None and state.id == record.id, "internal_error")
        data["schedule"] = row("schedule", state, frozenset())
        if record.kind == "enqueue":
            require(
                valid_text(record.queue)
                and valid_text(record.job_type)
                and not state.allow_concurrent
                and not state.running_run_id,
                "internal_error",
            )
            data.update(queue=record.queue, job_type=record.job_type)
    return data


def delivery(record: ScheduleDelivery, identifier: str) -> dict[str, Any]:
    """Separate committed admission from the current nullable execution status."""
    require(
        record.schedule_id == identifier
        and valid_id(record.id)
        and valid_id(record.job_id)
        and type(record.revision) is int
        and 1 <= record.revision <= MAX_INT
        and record.outcome in ("enqueued", "deduplicated")
        and (record.job_status is None or record.job_status in JOB_STATES),
        "internal_error",
    )
    if record.trigger_source == "manual":
        require(
            record.scheduled_for is None
            and re.fullmatch("srun_[0-9a-f]{32}", record.id),
            "internal_error",
        )
    else:
        require(
            record.trigger_source == "schedule" and record.scheduled_for is not None,
            "internal_error",
        )
    return {
        "id": record.id,
        "schedule_id": identifier,
        "revision": record.revision,
        "trigger_source": record.trigger_source,
        "scheduled_for": stamp(record.scheduled_for)
        if record.scheduled_for is not None
        else None,
        "started_at": stamp(record.started_at),
        "outcome": record.outcome,
        "job_id": record.job_id,
        "job_status": record.job_status,
    }


def finishes(history: RunFinishHistory, run_id: str) -> dict[str, Any]:
    """Reject mismatched or non-integral snapshots before projecting a generation."""
    checked = validate_history(run_id, history.finishes)
    data = []
    for record in checked.finishes:
        item = record.snapshot()
        del item["finished_at_ms"]
        item.update(finished_at=stamp(record.finished_at), outcome=record.outcome)
        if record.job_id:
            item.update(job_id=record.job_id, job_status=record.job_status)
        data.append(item)
    return {"finishes": data, "truncated": checked.truncated}


def worker_view(record: Any) -> dict[str, Any]:
    """Allowlisted public WorkerView projection; never exposes metadata_json."""
    wid = record.worker_id
    svc = record.service_name
    queues = record.queues
    job_types = record.job_types
    concurrency = record.concurrency
    status = record.status
    started_at = record.started_at
    last_heartbeat_at = record.last_heartbeat_at
    expires_at = record.expires_at
    require(
        valid_id(wid)
        and valid_text(svc)
        and isinstance(queues, list)
        and all(type(v) is str for v in queues)
        and isinstance(job_types, list)
        and all(type(v) is str for v in job_types)
        and type(concurrency) is int
        and concurrency >= 1
        and type(status) is str
        and status in WORKER_STATUSES,
        "internal_error",
    )
    return {
        "worker_id": wid,
        "service_name": svc,
        "queues": list(queues),
        "job_types": list(job_types),
        "concurrency": concurrency,
        "status": status,
        "started_at": stamp(started_at),
        "last_heartbeat_at": stamp(last_heartbeat_at),
        "expires_at": stamp(expires_at),
    }


def health_view(snapshot: dict[str, Any]) -> dict[str, Any]:
    mode = BackendMode(snapshot["backend_mode"])
    local = mode == BackendMode.REDIS_MEMORY_FALLBACK
    degraded = local or bool(snapshot["degraded"])
    name, instance = snapshot["service_name"], snapshot["instance_id"]
    role = snapshot["leadership"]
    require(
        valid_text(name)
        and valid_text(instance)
        and role in ("single", "leader", "standby", "unavailable"),
        "internal_error",
    )
    timestamp = snapshot.get("timestamp")
    if isinstance(timestamp, str):
        timestamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    return {
        "service_name": name,
        "instance_id": instance,
        "leadership": role,
        "backend_mode": mode.value,
        "spec_version": "v1",
        "degraded": degraded,
        "timestamp": stamp(wall_ms() if timestamp is None else instant(timestamp)),
        "degraded_reason": "local memory fallback"
        if local
        else "backend degraded"
        if degraded
        else None,
    }


def config_view(entry: Any) -> dict[str, Any]:
    view: dict[str, Any] = {
        "scope_type": entry.scope_type,
        "scope_id": entry.scope_id,
        "namespace": entry.namespace,
        "config": entry.config_json,
        "revision": entry.revision,
        "updated_at": stamp(entry.updated_at),
    }
    if entry.updated_by is not None:
        view["updated_by"] = entry.updated_by
    return view


def config_schema_view(schema: Any) -> dict[str, Any]:
    view: dict[str, Any] = {
        "namespace": schema.namespace,
        "schema": schema.schema_json,
        "updated_at": stamp(schema.updated_at),
    }
    if schema.description is not None:
        view["description"] = schema.description
    return view


def problem(exc: BaseException) -> tuple[int, dict[str, str]]:
    code = (
        exc.code
        if isinstance(exc, JobLoomError) and exc.code in PROBLEMS
        else "internal_error"
    )
    status, message = PROBLEMS[code]
    return status, {"code": code, "message": message}


def cursor(ms: int, row_id: str) -> str:
    raw = f"{ms}:{row_id}".encode()
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def decode_cursor(value: str) -> Cursor:
    require(0 < len(value) <= 1024)
    try:
        raw = base64.b64decode(
            value + "=" * (-len(value) % 4), altchars=b"-_", validate=True
        ).decode()
        number, identifier = raw.split(":", 1)
        ms = instant(int(number))
        require(valid_id(identifier) and value == cursor(ms, identifier))
        return ms, identifier
    except (ValueError, binascii.Error):
        fail("invalid_argument")
