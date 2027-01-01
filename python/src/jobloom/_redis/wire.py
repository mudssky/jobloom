"""Typed dispatch.lua envelopes. Storage rows are not public Ops projections."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from functools import cache as memoize
from typing import Any, TypeVar, get_type_hints

from ..calendar import MAX_MS, instant, normalize_timezone
from ..config import ConfigEntry, ConfigSchema, valid_config_namespace, valid_scope_type
from ..dispatch import (
    RunFinish,
    ScheduleDefinition,
    ScheduleDelivery,
    ScheduleView,
    intent,
)
from ..errors import JobLoomError, fail, require
from ..models import (
    JOB_STATES,
    MAX_INT,
    MAX_TOKEN,
    RUN_STATES,
    WORKER_STATUSES,
    Attempt,
    CacheEntry,
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    LeaderGuard,
    QueueStats,
    ResourceLimit,
    Run,
    ScheduleRun,
    ScheduleState,
    Worker,
    check_int,
    check_page,
    encode_json,
    new_id,
    valid_id,
    valid_text,
)
from ..retention import CleanupResult
from ..steps import JobStep, JobSteps, validate_timeline

T = TypeVar("T")
AGAIN = object()
READS = frozenset(
    {
        "time",
        "get_job",
        "list_jobs",
        "list_attempts",
        "list_job_steps",
        "queue_stats",
        "get_run",
        "list_runs",
        "get_schedule",
        "list_schedules",
        "list_schedule_runs",
        "list_due_schedules",
        "list_schedule_definitions",
        "list_schedule_deliveries",
        "list_run_finishes",
        "cache_get",
        "list_workers",
        "get_resource_limit",
        "list_resource_limits",
        "list_queue_pauses",
        "get_job_by_dedup_key",
        "preview_dead_jobs",
        "list_configs",
        "get_config",
        "get_config_schema",
        "list_config_schemas",
    }
)
_DOMAIN_ERRORS = {
    "not_found",
    "invalid_argument",
    "already_exists",
    "invalid_state_transition",
    "fencing_mismatch",
    "schedule_already_running",
    "outcome_unknown",
    "internal_error",
}


def page(limit: int, before: Cursor | None, **filters: str | None) -> dict:
    check_page(limit, before)
    require(all(v is None or valid_text(v) for v in filters.values()))
    result = {"limit": limit, **filters}
    if before is not None:
        result.update(before_ms=before[0], before_id=before[1])
    return result


def job_input(r: EnqueueRequest, *, member: bool = False) -> dict:
    result = {
        "priority": r.priority,
        "payload_json": encode_json(r.payload_json),
        "trace_parent": r.trace_parent,
        "item_key": r.item_key,
        "dedup_key": r.dedup_key,
        "concurrency_key": r.concurrency_key,
        "cache_key": r.cache_key,
        "execution_timeout_ms": r.execution_timeout_ms,
        "expires_at": r.expires_at,
    }
    if not member:
        result.update(
            id=new_id("job"),
            job_type=r.job_type,
            queue=r.queue,
            submission_id=r.submission_id,
            max_attempts=r.max_attempts,
            run_at=r.run_at,
        )
    return result


def owner(job_id: str, attempt_id: str, token: int) -> dict:
    require(type(token) is int and 0 <= token <= MAX_TOKEN, "fencing_mismatch")
    return {"job_id": job_id, "attempt_id": attempt_id, "fencing_token": str(token)}


def _business(raw: str) -> Any:
    require(isinstance(raw, str))
    value = json.loads(raw)
    # Reject non-finite numbers and unpaired surrogate escapes.
    encode_json(value)
    return value


def cache(raw: str | None) -> CacheEntry | None:
    return None if raw is None else CacheEntry(_business(raw))


def cleanup(raw: dict) -> CleanupResult:
    require(
        type(raw) is dict and raw.keys() == {"jobs", "runs", "schedule_runs", "workers"}
    )
    return CleanupResult(
        check_int(raw["jobs"], 0, 1088),
        check_int(raw["runs"], 0, 64),
        check_int(raw["schedule_runs"], 0, 64),
        check_int(raw["workers"], 0, 64),
    )


def upgraded(raw: dict) -> bool:
    require(type(raw) is dict and type(raw.get("done")) is bool)
    require(
        raw.get("version") in (("0004",) if raw["done"] else ("0001", "0002", "0003"))
    )
    check_int(raw["inspected"], 0, 64)
    return raw["done"]


@memoize
def _columns(model: type) -> dict:
    return get_type_hints(model)


def row(model: type[T], data: dict) -> T:
    """Decode only top-level storage columns, never keys within business JSON."""
    require(type(data) is dict)
    columns = _columns(model)
    for key, value in data.items():
        require(key in columns and key != "lost")
        if key in ("on_finish_json", "target_json"):
            require(type(value) is str)
        elif key.endswith("_json"):
            if value is not None or key == "payload_json":
                data[key] = _business(value)
        elif key in (
            "fencing_token",
            "attempt_no",
            "committed_attempt",
            "reused_attempt",
            "generation",
            "terminal_generation",
        ):
            if key == "reused_attempt" and value is None:
                continue
            require(
                isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", value)
            )
            data[key] = check_int(int(value), int(model not in (Job, Run)), MAX_TOKEN)
        elif key == "mode":
            require(value in ("cas", "leader"))
        elif value is not None and (
            key.endswith("_at")
            or key
            in (
                "locked_until",
                "scheduled_for",
                "last_scheduled_for",
                "execution_deadline",
            )
        ):
            instant(value)
        elif type(value) is bool:
            require(columns[key] is bool)
        else:
            require(isinstance(value, columns[key]))

    if model is Job:
        require(data["status"] in JOB_STATES and "fencing_token" in data)
    elif model is Run:
        require(data["status"] in RUN_STATES)
    elif model is ScheduleView:
        data["timezone"] = normalize_timezone(data["timezone"]) or data["timezone"]
    elif model is ScheduleState:
        check_int(data["revision"])
    elif model is ScheduleRun:
        # Redis omits optional fields, including the cleared lease deadline.
        data.setdefault("locked_until", None)
        require((data["status"] == "running") == (data["locked_until"] is not None))
    if "id" in columns:
        require(valid_id(data["id"]))
    return model(**data)


def many(decode: Callable[[Any], T]) -> Callable[[list], list[T]]:
    def parse(values: list) -> list[T]:
        require(type(values) is list)
        return [decode(v) for v in values]

    return parse


def job(raw: dict) -> Job:
    return row(Job, raw)


def attempt(raw: dict) -> Attempt:
    return row(Attempt, raw)


def step_result(raw: str | None) -> str | None:
    require(raw is None or type(raw) is str)
    return raw


def timeline(job_id: str, raw: list | None) -> JobSteps:
    require(raw is None or type(raw) is list)
    rows = [row(JobStep, item) for item in raw or ()]
    return validate_timeline(JobSteps(job_id, raw is not None, rows), job_id)


def run(raw: dict) -> Run:
    if "on_finish" in raw:
        raw["on_finish_json"] = encode_json(raw.pop("on_finish"))
    return row(Run, raw)


def schedule(raw: dict) -> ScheduleState:
    if "target" in raw:
        raw["target_json"] = encode_json(raw.pop("target"))
    return row(ScheduleState, raw)


def definition(raw: dict) -> ScheduleDefinition:
    require(raw["kind"] in ("callback", "enqueue") and type(raw["deleted"]) is bool)
    check_int(raw["revision"])
    if "schedule" in raw:
        state = row(ScheduleView, raw["schedule"])
        require(state.id == raw["id"] and not raw["deleted"])
        raw["schedule"] = state
    return ScheduleDefinition(**raw)


def delivery(raw: dict) -> ScheduleDelivery:
    item = row(ScheduleDelivery, raw)
    check_int(item.revision)
    require(item.outcome in ("enqueued", "deduplicated") and valid_id(item.job_id))
    require(item.job_status is None or item.job_status in JOB_STATES)
    if item.trigger_source == "manual":
        require(item.scheduled_for is None and item.id == intent("manual", item.id[5:]))
    else:
        require(item.trigger_source == "schedule" and item.scheduled_for is not None)
    return item


def run_finish(raw: dict) -> RunFinish:
    outcome = raw.pop("outcome")
    require(("job_id" in raw) == ("job_status" in raw))
    receipt = row(RunFinish, raw)
    require(
        outcome == receipt.outcome
        and (receipt.job_status is None or receipt.job_status in JOB_STATES)
    )
    return receipt


def execution(raw: dict) -> ScheduleRun:
    return row(ScheduleRun, raw)


def stats(raw: dict) -> QueueStats:
    return row(QueueStats, raw)


def guard(raw: dict | None) -> LeaderGuard | None:
    return None if raw is None else row(LeaderGuard, raw)


_WORKER_KEYS = frozenset(
    {
        "worker_id",
        "service_name",
        "queues_json",
        "job_types_json",
        "concurrency",
        "metadata_json",
        "status",
        "started_at",
        "last_heartbeat_at",
        "expires_at",
        "updated_at",
    }
)
_LIMIT_KEYS = frozenset(
    {
        "resource_key",
        "max_concurrency",
        "min_interval_ms",
        "next_allowed_at",
        "cooldown_until",
        "updated_at",
    }
)


def worker(raw: dict) -> Worker:
    require(type(raw) is dict and raw.keys() <= _WORKER_KEYS)
    queues = _business(raw["queues_json"])
    job_types = _business(raw["job_types_json"])
    require(isinstance(queues, list) and all(isinstance(v, str) for v in queues))
    require(isinstance(job_types, list) and all(isinstance(v, str) for v in job_types))
    meta_raw = raw.get("metadata_json")
    metadata = _business(meta_raw) if meta_raw is not None else None
    status = raw["status"]
    require(isinstance(status, str) and status in WORKER_STATUSES)
    wid, svc = raw["worker_id"], raw["service_name"]
    require(valid_id(wid) and valid_text(svc))
    return Worker(
        worker_id=wid,
        service_name=svc,
        queues=queues,
        job_types=job_types,
        concurrency=check_int(raw["concurrency"], 1, 4096),
        metadata_json=metadata,
        status=status,
        started_at=instant(raw["started_at"]),
        last_heartbeat_at=instant(raw["last_heartbeat_at"]),
        expires_at=instant(raw["expires_at"]),
        updated_at=instant(raw["updated_at"]),
    )


def resource_limit_required(raw: dict) -> ResourceLimit:
    require(type(raw) is dict and raw.keys() <= _LIMIT_KEYS)
    rk = raw["resource_key"]
    require(valid_text(rk))
    mc = raw.get("max_concurrency")
    mi = raw.get("min_interval_ms")
    na = raw.get("next_allowed_at")
    cooldown = raw.get("cooldown_until")
    if mc is not None:
        check_int(mc, 1, MAX_INT)
    if mi is not None:
        check_int(mi, 0, MAX_MS)
    require(mc is not None or mi is not None)
    return ResourceLimit(
        resource_key=rk,
        max_concurrency=mc,
        min_interval_ms=mi,
        next_allowed_at=instant(na) if na is not None else None,
        cooldown_until=instant(cooldown) if cooldown is not None else None,
        updated_at=instant(raw["updated_at"]),
    )


def resource_limit(raw: dict | None) -> ResourceLimit | None:
    return None if raw is None else resource_limit_required(raw)


def config_entry_required(raw: dict) -> ConfigEntry:
    require(type(raw) is dict)
    st, sid, ns = raw["scope_type"], raw["scope_id"], raw["namespace"]
    require(valid_scope_type(st) and valid_text(sid) and valid_config_namespace(ns))
    cfg = _business(raw["config_json"])
    require(isinstance(cfg, dict))
    rev = check_int(raw["revision"], 1, MAX_MS)
    upd_by = raw.get("updated_by")
    if upd_by is not None:
        require(valid_text(upd_by))
    return ConfigEntry(
        scope_type=st,
        scope_id=sid,
        namespace=ns,
        config_json=cfg,
        revision=rev,
        updated_by=upd_by,
        updated_at=instant(raw["updated_at"]),
    )


def config_entry(raw: dict | None) -> ConfigEntry | None:
    return None if raw is None else config_entry_required(raw)


def config_schema_required(raw: dict) -> ConfigSchema:
    require(type(raw) is dict)
    ns = raw["namespace"]
    require(valid_config_namespace(ns))
    schema = _business(raw["schema_json"])
    require(isinstance(schema, dict))
    desc = raw.get("description")
    if desc is not None:
        require(valid_text(desc))
    return ConfigSchema(
        namespace=ns,
        schema_json=schema,
        description=desc,
        updated_at=instant(raw["updated_at"]),
    )


def config_schema(raw: dict | None) -> ConfigSchema | None:
    return None if raw is None else config_schema_required(raw)


def outcome(raw: dict) -> EnqueueOutcome:
    require(type(raw["deduplicated"]) is bool and type(raw["priority_bumped"]) is bool)
    return EnqueueOutcome(job(raw["job"]), raw["deduplicated"], raw["priority_bumped"])


def claim(raw: dict) -> ClaimedJob:
    j, a = job(raw["job"]), attempt(raw["attempt"])
    require(
        j.id == a.job_id
        and j.active_attempt_id == a.id
        and j.fencing_token == a.fencing_token == a.attempt_no
        and j.status == a.status == "running"
        and j.locked_until is not None
    )
    return ClaimedJob(j, a)


def identifier(value: str) -> str:
    require(valid_id(value))
    return value


def boolean(value: bool) -> bool:
    require(type(value) is bool)
    return value


def ack(value: bool) -> None:
    require(value is True)


def decode(raw: bytes, op: str, convert: Callable[[Any], T]) -> T | object:
    """A malformed acknowledgement must never look like permission to retry."""
    try:
        reply = json.loads(raw)
        require(type(reply) is dict)
        if reply.keys() == {"error"}:
            code = reply["error"]
            require(code in _DOMAIN_ERRORS)
        else:
            if "again" in reply:
                require(
                    reply.keys() == {"data", "again"}
                    and op == "claim"
                    and reply["again"] is True
                    and reply["data"] == []
                )
                return AGAIN
            require(reply.keys() == {"data"})
            return convert(reply["data"])
    except (
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        RecursionError,
        JobLoomError,
    ):
        fail("internal_error" if op in READS else "outcome_unknown")
    fail(code)
