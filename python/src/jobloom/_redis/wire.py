"""Typed dispatch.lua envelopes. Storage rows are not public Ops projections."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from functools import cache as memoize
from typing import Any, TypeVar, get_type_hints

from ..calendar import instant
from ..errors import JobLoomError, fail, require
from ..models import (
    JOB_STATES,
    MAX_TOKEN,
    RUN_STATES,
    Attempt,
    CacheEntry,
    ClaimedJob,
    Cursor,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    LeaderGuard,
    QueueStats,
    Run,
    ScheduleRun,
    ScheduleState,
    check_int,
    check_page,
    encode_json,
    new_id,
    valid_id,
    valid_text,
)
from ..retention import CleanupResult

T = TypeVar("T")
AGAIN = object()
READS = frozenset(
    {
        "time",
        "get_job",
        "list_jobs",
        "list_attempts",
        "queue_stats",
        "get_run",
        "list_runs",
        "get_schedule",
        "list_schedules",
        "list_schedule_runs",
        "cache_get",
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
        "cache_key": r.cache_key,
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
    require(type(raw) is dict and raw.keys() == {"jobs", "runs", "schedule_runs"})
    return CleanupResult(
        check_int(raw["jobs"], 0, 1088),
        check_int(raw["runs"], 0, 64),
        check_int(raw["schedule_runs"], 0, 64),
    )


@memoize
def _columns(model: type) -> dict:
    return get_type_hints(model)


def row(model: type[T], data: dict) -> T:
    """Decode only top-level storage columns, never keys within business JSON."""
    require(type(data) is dict)
    columns = _columns(model)
    for key, value in data.items():
        require(key in columns and key != "lost")
        if key.endswith("_json"):
            if value is not None or key == "payload_json":
                data[key] = _business(value)
        elif key in ("fencing_token", "attempt_no", "generation"):
            require(
                isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", value)
            )
            data[key] = check_int(int(value), int(model is not Job), MAX_TOKEN)
        elif key == "mode":
            require(value in ("cas", "leader"))
        elif value is not None and (
            key.endswith("_at") or key in ("locked_until", "scheduled_for")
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


def run(raw: dict) -> Run:
    return row(Run, raw)


def schedule(raw: dict) -> ScheduleState:
    return row(ScheduleState, raw)


def execution(raw: dict) -> ScheduleRun:
    return row(ScheduleRun, raw)


def stats(raw: dict) -> QueueStats:
    return row(QueueStats, raw)


def guard(raw: dict | None) -> LeaderGuard | None:
    return None if raw is None else row(LeaderGuard, raw)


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
