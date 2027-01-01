"""Bounded list projections and explicit-key result caching."""

from __future__ import annotations

from typing import Any, TypeVar

from ..calendar import instant
from ..dispatch import (
    FINISH_LIMIT,
    RunFinish,
    RunFinishHistory,
    ScheduleDelivery,
    validate_history,
)
from ..errors import require
from ..governance import DeadPage, QueuePause
from ..models import (
    JOB_STATES,
    Attempt,
    CacheEntry,
    Cursor,
    Job,
    QueueStats,
    Run,
    ScheduleRun,
    check_page,
    valid_text,
)
from .session import Session

T = TypeVar("T", Job, Attempt, Run, ScheduleRun)


async def finishes(q: Session, run_id: str) -> RunFinishHistory:
    await q.scalar(f"SELECT 1 FROM {q.runs} WHERE id=?", run_id)
    rows = await q.rows(
        f"""SELECT f.run_id,f.terminal_generation,f.status,f.total_items,f.completed_items,
            f.failed_items,f.cancelled_items,f.finished_at,f.job_id,j.status
            FROM {q.finishes} f LEFT JOIN {q.jobs} j ON j.id=f.job_id
            WHERE f.run_id=? ORDER BY f.terminal_generation DESC LIMIT ?""",
        run_id,
        FINISH_LIMIT,
    )
    return validate_history(
        run_id, [RunFinish(*r[:7], instant(r[7]), *r[8:]) for r in rows]
    )


async def deliveries(
    q: Session,
    schedule_id: str,
    limit: int,
    before: Cursor | None,
) -> list[ScheduleDelivery]:
    check_page(limit, before)
    await q.scalar(f"SELECT 1 FROM {q.schedules} WHERE id=?", schedule_id)
    seek, args = "", []
    if before:
        seek = f" AND (s.started_at,s.id{q.collation}) < (?,?)"
        args = [q.stamp(before[0]), before[1]]
    rows = await q.rows(
        f"""SELECT s.id,s.schedule_id,s.schedule_revision,s.trigger_source,s.scheduled_for,
            s.started_at,s.delivery_outcome,s.job_id,j.status
            FROM {q.executions} s LEFT JOIN {q.jobs} j ON j.id=s.job_id
            WHERE s.schedule_id=? AND s.delivery_outcome IS NOT NULL{seek}
            ORDER BY s.started_at DESC,s.id{q.collation} DESC LIMIT ?""",
        schedule_id,
        *args,
        limit,
    )
    return [
        ScheduleDelivery(*r[:4], q.decode("scheduled_for", r[4]), instant(r[5]), *r[6:])
        for r in rows
    ]


async def page(
    q: Session, model: type[T], limit: int, before: Cursor | None, **filters: str | None
) -> list[T]:
    check_page(limit, before)
    clock = "started_at" if model in (Attempt, ScheduleRun) else "created_at"
    predicates = []
    args = []
    # Even an internal caller cannot interpolate a new filter identifier.
    allowed = {
        Job: {"queue", "status", "job_type", "run_id"},
        Run: {"status"},
        Attempt: {"job_id"},
        ScheduleRun: {"schedule_id"},
    }
    require(set(filters) <= allowed[model])
    for column, value in filters.items():
        if value is not None:
            require(valid_text(value))
            predicates.append(column + "=?")
            args.append(value)
    if before is not None:
        predicates.append(f"({clock},id{q.collation}) < (?,?)")
        args.extend((q.stamp(before[0]), before[1]))
    where = "WHERE " + " AND ".join(predicates) if predicates else ""
    suffix = where + f" ORDER BY {clock} DESC, id{q.collation} DESC LIMIT ?"
    return await q.records(model, suffix, *args, limit)


async def pauses(
    q: Session, queue: str | None, limit: int, before: Cursor | None
) -> list[QueuePause]:
    check_page(limit, before)
    require(queue is None or valid_text(queue))
    predicates, args = [], []
    if queue is not None:
        predicates.append("queue=?")
        args.append(queue)
    if before:
        predicates.append("(paused_at,id)<(?,?)")
        args.extend((q.stamp(before[0]), before[1]))
    where = "WHERE " + " AND ".join(predicates) if predicates else ""
    rows = await q.rows(
        f"SELECT id,queue,paused_at,job_type FROM {q.pauses} {where} ORDER BY paused_at DESC,id DESC LIMIT ?",
        *args,
        limit,
    )
    return [
        QueuePause(key, name, q.decode("paused_at", ms), kind)
        for key, name, ms, kind in rows
    ]


async def dead_page(q: Session, query: DeadPage) -> list[Job]:
    predicates = ["status='dead'", "run_id IS NULL", "finished_at IS NOT NULL"]
    args = []
    for condition, value in (
        ("queue=?", query.queue),
        ("job_type=?", query.job_type),
        ("last_error_code=?", query.error_code),
        ("finished_at>=?", q.stamp(query.finished_from)),
        ("finished_at<?", q.stamp(query.finished_before)),
    ):
        if value is not None:
            predicates.append(condition)
            args.append(value)
    if query.before:
        predicates.append(f"(finished_at,id{q.collation})<(?,?)")
        args.extend((q.stamp(query.before[0]), query.before[1]))
    order = f" ORDER BY finished_at DESC,id{q.collation} DESC LIMIT ?"
    return await q.records(
        Job, "WHERE " + " AND ".join(predicates) + order, *args, query.limit
    )


async def stats(q: Session) -> list[QueueStats]:
    counts = ",".join(
        f"count(*) FILTER (WHERE status='{status}')" for status in JOB_STATES
    )
    rows = await q.rows(
        f"SELECT queue,{counts} FROM {q.jobs} GROUP BY queue ORDER BY queue{q.collation}"
    )
    return [
        QueueStats(name, **dict(zip(JOB_STATES, totals, strict=True)))
        for name, *totals in rows
    ]


async def cache_get(q: Session, key: str) -> CacheEntry | None:
    require(valid_text(key))
    rows = await q.rows(
        f"""SELECT value_json FROM {q.cache} WHERE cache_key=?
        AND (expires_at IS NULL OR expires_at>{q.live})""",
        key,
    )
    return CacheEntry(q.decode("value_json", rows[0][0])) if rows else None


async def cache_set(q: Session, key: str, value: Any, expires_at: int | None) -> None:
    require(valid_text(key))
    expiry = q.stamp(expires_at)
    now = await q.now()
    if expires_at is not None and expires_at <= now:
        await q.execute(f"DELETE FROM {q.cache} WHERE cache_key=?", key)
        return
    await q.change(
        f"""INSERT INTO {q.cache}(cache_key,value_json,expires_at,created_at) VALUES(?,?,?,?)
        ON CONFLICT(cache_key) DO UPDATE SET value_json=excluded.value_json,
        expires_at=excluded.expires_at,created_at=excluded.created_at""",
        key,
        q.encode("value_json", value),
        expiry,
        q.stamp(now),
    )
