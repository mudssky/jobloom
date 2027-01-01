"""Durable leader generations, occurrence CAS and owned execution updates."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

from .. import transitions as tx
from ..calendar import instant
from ..dispatch import ScheduleDelivery, admission, check_receipt, intent
from ..errors import require
from ..models import (
    MAX_TOKEN,
    LeaderGuard,
    ScheduleOwner,
    ScheduleRun,
    ScheduleState,
    check_int,
    valid_text,
)
from . import jobs
from .session import Session


async def _term(q: Session, name: str) -> tuple[str, int, int] | None:
    rows = await q.rows(
        f"SELECT holder_id,generation,expires_at FROM {q.leaders} WHERE lock_name=?"
        + q.lock(),
        name,
    )
    if not rows:
        return None
    holder, generation, expiry = rows[0]
    return holder, generation, instant(expiry)


async def acquire(
    q: Session, name: str, holder: str, ttl_ms: int
) -> LeaderGuard | None:
    require(valid_text(name) and valid_text(holder))
    if name == "maintenance":
        await q.scope_lock(q.leaders, name)
    seed = q.stamp(await q.now())
    inserted = await q.execute(
        f"""INSERT INTO {q.leaders}(lock_name,holder_id,generation,expires_at,updated_at)
        VALUES (?,?,1,?,?) ON CONFLICT(lock_name) DO NOTHING""",
        name,
        holder,
        seed,
        seed,
    )
    row = await _term(q, name)
    require(row is not None, tx.INVALID)
    now = await q.now()
    until = tx.deadline(now, ttl_ms)
    if not inserted and row[2] > now:
        return None
    generation = 1 if inserted else row[1] + 1
    require(generation <= MAX_TOKEN, tx.INVALID)
    await q.change(
        f"UPDATE {q.leaders} SET holder_id=?,generation=?,expires_at=?,updated_at=? WHERE lock_name=?",
        holder,
        generation,
        q.stamp(until),
        q.stamp(now),
        name,
    )
    return LeaderGuard(name, holder, generation, until)


async def change_term(
    q: Session, guard: LeaderGuard, ttl_ms: int | None
) -> LeaderGuard | None:
    if guard.lock_name == "maintenance":
        await q.scope_lock(q.leaders, guard.lock_name)
    term = await _term(q, guard.lock_name)
    now = await q.now()
    until = now if ttl_ms is None else tx.deadline(now, ttl_ms)
    if (
        guard.lost.is_set()
        or term is None
        or term[:2] != (guard.holder_id, guard.generation)
        or term[2] <= now
    ):
        return None
    if ttl_ms is not None:
        until = max(term[2], until)
    changed = await q.execute(
        f"""UPDATE {q.leaders} SET expires_at=?,updated_at=?
        WHERE lock_name=? AND holder_id=? AND generation=? AND expires_at>{q.live}""",
        q.stamp(until),
        q.stamp(now),
        guard.lock_name,
        guard.holder_id,
        guard.generation,
    )
    return replace(guard, expires_at=until) if changed else None


async def upsert(
    q: Session,
    values: dict[str, Any],
    initial: int | None,
    expected: int | None = None,
) -> ScheduleState:
    await q.validate_target(values.get("target_json"))
    if expected is not None:
        check_int(expected, 0)
    if not expected:
        proposed = tx.upsert(None, values, initial, await q.now(), expected)
        if await q.insert([proposed], ignore=True):
            return proposed
        require(expected is None, tx.INVALID)
    current = await q.find(ScheduleState, values["id"], lock=True)
    require(current is not None, tx.INVALID)
    revision = current.revision
    tx.upsert(current, values, initial, await q.now(), expected)
    if current.revision != revision:
        await q.update(
            current,
            "name description cron_expr interval_seconds timezone mode allow_concurrent revision "
            "next_run_at updated_at enabled paused target_json deleted",
            " AND revision=?",
            revision,
        )
    return current


async def _running(q: Session, identifier: str) -> bool:
    return await q.scalar(
        f"SELECT EXISTS(SELECT 1 FROM {q.executions} WHERE schedule_id=? AND status='running')",
        identifier,
    )


async def change(
    q: Session, identifier: str, expected: int, paused: bool | None
) -> ScheduleState:
    state = await q.get(ScheduleState, identifier, lock=True)
    running = paused is None and await _running(q, identifier)
    tx.change_schedule(state, expected, paused, await q.now(), running=running)
    if state.revision != expected:
        await q.update(
            state,
            "enabled paused deleted retired_once revision next_run_at target_json updated_at",
            " AND revision=?",
            expected,
        )
    return state


async def pause(q: Session, identifier: str, value: bool) -> ScheduleState:
    state = await q.get(ScheduleState, identifier, lock=True)
    require(state.target_kind == "callback" and not state.deleted, tx.INVALID)
    state.paused, state.updated_at = value, await q.now()
    await q.update(state, "paused updated_at")
    return state


async def _check_tick(
    q: Session,
    state: ScheduleState,
    instance_id: str,
    source: str,
    revision: int | None,
    scheduled_for: int | None,
    next_run_at: int | None,
    leader: LeaderGuard | None,
    *,
    enqueue: bool = False,
) -> int:
    guarded = source == "schedule" and state.mode == "leader"
    if guarded:
        require(
            leader is not None
            and leader.lock_name == "scheduler"
            and leader.holder_id == instance_id
            and not leader.lost.is_set(),
            tx.STALE,
        )
        term = await _term(q, leader.lock_name)
        require(
            term is not None and term[:2] == (instance_id, leader.generation), tx.STALE
        )
    now = await q.now()
    tx.validate_tick(
        state, source, revision, scheduled_for, next_run_at, now, enqueue=enqueue
    )
    if guarded:
        require(term[2] > now and not leader.lost.is_set(), tx.STALE)
    return now


async def claim(
    q: Session,
    identifier: str,
    instance_id: str,
    source: str,
    revision: int | None,
    scheduled_for: int | None,
    next_run_at: int | None,
    leader: LeaderGuard | None,
    lease_ms: int,
) -> ScheduleRun:
    state = await q.get(ScheduleState, identifier, lock=True)
    now = await _check_tick(
        q, state, instance_id, source, revision, scheduled_for, next_run_at, leader
    )
    if not state.allow_concurrent:
        require(not await _running(q, identifier), "schedule_already_running")

    row = tx.start_execution(
        state, instance_id, source, scheduled_for, next_run_at, now, lease_ms
    )
    # Insert and CAS share the transaction. A stale generation, an expired
    # guard, a changed definition or a duplicate tick rolls both back.
    require(await q.insert([row], ignore=True) == 1, tx.INVALID)
    columns = "running_run_id updated_at"
    await _save_occurrence(q, state, columns, row, revision, next_run_at, leader)
    return row


async def _save_occurrence(
    q: Session,
    state: ScheduleState,
    columns: str,
    row: ScheduleRun,
    revision: int | None,
    next_run_at: int | None,
    leader: LeaderGuard | None,
) -> None:
    automatic = row.trigger_source == "schedule"
    guarded = automatic and state.mode == "leader"
    predicate = " AND enabled"
    args = []
    if automatic:
        columns += " next_run_at"
        predicate += f" AND NOT paused AND revision=? AND next_run_at=? AND next_run_at<={q.live} AND ?>{q.live}"
        args.extend((revision, q.stamp(row.scheduled_for), q.stamp(next_run_at)))
    if guarded:
        predicate += f""" AND EXISTS (SELECT 1 FROM {q.leaders} WHERE lock_name='scheduler'
             AND holder_id=? AND generation=? AND expires_at>{q.live})"""
        args.extend((row.instance_id, leader.generation))
    await q.update(
        state, columns, predicate, *args, mismatch=tx.STALE if guarded else tx.INVALID
    )
    if guarded:
        require(not leader.lost.is_set(), tx.STALE)


async def dispatch(
    q: Session,
    identifier: str,
    instance_id: str,
    revision: int,
    source: str,
    request_id: str | None,
    scheduled_for: int | None,
    next_run_at: int | None,
    leader: LeaderGuard | None,
    history_limit: int,
) -> ScheduleDelivery:
    require(valid_text(instance_id))
    manual = intent(source, request_id, leader)
    state = await q.get(ScheduleState, identifier, lock=True)
    now = await _check_tick(
        q,
        state,
        instance_id,
        source,
        revision,
        scheduled_for,
        next_run_at,
        leader,
        enqueue=True,
    )
    if manual:
        prior = await q.find(ScheduleRun, manual, lock=True)
        if prior:
            check_receipt(prior, identifier, revision)
            rows = await q.rows(f"SELECT status FROM {q.jobs} WHERE id=?", prior.job_id)
            return ScheduleDelivery.project(prior, rows[0][0] if rows else None)
    outcome = await jobs.admit(
        q, admission(json.loads(state.target_json)), dispatch_at=now
    )
    row = tx.deliver(
        state,
        instance_id,
        manual,
        scheduled_for,
        next_run_at,
        now,
        outcome.job.id,
        outcome.deduplicated,
    )
    await q.insert([row])
    columns = (
        "last_run_at last_status last_duration_ms last_summary last_error "
        "consecutive_failures last_scheduled_for updated_at"
    )
    await _save_occurrence(q, state, columns, row, revision, next_run_at, leader)
    # A kind is immutable. Trim only receipts, never their target Jobs.
    await q.execute(
        f"""DELETE FROM {q.executions} WHERE schedule_id=? AND delivery_outcome IS NOT NULL
        AND (started_at,id{q.collation}) < (
            SELECT started_at,id FROM {q.executions}
            WHERE schedule_id=? AND delivery_outcome IS NOT NULL
            ORDER BY started_at DESC,id{q.collation} DESC LIMIT 1 OFFSET ?)""",
        identifier,
        identifier,
        history_limit - 1,
    )
    return ScheduleDelivery.project(row, outcome.job.status)


async def _owned(
    q: Session, owner: ScheduleOwner
) -> tuple[ScheduleState, ScheduleRun, int]:
    state = await q.get(ScheduleState, owner.schedule_id, lock=True)
    rows = await q.records(
        ScheduleRun,
        "WHERE schedule_id=? AND id=?" + q.lock(),
        owner.schedule_id,
        owner.run_id,
    )
    now = await q.now()
    require(
        bool(rows)
        and rows[0].owner == owner
        and rows[0].status == "running"
        and rows[0].locked_until > now,
        tx.STALE,
    )
    return state, rows[0], now


async def _write(
    q: Session, row: ScheduleRun, columns: str, expired: bool = False
) -> None:
    comparator = "<=" if expired else ">"
    await q.update(
        row,
        columns,
        " AND schedule_id=? AND instance_id=? AND status='running' AND locked_until"
        + comparator
        + q.live,
        row.schedule_id,
        row.instance_id,
        mismatch=tx.STALE,
    )


async def heartbeat(q: Session, owner: ScheduleOwner, lease_ms: int) -> None:
    _, row, now = await _owned(q, owner)
    row.locked_until = max(row.locked_until, tx.deadline(now, lease_ms))
    await _write(q, row, "locked_until")


async def _finish(
    q: Session,
    state: ScheduleState,
    row: ScheduleRun,
    now: int,
    status: str,
    summary: str | None,
    message: str | None,
    *,
    expired: bool = False,
) -> ScheduleRun:
    tx.finish_execution(state, row, status, now, summary, message)
    await _write(
        q,
        row,
        "status summary error_message locked_until finished_at duration_ms",
        expired,
    )
    await q.update(
        state,
        "running_run_id last_run_at last_status last_duration_ms last_summary last_error consecutive_failures updated_at",
    )
    return row


async def finish(
    q: Session,
    owner: ScheduleOwner,
    status: str,
    summary: str | None,
    message: str | None,
) -> ScheduleRun:
    state, row, now = await _owned(q, owner)
    return await _finish(q, state, row, now, status, summary, message)


async def rescue(q: Session) -> list[str]:
    cutoff = await q.now()
    rows = await q.rows(
        f"""SELECT schedule_id,id FROM {q.executions} WHERE status='running'
        AND locked_until<=? ORDER BY locked_until LIMIT 256""",
        q.stamp(cutoff),
    )
    recovered = []
    for parent, identifier in sorted(rows):
        state = await q.find(ScheduleState, parent, lock=True)
        if state is None:
            continue
        row = await q.find(ScheduleRun, identifier, lock=True)
        now = await q.now()
        if (
            not row
            or row.schedule_id != parent
            or row.status != "running"
            or row.locked_until > min(now, cutoff)
        ):
            continue
        await _finish(q, state, row, now, "failed", None, "lease_expired", expired=True)
        recovered.append(identifier)
    return sorted(recovered)
