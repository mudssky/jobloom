"""Bounded retention in one owned transaction; never fetch business JSON."""

from __future__ import annotations

from ..errors import require
from ..retention import CleanupResult, RetentionPolicy
from ..transitions import INVALID
from .session import Session


async def _groups(
    q: Session, policy: RetentionPolicy, now: int, jobs_cutoff, dead_cutoff
) -> tuple[int, int]:
    if jobs_cutoff is None:
        return 0, 0
    # Parent rows serialize retry, clone and membership control. Skip locked
    # groups rather than blocking a maintenance pass on one active transaction.
    candidates = await q.rows(
        f"""SELECT id,finished_at,total_items FROM {q.runs}
        WHERE status IN ('completed','cancelled','failed','partial_failed')
          AND finished_at<=? AND running_items=0 AND total_items BETWEEN 1 AND 1024
          AND total_items=completed_items+failed_items+cancelled_items
          AND (failed_items=0 OR finished_at<=?)
        ORDER BY created_at,id{q.collation} LIMIT 64"""
        + q.lock(skip=True),
        jobs_cutoff,
        dead_cutoff,
    )
    removed = jobs = 0
    budget = 1024
    for ident, finished, total in candidates:
        if total > budget:
            break
        budget -= total
        rows = await q.rows(
            f"""SELECT status,finished_at,submission_id FROM {q.jobs}
                WHERE run_id=? ORDER BY id{q.collation} LIMIT ?"""
            + q.lock(skip=True),
            ident,
            total + 1,
        )
        if len(rows) != total:
            # A missing, extra or skipped Job protects the whole Run.
            continue
        if q.pg and await q.scalar(
            f"SELECT EXISTS(SELECT 1 FROM {q.jobs} WHERE run_id=? OFFSET ?)",
            ident,
            total,
        ):
            # SKIP LOCKED must not hide a surplus member in an inconsistent
            # group and turn the subsequent deletion into a blocking wait.
            continue
        parent = q.decode("finished_at", finished)
        if not all(
            policy._eligible(now, status, q.decode("finished_at", at), receipt, parent)
            for status, at, receipt in rows
        ):
            continue
        # The schema refuses orphaned members and cascades their Attempts.
        # A child's parent_run_id is provenance, not a cascading foreign key.
        require(
            await q.execute(f"DELETE FROM {q.jobs} WHERE run_id=?", ident) == total,
            INVALID,
        )
        await q.change(f"DELETE FROM {q.runs} WHERE id=?", ident)
        removed += 1
        jobs += total
        if removed == policy.limit:
            break
    return jobs, removed


async def _delete(q: Session, table: str, ids: list[tuple]) -> int:
    if not ids:
        return 0
    require(table in (q.jobs, q.executions), "internal_error")
    slots = ",".join("?" for _ in ids)
    count = await q.execute(
        f"DELETE FROM {table} WHERE id IN ({slots})", *(row[0] for row in ids)
    )
    require(count == len(ids), INVALID)
    return count


async def cleanup(q: Session, policy: RetentionPolicy) -> CleanupResult:
    now = await q.now()

    def cutoff(window: int):
        # A disabled or not-yet-representable cutoff never matches SQL <=.
        return q.stamp(now - window) if 0 < window <= now else None

    ordinary, dead = cutoff(policy.jobs_ms), cutoff(policy.dead_ms)
    jobs, runs = await _groups(q, policy, now, ordinary, dead)
    if ordinary is not None or dead is not None:
        rows = await q.rows(
            f"""SELECT id FROM {q.jobs}
                WHERE run_id IS NULL AND status IN ('completed', 'dead', 'cancelled')
                  AND ((status='dead' AND finished_at<=?) OR (status<>'dead' AND finished_at<=?))
                  AND (submission_id IS NULL OR finished_at<=?)
                ORDER BY finished_at,id{q.collation} LIMIT ?"""
            + q.lock(skip=True),
            dead,
            ordinary,
            cutoff(policy.receipts_ms),
            policy.limit,
        )
        jobs += await _delete(q, q.jobs, rows)
    history = 0
    if policy.schedule_runs_ms:
        rows = await q.rows(
            f"""SELECT e.id FROM {q.executions} e
                WHERE e.status<>'running' AND e.locked_until IS NULL AND e.finished_at<=?
                  AND NOT EXISTS(SELECT 1 FROM {q.schedules} s
                      WHERE s.id=e.schedule_id AND s.running_run_id=e.id)
                ORDER BY e.finished_at,e.id{q.collation} LIMIT ?"""
            + q.lock(skip=True),
            cutoff(policy.schedule_runs_ms),
            policy.limit,
        )
        history = await _delete(q, q.executions, rows)
    return CleanupResult(jobs, runs, history)
