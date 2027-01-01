"""Relational admissions, Run quota, claims, and fenced writes."""

from __future__ import annotations

from typing import Any

from .. import transitions as tx
from ..errors import fail, require
from ..models import (
    ACTIVE,
    MAX_TOKEN,
    Attempt,
    ClaimedJob,
    EnqueueOutcome,
    EnqueueRequest,
    Job,
    ResourceLimit,
    Run,
    RunItem,
    SubmitRunRequest,
    snapshot_json,
)
from . import configs, workers
from .session import Session

_ACTIVE_SQL = "status IN ('pending','retry_wait','running')"
_RUN_STATE = "status control_status running_items completed_items failed_items cancelled_items started_at finished_at updated_at"
_WINDOW = 64


async def admit(q: Session, request: EnqueueRequest) -> EnqueueOutcome:
    """DO NOTHING keeps the host transaction usable on constraint contention."""
    job = tx.pending(request, await q.now())
    for _ in range(4):
        if await q.insert([job], ignore=True):
            await q.wake()
            return EnqueueOutcome(job)
        if request.submission_id:
            rows = await q.records(
                Job,
                "WHERE queue=? AND submission_id=?",
                job.queue,
                request.submission_id,
            )
            require(bool(rows), "already_exists")
            return EnqueueOutcome(rows[0], True)
        require(bool(job.dedup_key), "already_exists")
        rows = await q.records(
            Job,
            "WHERE queue=? AND dedup_key=? AND " + _ACTIVE_SQL + q.lock(),
            job.queue,
            job.dedup_key,
        )
        if not rows:
            # The conflicting job just left the partial index.
            continue
        current = rows[0]
        promoted = tx.bump(current, request, await q.now())
        if promoted:
            await q.update(current, "priority run_at updated_at")
        return EnqueueOutcome(current, True, promoted)
    fail("already_exists")


async def batch(q: Session, requests: list[EnqueueRequest]) -> list[Job]:
    now = await q.now()
    jobs = [tx.pending(r, now) for r in requests]
    await q.insert(jobs)
    if jobs:
        await q.wake()
    return jobs


async def submit(
    q: Session,
    request: SubmitRunRequest,
    parent: str | None = None,
    kind: str | None = None,
    reason: str | None = None,
) -> Run:
    requests = request.prepare()
    now = await q.now()
    run = tx.new_run(request, now, parent, kind, reason)
    await q.insert([run])
    await q.insert([tx.pending(r, now, run.id) for r in requests])
    await q.wake()
    return run


async def child(q: Session, run_id: str, kind: str, reason: str | None) -> Run:
    require(reason is None or isinstance(reason, str))
    parent = await q.get(Run, run_id, lock=True)
    suffix = "WHERE run_id=?" + (" AND status='dead'" if kind == "failed" else "")
    rows = await q.records(Job, suffix + " ORDER BY id" + q.collation, run_id)
    require(bool(rows))
    require(all(r.max_attempts == rows[0].max_attempts for r in rows), tx.INVALID)
    req = SubmitRunRequest(
        parent.task_type,
        [RunItem.from_job(r) for r in rows],
        parent.queue,
        parent.run_concurrency,
        rows[0].max_attempts,
        parent.metadata_json,
    )
    return await submit(q, req, parent.id, kind, reason)


async def control(q: Session, run_id: str, target: str) -> Run:
    run = await q.get(Run, run_id, lock=True)
    require(run.finished_at is None and run.control_status != target, tx.INVALID)
    now = await q.now()
    run.control_status, run.updated_at = target, now
    if target == "cancelled":
        # The parent serializes member transitions; never overwrite a dead
        # or completed input. Preserve the original token on the lost Attempt.
        count = await q.execute(
            f"""UPDATE {q.jobs} SET status='cancelled',
                fencing_token=CASE WHEN fencing_token<? THEN fencing_token+1 ELSE fencing_token END,
                active_attempt_id=NULL, locked_by=NULL, locked_until=NULL, finished_at=?, updated_at=?
                WHERE run_id=? AND {_ACTIVE_SQL}""",
            MAX_TOKEN,
            q.stamp(now),
            q.stamp(now),
            run_id,
        )
        run.cancelled_items += count
        require(
            run.completed_items + run.failed_items + run.cancelled_items
            == run.total_items,
            tx.INVALID,
        )
        revoked = await q.execute(
            f"""UPDATE {q.attempts} SET status='lost', finished_at=?
            WHERE status='running' AND job_id IN
                (SELECT id FROM {q.jobs} WHERE run_id=? AND status='cancelled')""",
            q.stamp(now),
            run_id,
        )
        require(revoked == run.running_items, tx.INVALID)
        run.status, run.finished_at, run.running_items = "cancelled", now, 0
    await q.update(run, _RUN_STATE)
    return run


async def _parent(q: Session, run: Run | None, previous: str, job: Job) -> None:
    if run is not None:
        tx.update_run(run, previous, job.status, job.updated_at)
        await q.update(run, _RUN_STATE)


async def _pair(
    q: Session, identifier: str, parent: str | None, *, skip: bool = False
) -> tuple[Job, Run | None] | None:
    """The stable lock order is Run then Job then Attempt, including on rescue."""
    run = (
        await q.find(Run, parent, lock=True, skip=skip) if parent is not None else None
    )
    if parent is not None and run is None:
        return None
    job = await q.find(Job, identifier, lock=True, skip=skip)
    if job is None:
        return None
    require(job.run_id == parent, tx.INVALID)
    return job, run


async def _lookup(q: Session, identifier: str) -> tuple[Job, Run | None]:
    parent = await q.scalar(f"SELECT run_id FROM {q.jobs} WHERE id=?", identifier)
    pair = await _pair(q, identifier, parent)
    require(pair is not None, "not_found")
    return pair


async def _candidates(
    q: Session, queue: str, types: list[str] | None, cutoff: int, after: tuple | None
) -> list[tuple]:
    """Page by the complete priority key; locked heads must not hide later work."""
    stmt = f"""SELECT j.id,j.run_id,j.concurrency_key,j.priority,j.run_at FROM {q.jobs} j
        LEFT JOIN {q.resource_limits} rl ON rl.resource_key=j.concurrency_key
        WHERE j.queue=? AND j.status IN ('pending','retry_wait') AND j.run_at<=?
        AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM {q.runs} r
            WHERE r.id=j.run_id AND r.control_status='active' AND r.running_items<r.run_concurrency))
        AND (j.concurrency_key IS NULL OR rl.resource_key IS NULL OR (
            (rl.next_allowed_at IS NULL OR rl.next_allowed_at<=?)
            AND (rl.max_concurrency IS NULL OR (SELECT count(*) FROM {q.jobs} rj
                WHERE rj.concurrency_key=j.concurrency_key AND rj.status='running')<rl.max_concurrency)
        ))"""
    stamp_cutoff = q.stamp(cutoff)
    args: list[Any] = [queue, stamp_cutoff, stamp_cutoff]
    if types:
        stmt += " AND j.job_type IN (" + ",".join("?" for _ in types) + ")"
        args.extend(types)
    if after is not None:
        identifier, _, _, priority, due = after
        stmt += f""" AND (j.priority<? OR (j.priority=? AND
                  (j.run_at>? OR (j.run_at=? AND j.id{q.collation}>?))))"""
        args.extend((priority, priority, due, due, identifier))
    return await q.rows(
        stmt + f" ORDER BY j.priority DESC,j.run_at,j.id{q.collation} LIMIT ?",
        *args,
        _WINDOW,
    )


async def _lock_limit(
    q: Session,
    concurrency_key: str,
    locked_limits: dict[str, ResourceLimit | None],
    has_locks: bool,
) -> tuple[bool, ResourceLimit | None]:
    """Acquire ResourceLimit lock before Run/Job; return (acquired_or_absent, limit)."""
    if concurrency_key in locked_limits:
        return True, locked_limits[concurrency_key]
    if has_locks and q.pg:
        exists = await q.scalar(
            f"SELECT EXISTS(SELECT 1 FROM {q.resource_limits} WHERE resource_key=?)",
            concurrency_key,
        )
        if not exists:
            locked_limits[concurrency_key] = None
            return True, None
        rl = await workers.find_resource_limit(
            q, concurrency_key, lock=True, skip=True
        )
        if rl is None:
            return False, None
        locked_limits[concurrency_key] = rl
        return True, rl
    rl = await workers.find_resource_limit(q, concurrency_key, lock=True, skip=False)
    locked_limits[concurrency_key] = rl
    return True, rl


async def claim(
    q: Session,
    worker: str,
    queue: str,
    limit: int,
    lease_ms: int,
    types: list[str] | None,
) -> list[ClaimedJob]:
    if types is not None and not types:
        return []
    limit = await configs.clamp_global_limit(q, queue, limit)
    if limit <= 0:
        return []
    cutoff = await q.now()
    after = None
    out: list[ClaimedJob] = []
    locked_limits: dict[str, ResourceLimit | None] = {}
    while len(out) < limit:
        rows = await _candidates(q, queue, types, cutoff, after)
        for identifier, parent, concurrency_key, _, _ in rows:
            rl: ResourceLimit | None = None
            if concurrency_key is not None:
                has_locks = bool(
                    out or any(v is not None for v in locked_limits.values())
                )
                ok, rl = await _lock_limit(q, concurrency_key, locked_limits, has_locks)
                if not ok:
                    continue
                if rl is not None:
                    if rl.max_concurrency is not None:
                        running = await q.scalar(
                            f"SELECT count(*) FROM {q.jobs} WHERE concurrency_key=? AND status='running'",
                            concurrency_key,
                        )
                        if running >= rl.max_concurrency:
                            continue
                    if (
                        rl.min_interval_ms is not None
                        and rl.next_allowed_at is not None
                        and rl.next_allowed_at > await q.now()
                    ):
                        continue
            pair = await _pair(q, identifier, parent, skip=True)
            if pair is None:
                continue
            job, run = pair
            if job.concurrency_key != concurrency_key:
                continue
            if run and (
                run.control_status != "active"
                or run.running_items >= run.run_concurrency
            ):
                continue
            now = await q.now()
            if (
                rl is not None
                and rl.min_interval_ms is not None
                and rl.next_allowed_at is not None
                and rl.next_allowed_at > now
            ):
                continue
            previous = job.status
            if previous not in ("pending", "retry_wait") or job.run_at > min(
                now, cutoff
            ):
                continue
            attempt = tx.assign(job, worker, tx.deadline(now, lease_ms), now)
            await q.update(
                job,
                "status attempts fencing_token active_attempt_id locked_by locked_until phase started_at updated_at",
                " AND status=? AND run_at<=" + q.live,
                previous,
            )
            await q.insert([attempt])
            await _parent(q, run, previous, job)
            if rl is not None and rl.min_interval_ms is not None:
                rl.next_allowed_at = now + rl.min_interval_ms
                rl.updated_at = now
                await q.change(
                    f"UPDATE {q.resource_limits} SET next_allowed_at=?, updated_at=? WHERE resource_key=?",
                    q.stamp(rl.next_allowed_at),
                    q.stamp(now),
                    rl.resource_key,
                )
            out.append(ClaimedJob(job, attempt))
            if len(out) == limit:
                return out
        if len(rows) < _WINDOW:
            break
        after = rows[-1]
    return out


async def _attempt(q: Session, job: Job) -> Attempt | None:
    if job.status != "running":
        return None
    row = await q.find(Attempt, job.active_attempt_id, lock=True)
    require(
        row is not None
        and row.job_id == job.id
        and row.status == "running"
        and row.fencing_token == job.fencing_token,
        tx.STALE,
    )
    return row


def _owner_guard(q: Session) -> str:
    return (
        " AND status='running' AND active_attempt_id=? AND fencing_token=? AND locked_until>"
        + q.live
    )


async def heartbeat(
    q: Session,
    identifier: str,
    attempt_id: str,
    token: int,
    lease_ms: int,
    phase: str | None,
) -> None:
    require(phase is None or isinstance(phase, str))
    job, _ = await _lookup(q, identifier)
    attempt = await _attempt(q, job)
    now = await q.now()
    tx.check_owner(job, attempt_id, token, now)
    job.locked_until = max(job.locked_until, tx.deadline(now, lease_ms))
    job.updated_at = now
    if phase:
        job.phase = attempt.phase = phase
    await q.update(
        job,
        "locked_until updated_at phase",
        _owner_guard(q),
        attempt_id,
        token,
        mismatch=tx.STALE,
    )
    if phase:
        await q.update(
            attempt,
            "phase",
            " AND job_id=? AND fencing_token=? AND status='running'",
            identifier,
            token,
            mismatch=tx.STALE,
        )


async def _settle(
    q: Session,
    job: Job,
    run: Run | None,
    attempt: Attempt | None,
    now: int,
    outcome: str,
    *,
    attempt_id: str | None = None,
    token: int | None = None,
    result_json: Any = None,
    error_code: str | None = None,
    error_message: str | None = None,
    retry_at: int | None = None,
) -> Job:
    previous = job.status
    if outcome == "cancelled":
        require(previous in ACTIVE, tx.INVALID)
        tx.cancel(job, attempt, now)
        guard, args, mismatch = " AND status=?", [previous], tx.INVALID
    elif outcome == "lost":
        tx.finish(
            job,
            attempt,
            now,
            "lost",
            retry_at=now,
            error_code="lease_expired",
            error_message="worker lease expired",
        )
        guard, args, mismatch = (
            " AND status='running' AND locked_until<=" + q.live,
            [],
            tx.INVALID,
        )
    else:
        tx.check_owner(job, attempt_id, token, now)
        tx.finish(
            job,
            attempt,
            now,
            outcome,
            result_json=result_json,
            error_code=error_code,
            error_message=error_message,
            retry_at=retry_at,
        )
        guard, args, mismatch = _owner_guard(q), [attempt_id, token], tx.STALE
    # The row locks serialize competitors, not the passage of time. Recheck
    # the deadline on the actual write before releasing identity and quota.
    await q.update(
        job,
        "status fencing_token active_attempt_id locked_by locked_until run_at result_json "
        "last_error_code last_error_message updated_at finished_at",
        guard,
        *args,
        mismatch=mismatch,
    )
    if attempt:
        await q.update(
            attempt,
            "status result_json error_code error_message finished_at",
            " AND job_id=? AND fencing_token=? AND status='running'",
            job.id,
            attempt.fencing_token,
            mismatch=tx.STALE,
        )
    await _parent(q, run, previous, job)
    return job


async def finish(q: Session, identifier: str, outcome: str, **options: Any) -> Job:
    job, run = await _lookup(q, identifier)
    attempt = await _attempt(q, job)
    if outcome == "completed":
        options["result_json"] = snapshot_json(options.get("result_json"))
    require(
        all(
            options.get(k) is None or isinstance(options[k], str)
            for k in ("error_message", "error_code")
        )
    )
    return await _settle(q, job, run, attempt, await q.now(), outcome, **options)


async def retry_dead(q: Session, identifier: str) -> Job:
    job, run = await _lookup(q, identifier)
    require(
        job.status == "dead" and (not run or run.control_status != "cancelled"),
        tx.INVALID,
    )
    tx.retry_dead(job, await q.now())
    # The active-key partial index fences a conflicting DLQ replay.
    await q.update(
        job,
        "status attempts run_at result_json phase last_error_code last_error_message updated_at finished_at",
        " AND status='dead'",
    )
    await _parent(q, run, "dead", job)
    return job


async def rescue(q: Session) -> list[str]:
    cutoff = await q.now()
    rows = await q.rows(
        f"""SELECT id,run_id FROM {q.jobs} WHERE status='running'
        AND locked_until<=? ORDER BY locked_until LIMIT 256""",
        q.stamp(cutoff),
    )
    rescued = []
    for identifier, parent in sorted(rows, key=lambda r: (r[1] or "", r[0])):
        pair = await _pair(q, identifier, parent)
        if pair is None:
            continue
        job, run = pair
        if job.status != "running" or job.locked_until > cutoff:
            continue
        attempt = await _attempt(q, job)
        now = await q.now()
        if job.locked_until <= now:
            await _settle(q, job, run, attempt, now, "lost")
            rescued.append(identifier)
    return sorted(rescued)
