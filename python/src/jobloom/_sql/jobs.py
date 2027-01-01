"""Relational admissions, Run quota, claims, and fenced writes."""

from __future__ import annotations

from typing import Any

from .. import transitions as tx
from ..dispatch import FINISH_LIMIT, RunFinish, compatible
from ..errors import fail, require
from ..governance import QueuePauseState, check_binding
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
    check_int,
    new_id,
    snapshot_json,
    valid_text,
)
from . import configs
from .session import Session

_ACTIVE_SQL = "status IN ('pending','retry_wait','running')"
_RUN_STATE = "status control_status running_items completed_items failed_items cancelled_items started_at finished_at updated_at terminal_generation"


async def admit(
    q: Session, request: EnqueueRequest, *, dispatch_at: int | None = None
) -> EnqueueOutcome:
    """DO NOTHING keeps the host transaction usable on constraint contention."""
    now = await q.now() if dispatch_at is None else dispatch_at
    if request.submission_id and request.expires_at is not None:
        # A duplicate receipt still resolves even after its original start window.
        matched = await q.records(
            Job,
            "WHERE queue=? AND submission_id=?",
            request.queue,
            request.submission_id,
        )
        if matched:
            return EnqueueOutcome(matched[0], True)
    tx.validate_start(request, now)
    job = tx.pending(request, now)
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
        if dispatch_at is not None:
            compatible(current, request, await q.now())
            return EnqueueOutcome(current, True)
        promoted = tx.bump(current, request, await q.now())
        if promoted:
            await q.update(current, "priority run_at updated_at")
        return EnqueueOutcome(current, True, promoted)
    fail("already_exists")


async def batch(q: Session, requests: list[EnqueueRequest]) -> list[Job]:
    now = await q.now()
    for request in requests:
        tx.validate_start(request, now)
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
    for r in requests:
        tx.validate_start(r, now, clone=parent is not None)
    run = tx.new_run(request, now, parent, kind, reason)
    await q.validate_target(run.on_finish_json)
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
        await _finish(q, tx.seal_run(run))
    await q.update(run, _RUN_STATE)
    await q.wake()
    return run


async def _finish(q: Session, plan: tuple[RunFinish, Job | None] | None) -> None:
    """The source row is already locked. A failed insert must abort settlement."""
    if plan is None:
        return
    row, job = plan
    if job:
        await q.insert([job])
        await q.wake()
    await q.change(
        f"""INSERT INTO {q.finishes}
            (run_id,terminal_generation,status,total_items,completed_items,failed_items,cancelled_items,finished_at,job_id)
            VALUES (?,?,?,?,?,?,?,?,?)""",
        row.run_id,
        row.terminal_generation,
        row.status,
        row.total_items,
        row.completed_items,
        row.failed_items,
        row.cancelled_items,
        q.stamp(row.finished_at),
        row.job_id,
    )
    if row.terminal_generation > FINISH_LIMIT:
        await q.execute(
            f"DELETE FROM {q.finishes} WHERE run_id=? AND terminal_generation<=?",
            row.run_id,
            row.terminal_generation - FINISH_LIMIT,
        )


async def _parent(q: Session, run: Run | None, previous: str, job: Job) -> None:
    if run is not None:
        await _finish(q, tx.update_run(run, previous, job.status, job.updated_at))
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


async def set_pause(q: Session, state: QueuePauseState) -> QueuePauseState:
    await q.scope_lock(q.pauses, state.queue)
    if state.paused:
        await q.execute(
            f"""INSERT INTO {q.pauses}(id,queue,job_type,paused_at)
                VALUES (?,?,?,?) ON CONFLICT DO NOTHING""",
            new_id("pause"),
            state.queue,
            state.job_type,
            q.stamp(await q.now()),
        )
    elif state.job_type is None:
        await q.execute(
            f"DELETE FROM {q.pauses} WHERE queue=? AND job_type IS NULL", state.queue
        )
    else:
        await q.execute(
            f"DELETE FROM {q.pauses} WHERE queue=? AND job_type=?",
            state.queue,
            state.job_type,
        )
    await q.wake()
    return state


async def bound_job(q: Session, queue: str, key: str) -> Job | None:
    require(valid_text(queue) and valid_text(key))
    rows = await q.records(
        Job, "WHERE queue=? AND dedup_key=? AND " + _ACTIVE_SQL, queue, key
    )
    return rows[0] if rows else None


async def cancel_bound(
    q: Session, queue: str, key: str, expected: str, token: int
) -> Job:
    check_binding(queue, key, expected, token)
    original = await bound_job(q, queue, key)
    require(original is not None, "not_found")
    require(original.id == expected, tx.INVALID)
    pair = await _pair(q, expected, original.run_id)
    if pair is None or pair[0].status not in ACTIVE:
        # Never resolve a new target for cancellation. Only distinguish a key
        # that disappeared from one that was reassigned while taking the lock.
        fail(tx.INVALID if await bound_job(q, queue, key) else "not_found")
    job, run = pair
    require(
        (job.queue, job.dedup_key, job.fencing_token) == (queue, key, token), tx.INVALID
    )
    attempt = await _attempt(q, job)
    return await _settle(q, job, run, attempt, await q.now(), "cancelled")


async def _candidates(
    q: Session,
    queue: str,
    types: list[str] | None,
    cutoff: int,
    size: int,
    *,
    stream: str | None = None,
    exclude: set[str] | None = None,
) -> list[tuple]:
    """One ordered discovery window. An empty stream name denotes unkeyed Jobs."""
    stmt = f"""SELECT j.id,j.run_id,j.concurrency_key,j.priority,j.run_at FROM {q.jobs} j
        WHERE j.queue=? AND j.status IN ('pending','retry_wait') AND j.run_at<=?
        AND (j.expires_at IS NULL OR j.expires_at>?)
        AND NOT EXISTS (SELECT 1 FROM {q.pauses} p WHERE p.queue=j.queue AND p.job_type=j.job_type)
        AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM {q.runs} r
            WHERE r.id=j.run_id AND r.control_status='active' AND r.running_items<r.run_concurrency))"""
    args: list[Any] = [queue, q.stamp(cutoff), q.stamp(cutoff)]
    if types:
        stmt += " AND j.job_type IN (" + ",".join("?" for _ in types) + ")"
        args.extend(types)
    if stream == "":
        stmt += " AND j.concurrency_key IS NULL"
    elif stream is not None:
        stmt += f" AND j.concurrency_key{q.collation}=?"
        args.append(stream)
    if exclude:
        marks = ",".join("?" for _ in exclude)
        stmt += (
            f" AND (j.concurrency_key IS NULL OR "
            f"j.concurrency_key{q.collation} NOT IN ({marks}))"
        )
        args.extend(sorted(exclude))
    return await q.rows(
        stmt + f" ORDER BY j.priority DESC,j.run_at,j.id{q.collation} LIMIT ?",
        *args,
        size,
    )


async def _other_heads(
    q: Session, queue: str, types: list[str] | None, cutoff: int, blocked: set[str]
) -> list[tuple]:
    """Discover only. Re-prove every excluded stream under the resource locks."""
    marks = ",".join("?" for _ in blocked)
    configured = await q.scalar(
        f"SELECT count(*) FROM {q.resource_limits} WHERE resource_key IN ({marks})",
        *sorted(blocked),
    )
    if configured != len(blocked):
        return []
    streams = [""]
    heads = []
    for _ in range(24):
        keys = await q.rows(
            f"""SELECT concurrency_key FROM {q.jobs} WHERE queue=?
                AND status IN ('pending','retry_wait') AND concurrency_key{q.collation}>?
                ORDER BY concurrency_key{q.collation} LIMIT 1""",
            queue,
            streams[-1],
        )
        if not keys:
            # Complete inventory: one indexed seek per alternative stream.
            for key in streams:
                if key not in blocked:
                    heads.extend(
                        await _candidates(q, queue, types, cutoff, 1, stream=key)
                    )
            return sorted(heads, key=lambda r: (-r[3], r[4], r[0]))
        streams.append(keys[0][0])
    # Many keys: re-seek the live ordered index. A remembered position
    # could skip a newly due or resumed job even with an unchanged head.
    # A second seek covers a long A block followed by a long B block.
    exclude = set(blocked)
    for _ in range(2):
        rows = await _candidates(q, queue, types, cutoff, 1, exclude=exclude)
        if not rows:
            break
        heads.append(rows[0])
        key = rows[0][2]
        if not key:
            break
        exclude.add(key)
    return heads


async def _lock_limits(
    q: Session, rows: list[tuple]
) -> dict[str, tuple[ResourceLimit, int]]:
    """Lock all resources before any Run/Job, in UTF-8 order rather than priority order."""
    keys = sorted({r[2] for r in rows if r[2] is not None})
    if not keys:
        return {}
    # Keep query count independent of the number of keys in a page. In
    # particular, an unconfigured key still needs the absent-row lock.
    await q.scope_lock(q.resource_limits, keys, shared=True)
    marks = ",".join("?" for _ in keys)
    limits = await q.records(
        ResourceLimit,
        f"WHERE resource_key IN ({marks}) ORDER BY resource_key{q.collation}"
        + q.lock(),
        *keys,
    )
    counted = [
        limit.resource_key for limit in limits if limit.max_concurrency is not None
    ]
    counts = {}
    if counted:
        # A distinct statement observes reservations committed during lock acquisition.
        slots = ",".join("?" for _ in counted)
        counts = dict(
            await q.rows(
                f"""SELECT concurrency_key,count(*) FROM {q.jobs}
                WHERE status='running' AND concurrency_key IN ({slots}) GROUP BY concurrency_key""",
                *counted,
            )
        )
    return {rl.resource_key: (rl, counts.get(rl.resource_key, 0)) for rl in limits}


def _closed_guard(q: Session, excluded: set[str]) -> str:
    # An owner completing on another PG connection does not take the
    # resource lock. Recheck capacity and both deadlines in the very
    # statement that would reserve an alternate, without acquiring locks.
    marks = ",".join("?" for _ in excluded)
    return f""" AND (SELECT count(*) FROM {q.resource_limits} g
        WHERE g.resource_key IN ({marks}) AND
          (g.cooldown_until>{q.live} OR g.next_allowed_at>{q.live}
           OR (g.max_concurrency IS NOT NULL AND g.max_concurrency<=(
                SELECT count(*) FROM {q.jobs} live
                WHERE live.status='running' AND live.concurrency_key=g.resource_key))))=?"""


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
    # This shared lock also protects the absence of a pause for a type not
    # yet in the queue. Both scopes serialize on the same queue identity.
    await q.scope_lock(q.pauses, queue, shared=True)
    if await q.rows(
        f"SELECT 1 FROM {q.pauses} WHERE queue=? AND job_type IS NULL", queue
    ):
        return []
    cutoff = await q.now()
    budget = min(4096, max(limit * 16, 256))
    size = budget // 2
    rows = await _candidates(q, queue, types, cutoff, size)
    if not rows:
        return []
    prefix = len(rows)
    excluded = {r[2] for r in rows}
    if prefix == size and None not in excluded and len(excluded) <= 16:
        rows += await _other_heads(q, queue, types, cutoff, excluded)
    limits = await _lock_limits(q, rows)
    out: list[ClaimedJob] = []
    checked_at = await q.now()

    def still_closed(now: int) -> bool:
        return all(
            k in limits and not limits[k][0].allows_start(now, limits[k][1])
            for k in excluded
        )

    tried_head = False
    for i, (identifier, parent, ck, priority, run_at) in enumerate(rows):
        if tried_head:
            break
        alternate = i >= prefix
        if alternate:
            checked_at = await q.now()
            if out or not still_closed(checked_at):
                break
        rl, count = limits.get(ck, (None, 0))
        if rl and not rl.allows_start(checked_at, count):
            if alternate:
                excluded.add(ck)
            continue
        # We only know one head of each alternate stream. A raced or
        # locked row can have an unseen higher-priority successor.
        tried_head = alternate
        pair = await _pair(q, identifier, parent, skip=True)
        if pair is None:
            continue
        job, run = pair
        if (
            job.concurrency_key != ck
            or job.queue != queue
            or job.priority != priority
            or q.stamp(job.run_at) != run_at
            or (types and job.job_type not in types)
        ):
            continue
        if run and (
            run.control_status != "active" or run.running_items >= run.run_concurrency
        ):
            continue
        now = await q.now()
        if alternate and not still_closed(now):
            break
        if rl and not rl.allows_start(now, count):
            continue
        previous = job.status
        if (
            previous not in ("pending", "retry_wait")
            or job.run_at > min(now, cutoff)
            or tx.expired(job, now)
        ):
            continue
        attempt = tx.assign(job, worker, tx.deadline(now, lease_ms), now)
        guard = f" AND status=? AND run_at<={q.live} AND (expires_at IS NULL OR expires_at>{q.live})"
        params = [previous]
        if alternate:
            guard += _closed_guard(q, excluded)
            params.extend((*sorted(excluded), len(excluded)))
        if not await q.update(
            job,
            "status attempts fencing_token active_attempt_id locked_by locked_until phase started_at updated_at",
            guard,
            *params,
            mismatch=None,
        ):
            # Time passed between sampling and writing. Do not publish the
            # provisional Attempt or abort unrelated reservations in this batch.
            continue
        await q.insert([attempt])
        await _parent(q, run, previous, job)
        if rl is not None:
            limits[ck] = (rl, count + 1)
            if rl.min_interval_ms:
                rl.next_allowed_at = tx.deadline(now, rl.min_interval_ms)
                await q.change(
                    f"UPDATE {q.resource_limits} SET next_allowed_at=?, updated_at=? WHERE resource_key=?",
                    q.stamp(rl.next_allowed_at),
                    q.stamp(now),
                    ck,
                )
        out.append(ClaimedJob(job, attempt))
        if len(out) == limit or i >= prefix:
            break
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
    tx.renew(job, attempt, now, lease_ms)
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
    if outcome == "cancelled":
        await q.wake()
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


async def retry_dead(q: Session, identifier: str, expected: int | None) -> Job:
    job, run = await _lookup(q, identifier)
    require(
        job.status == "dead"
        and (
            not run
            or (
                run.control_status != "cancelled"
                and run.terminal_generation < MAX_TOKEN
            )
        ),
        tx.INVALID,
    )
    now = await q.now()
    tx.check_retry(job, now, expected)
    tx.retry_dead(job, now)
    # The active-key partial index fences a conflicting DLQ replay.
    await q.update(
        job,
        "status attempts run_at result_json phase last_error_code last_error_message updated_at finished_at",
        " AND status='dead'",
    )
    await _parent(q, run, "dead", job)
    await q.wake()
    return job


async def expire(q: Session, limit: int) -> int:
    """Discovery is bounded and ordered. Re-lock Run then Job and recheck time."""
    check_int(limit, maximum=64)
    rows = await q.rows(
        f"""SELECT id,run_id FROM {q.jobs} WHERE expires_at IS NOT NULL AND expires_at<=?
            AND status IN ('pending','retry_wait') ORDER BY expires_at,id{q.collation} LIMIT ?""",
        q.stamp(await q.now()),
        limit,
    )
    count = 0
    for identifier, parent in rows:
        pair = await _pair(q, identifier, parent, skip=True)
        if pair is None:
            continue
        job, run = pair
        now, previous = await q.now(), job.status
        if previous not in ("pending", "retry_wait") or not tx.expired(job, now):
            continue
        tx.expire(job, now)
        await q.update(
            job,
            "status finished_at updated_at last_error_code last_error_message",
            " AND status=? AND expires_at<=" + q.live,
            previous,
        )
        await _parent(q, run, previous, job)
        count += 1
    if count:
        await q.wake()
    return count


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
