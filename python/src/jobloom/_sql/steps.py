"""Short, independent checkpoint transactions on the Job's original authority."""

from __future__ import annotations

from ..calendar import instant
from ..errors import require
from ..models import MAX_TOKEN
from ..steps import (
    MAX_STEPS,
    MAX_TOTAL,
    JobStep,
    JobSteps,
    decode_step,
    validate_timeline,
)
from ..transitions import INVALID, STALE
from .session import Session


async def _lookup(
    q: Session, job: str, attempt: str, token: int, key: str
) -> tuple[int, int, tuple | None]:
    # All writers, including cleanup, serialize on the Job. A statement
    # that waited for this lock cannot supply a fresh READ COMMITTED count.
    await q.scalar(f"SELECT id FROM {q.jobs} WHERE id=?{q.lock()}", job)
    require(type(token) is int and 0 < token <= MAX_TOKEN, STALE)
    proof = await q.rows(
        f"""SELECT a.attempt_no,j.locked_until,a.execution_deadline FROM {q.jobs} j
            JOIN {q.attempts} a ON a.id=j.active_attempt_id AND a.job_id=j.id
            AND a.fencing_token=j.fencing_token WHERE j.id=? AND a.id=? AND j.fencing_token=?
            AND j.status='running' AND a.status='running'{q.lock()}""",
        job,
        attempt,
        token,
    )
    require(bool(proof), STALE)
    number, lease, cutoff = proof[0]
    expires = instant(lease)
    if cutoff is not None:
        expires = min(expires, instant(cutoff))
    rows = await q.rows(
        f"""SELECT result_json,label,committed_attempt,reused_attempt FROM {q.steps}
            WHERE job_id=? AND step_key=?{q.lock()}""",
        job,
        key,
    )
    require(await q.now() < expires, STALE)
    return number, expires, rows[0] if rows else None


async def load(q: Session, job: str, attempt: str, token: int, key: str) -> str | None:
    number, expires, row = await _lookup(q, job, attempt, token, key)
    if row is None:
        return None
    text, _, committed, reused = row
    decode_step(text)
    previous = reused or committed
    require(number >= previous, INVALID)
    if number > previous:
        await q.change(
            f"""UPDATE {q.steps} SET reused_attempt=?,reused_at={q.live}
                WHERE job_id=? AND step_key=? AND {q.live}<?""",
            number,
            job,
            key,
            q.stamp(expires),
            mismatch=STALE,
        )
        # The statement itself can wait after evaluating its clock predicate.
        require(await q.now() < expires, STALE)
    return text


async def commit(
    q: Session,
    job: str,
    attempt: str,
    token: int,
    key: str,
    text: str,
    size: int,
    label: str | None,
) -> None:
    number, expires, row = await _lookup(q, job, attempt, token, key)
    if row is not None:
        require(row[:2] == (text, label), INVALID)
        return
    ((count, used),) = await q.rows(
        f"SELECT count(*),coalesce(sum(size_bytes),0) FROM {q.steps} WHERE job_id=?",
        job,
    )
    require(count < MAX_STEPS and used + size <= MAX_TOTAL, INVALID)
    # Use store time in the mutation itself, not transaction start time.
    await q.change(
        f"""INSERT INTO {q.steps} (job_id,step_key,ordinal,label,result_json,size_bytes,
            committed_attempt,committed_at) SELECT ?,?,?,?,?,?,?,{q.live} WHERE {q.live}<?""",
        job,
        key,
        count + 1,
        label,
        text,
        size,
        number,
        q.stamp(expires),
        mismatch=STALE,
    )
    require(await q.now() < expires, STALE)


async def timeline(q: Session, job: str) -> JobSteps:
    rows = await q.rows(
        f"""SELECT s.ordinal,s.size_bytes,s.committed_attempt,s.committed_at,s.label,
            s.reused_attempt,s.reused_at FROM {q.jobs} j LEFT JOIN {q.steps} s ON j.id=s.job_id
            WHERE j.id=? ORDER BY s.ordinal""",
        job,
    )
    metadata = [
        JobStep(
            pos,
            size,
            attempt,
            instant(at),
            label,
            reused,
            instant(hit) if hit is not None else None,
        )
        for pos, size, attempt, at, label, reused, hit in rows
        if pos is not None
    ]
    return validate_timeline(JobSteps(job, bool(rows), metadata), job)
