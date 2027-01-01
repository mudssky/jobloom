"""Relational worker registry and shared concurrency_key resource limits."""

from __future__ import annotations

from typing import Any

from .. import transitions as tx
from ..errors import require
from ..models import (
    MAX_DURATION_MS,
    ResourceLimit,
    Worker,
    WorkerFilter,
    WorkerStatus,
    check_int,
    check_resource_limit,
    normalize_worker_filter,
    valid_id,
    valid_text,
)
from ..presence import worker_snapshot
from .session import Session

_WORKER_COLS = (
    "worker_id,service_name,queues_json,job_types_json,concurrency,"
    "metadata_json,status,started_at,last_heartbeat_at,expires_at,updated_at"
)
_LIMIT_COLS = "resource_key,max_concurrency,min_interval_ms,next_allowed_at,cooldown_until,updated_at"


def _decode_worker(q: Session, row: tuple[Any, ...]) -> Worker:
    (
        worker_id,
        service_name,
        queues_raw,
        job_types_raw,
        concurrency,
        meta_raw,
        status,
        started_at,
        last_heartbeat_at,
        expires_at,
        updated_at,
    ) = row
    queues = q.decode("queues_json", queues_raw)
    job_types = q.decode("job_types_json", job_types_raw)
    require(
        isinstance(queues, list) and all(isinstance(v, str) for v in queues), tx.INVALID
    )
    require(
        isinstance(job_types, list) and all(isinstance(v, str) for v in job_types),
        tx.INVALID,
    )
    return Worker(
        worker_id=worker_id,
        service_name=service_name,
        queues=queues,
        job_types=job_types,
        concurrency=concurrency,
        metadata_json=q.decode("metadata_json", meta_raw),
        status=status,
        started_at=q.decode("started_at", started_at),
        last_heartbeat_at=q.decode("last_heartbeat_at", last_heartbeat_at),
        expires_at=q.decode("expires_at", expires_at),
        updated_at=q.decode("updated_at", updated_at),
    )


async def save_worker(
    q: Session, worker_id: str, ttl_ms: int, values: dict[str, Any], heartbeat: bool
) -> Worker:
    """Lock the existing registration for a patch; never upsert a lost heartbeat."""
    old = None
    if heartbeat:
        rows = await q.rows(
            f"SELECT {_WORKER_COLS} FROM {q.workers} WHERE worker_id=?" + q.lock(),
            worker_id,
        )
        require(bool(rows), "not_found")
        old = _decode_worker(q, rows[0])
    now = await q.now()
    w = worker_snapshot(worker_id, ttl_ms, values, now, old)
    capabilities = (
        q.encode("queues_json", w.queues),
        q.encode("job_types_json", w.job_types),
        w.concurrency,
        q.encode("metadata_json", w.metadata_json),
        w.status,
    )
    timestamps = (q.stamp(now), q.stamp(w.expires_at), q.stamp(now))
    if heartbeat:
        await q.change(
            f"""UPDATE {q.workers} SET queues_json=?,job_types_json=?,concurrency=?,
                metadata_json=?,status=?,last_heartbeat_at=?,expires_at=?,updated_at=?
                WHERE worker_id=?""",
            *capabilities,
            *timestamps,
            worker_id,
        )
        return w
    await q.change(
        f"""INSERT INTO {q.workers} ({_WORKER_COLS})
        VALUES (?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(worker_id) DO UPDATE SET
            service_name=excluded.service_name, queues_json=excluded.queues_json,
            job_types_json=excluded.job_types_json, concurrency=excluded.concurrency,
            metadata_json=excluded.metadata_json, status=excluded.status,
            last_heartbeat_at=excluded.last_heartbeat_at, expires_at=excluded.expires_at,
            updated_at=excluded.updated_at""",
        worker_id,
        w.service_name,
        *capabilities,
        q.stamp(now),
        *timestamps,
    )
    rows = await q.rows(
        f"SELECT {_WORKER_COLS} FROM {q.workers} WHERE worker_id=?", worker_id
    )
    require(bool(rows), tx.INVALID)
    return _decode_worker(q, rows[0])


async def deregister_worker(q: Session, worker_id: str) -> bool:
    require(valid_id(worker_id))
    now = await q.now()
    changed = await q.execute(
        f"UPDATE {q.workers} SET status='offline', expires_at=?, updated_at=? WHERE worker_id=?",
        q.stamp(now),
        q.stamp(now),
        worker_id,
    )
    return changed == 1


async def list_workers(
    q: Session,
    flt: WorkerFilter | None = None,
    *,
    status: str | WorkerStatus | None = None,
    queue: str | None = None,
    job_type: str | None = None,
) -> list[Worker]:
    st, qf, tf = normalize_worker_filter(
        flt, status=status, queue=queue, job_type=job_type
    )
    now = await q.now()
    rows = await q.rows(
        f"SELECT {_WORKER_COLS} FROM {q.workers} ORDER BY worker_id{q.collation}"
    )
    out: list[Worker] = []
    for raw in rows:
        w = _decode_worker(q, raw)
        if w.status != "offline" and w.expires_at <= now:
            w.status = "offline"
        if (
            (st is None or w.status == st)
            and (qf is None or qf in w.queues)
            and (tf is None or tf in w.job_types)
        ):
            out.append(w)
    return out


async def find_resource_limit(
    q: Session,
    resource_key: str,
    *,
    lock: bool = False,
) -> ResourceLimit | None:
    suffix = "WHERE resource_key=?" + (q.lock() if lock else "")
    rows = await q.records(ResourceLimit, suffix, resource_key)
    return rows[0] if rows else None


async def set_resource_limit(
    q: Session,
    resource_key: str,
    max_concurrency: int | None,
    min_interval_ms: int | None,
) -> ResourceLimit:
    rk, mc, mi = check_resource_limit(resource_key, max_concurrency, min_interval_ms)
    await q.scope_lock(q.resource_limits, rk)
    now = await q.now()
    await q.change(
        f"""INSERT INTO {q.resource_limits} ({_LIMIT_COLS})
        VALUES (?,?,?,NULL,NULL,?)
        ON CONFLICT(resource_key) DO UPDATE SET
            max_concurrency=excluded.max_concurrency,
            min_interval_ms=excluded.min_interval_ms,
            next_allowed_at=CASE WHEN excluded.min_interval_ms>0
                THEN {q.resource_limits}.next_allowed_at ELSE NULL END,
            updated_at=excluded.updated_at""",
        rk,
        mc,
        mi,
        q.stamp(now),
    )
    row = await find_resource_limit(q, rk)
    require(row is not None, tx.INVALID)
    return row


async def cooldown_resource(q: Session, resource_key: str, delay_ms: int) -> int:
    require(valid_text(resource_key))
    check_int(delay_ms, maximum=MAX_DURATION_MS)
    await q.scope_lock(q.resource_limits, resource_key)
    rl = await find_resource_limit(q, resource_key, lock=True)
    now = await q.now()
    until = tx.deadline(now, delay_ms)
    require(rl is not None, "not_found")
    if rl.cooldown_until is not None and rl.cooldown_until >= until:
        return rl.cooldown_until
    await q.change(
        f"UPDATE {q.resource_limits} SET cooldown_until=?,updated_at=? WHERE resource_key=?",
        q.stamp(until),
        q.stamp(now),
        resource_key,
    )
    return until


async def delete_resource_limit(q: Session, resource_key: str) -> bool:
    require(valid_text(resource_key))
    await q.scope_lock(q.resource_limits, resource_key)
    rl = await find_resource_limit(q, resource_key, lock=True)
    if rl is None:
        return False
    require((rl.cooldown_until or 0) <= await q.now(), tx.INVALID)
    changed = await q.execute(
        f"DELETE FROM {q.resource_limits} WHERE resource_key=?", resource_key
    )
    return changed == 1


async def get_resource_limit(q: Session, resource_key: str) -> ResourceLimit | None:
    require(valid_text(resource_key))
    return await find_resource_limit(q, resource_key)


async def list_resource_limits(q: Session) -> list[ResourceLimit]:
    return await q.records(ResourceLimit, f"ORDER BY resource_key{q.collation}")
