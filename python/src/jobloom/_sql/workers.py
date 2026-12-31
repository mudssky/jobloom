"""Relational worker registry and shared concurrency_key resource limits."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import MISSING
from typing import Any

from .. import transitions as tx
from ..calendar import MAX_MS
from ..errors import fail, require
from ..models import (
    ResourceLimit,
    Worker,
    WorkerFilter,
    WorkerStatus,
    check_int,
    check_resource_limit,
    check_worker_list,
    normalize_worker_filter,
    normalize_worker_status,
    snapshot_json,
    valid_id,
    valid_text,
)
from .session import Session

_WORKER_COLS = (
    "worker_id,service_name,queues_json,job_types_json,concurrency,"
    "metadata_json,status,started_at,last_heartbeat_at,expires_at,updated_at"
)
_LIMIT_COLS = "resource_key,max_concurrency,min_interval_ms,next_allowed_at,updated_at"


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
    require(isinstance(queues, list) and all(isinstance(v, str) for v in queues), tx.INVALID)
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


def _decode_limit(q: Session, row: tuple[Any, ...]) -> ResourceLimit:
    resource_key, max_concurrency, min_interval_ms, next_allowed_at, updated_at = row
    return ResourceLimit(
        resource_key=resource_key,
        max_concurrency=max_concurrency,
        min_interval_ms=min_interval_ms,
        next_allowed_at=q.decode("next_allowed_at", next_allowed_at),
        updated_at=q.decode("updated_at", updated_at),
    )


async def upsert_worker(
    q: Session,
    worker_id: str,
    service_name: str,
    queues: Sequence[str],
    job_types: Sequence[str],
    concurrency: int,
    metadata_json: Any,
    status: str | WorkerStatus,
    ttl_ms: int,
) -> Worker:
    require(valid_id(worker_id) and valid_text(service_name))
    q_list = check_worker_list(queues, maximum=64)
    t_list = check_worker_list(job_types, maximum=1024)
    check_int(concurrency, 1, 4096)
    st = normalize_worker_status(status)
    check_int(ttl_ms, 1, MAX_MS)
    meta = snapshot_json(metadata_json) if metadata_json is not None else None
    now = await q.now()
    expires_at = now if st == "offline" else tx.deadline(now, ttl_ms)
    await q.change(
        f"""INSERT INTO {q.workers} ({_WORKER_COLS})
        VALUES (?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(worker_id) DO UPDATE SET
            service_name=excluded.service_name,
            queues_json=excluded.queues_json,
            job_types_json=excluded.job_types_json,
            concurrency=excluded.concurrency,
            metadata_json=excluded.metadata_json,
            status=excluded.status,
            last_heartbeat_at=excluded.last_heartbeat_at,
            expires_at=excluded.expires_at,
            updated_at=excluded.updated_at""",
        worker_id,
        service_name,
        q.encode("queues_json", q_list),
        q.encode("job_types_json", t_list),
        concurrency,
        q.encode("metadata_json", meta),
        st,
        q.stamp(now),
        q.stamp(now),
        q.stamp(expires_at),
        q.stamp(now),
    )
    rows = await q.rows(
        f"SELECT {_WORKER_COLS} FROM {q.workers} WHERE worker_id=?", worker_id
    )
    require(bool(rows), tx.INVALID)
    return _decode_worker(q, rows[0])


async def heartbeat_worker(
    q: Session,
    worker_id: str,
    status: str | WorkerStatus | None,
    ttl_ms: int,
    queues: Sequence[str] | None,
    job_types: Sequence[str] | None,
    concurrency: int | None,
    metadata_json: Any,
) -> Worker:
    require(valid_id(worker_id))
    st = normalize_worker_status(status) if status is not None else None
    check_int(ttl_ms, 1, MAX_MS)
    q_list = check_worker_list(queues, maximum=64) if queues is not None else None
    t_list = (
        check_worker_list(job_types, maximum=1024) if job_types is not None else None
    )
    if concurrency is not None:
        check_int(concurrency, 1, 4096)
    meta = (
        MISSING
        if metadata_json is MISSING
        else (snapshot_json(metadata_json) if metadata_json is not None else None)
    )
    rows = await q.rows(
        f"SELECT {_WORKER_COLS} FROM {q.workers} WHERE worker_id=?" + q.lock(),
        worker_id,
    )
    if not rows:
        fail("not_found")
    worker = _decode_worker(q, rows[0])
    now = await q.now()
    if st is not None:
        worker.status = st
    if q_list is not None:
        worker.queues = q_list
    if t_list is not None:
        worker.job_types = t_list
    if concurrency is not None:
        worker.concurrency = concurrency
    if meta is not MISSING:
        worker.metadata_json = meta
    worker.last_heartbeat_at = now
    worker.expires_at = (
        now if worker.status == "offline" else tx.deadline(now, ttl_ms)
    )
    worker.updated_at = now
    await q.change(
        f"""UPDATE {q.workers} SET
            queues_json=?, job_types_json=?, concurrency=?, metadata_json=?,
            status=?, last_heartbeat_at=?, expires_at=?, updated_at=?
        WHERE worker_id=?""",
        q.encode("queues_json", worker.queues),
        q.encode("job_types_json", worker.job_types),
        worker.concurrency,
        q.encode("metadata_json", worker.metadata_json),
        worker.status,
        q.stamp(worker.last_heartbeat_at),
        q.stamp(worker.expires_at),
        q.stamp(worker.updated_at),
        worker.worker_id,
    )
    return worker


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
    skip: bool = False,
) -> ResourceLimit | None:
    suffix = "WHERE resource_key=?" + (q.lock(skip) if lock else "")
    rows = await q.rows(
        f"SELECT {_LIMIT_COLS} FROM {q.resource_limits} {suffix}", resource_key
    )
    return _decode_limit(q, rows[0]) if rows else None


async def set_resource_limit(
    q: Session,
    resource_key: str,
    max_concurrency: int | None,
    min_interval_ms: int | None,
) -> ResourceLimit:
    rk, mc, mi = check_resource_limit(resource_key, max_concurrency, min_interval_ms)
    now = await q.now()
    await q.change(
        f"""INSERT INTO {q.resource_limits} ({_LIMIT_COLS})
        VALUES (?,?,?,NULL,?)
        ON CONFLICT(resource_key) DO UPDATE SET
            max_concurrency=excluded.max_concurrency,
            min_interval_ms=excluded.min_interval_ms,
            updated_at=excluded.updated_at""",
        rk,
        mc,
        mi,
        q.stamp(now),
    )
    row = await find_resource_limit(q, rk)
    require(row is not None, tx.INVALID)
    return row


async def delete_resource_limit(q: Session, resource_key: str) -> bool:
    require(valid_text(resource_key))
    changed = await q.execute(
        f"DELETE FROM {q.resource_limits} WHERE resource_key=?", resource_key
    )
    return changed == 1


async def get_resource_limit(q: Session, resource_key: str) -> ResourceLimit | None:
    require(valid_text(resource_key))
    return await find_resource_limit(q, resource_key)


async def list_resource_limits(q: Session) -> list[ResourceLimit]:
    rows = await q.rows(
        f"SELECT {_LIMIT_COLS} FROM {q.resource_limits} ORDER BY resource_key{q.collation}"
    )
    return [_decode_limit(q, r) for r in rows]
