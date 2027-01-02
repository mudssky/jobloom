"""One validation boundary for Worker replacement and partial heartbeat updates."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import MISSING, replace
from typing import Any

from .calendar import MAX_MS, instant
from .errors import require
from .models import (
    Worker,
    WorkerStatus,
    check_int,
    check_worker_list,
    normalize_worker_status,
    snapshot_json,
    valid_id,
    valid_text,
)


def worker_snapshot(
    worker_id: str,
    ttl_ms: int,
    values: dict[str, Any],
    now: int,
    previous: Worker | None,
) -> Worker:
    """Construct a new snapshot before replacing the old row, even on overflow."""
    status = values["status"] if "status" in values else previous.status
    times = dict(
        last_heartbeat_at=now,
        updated_at=now,
        expires_at=now if status == "offline" else instant(now + ttl_ms),
    )
    if previous is not None:
        return replace(previous, **values, **times)
    return Worker(worker_id=worker_id, started_at=now, **values, **times)


def project_workers(
    snapshots: Iterable[Worker],
    now: int,
    filters: tuple[str | None, str | None, str | None],
) -> list[Worker]:
    """Apply expiry before filtering ordered, detached snapshots at one store time."""
    status, queue, job_type = filters
    out = []
    for worker in snapshots:
        if worker.expires_at <= now:
            worker.status = "offline"
        if (
            (status is None or worker.status == status)
            and (queue is None or queue in worker.queues)
            and (job_type is None or job_type in worker.job_types)
        ):
            out.append(worker)
    return out


class WorkerPresence:
    """Validate before acquiring locks, including patch omission versus explicit clear."""

    async def _save_worker(
        self, worker_id: str, ttl_ms: int, values: dict[str, Any], *, heartbeat: bool
    ) -> Worker:
        raise NotImplementedError

    async def upsert_worker(
        self,
        worker_id: str,
        *,
        service_name: str = "default",
        queues: Sequence[str] = (),
        job_types: Sequence[str] = (),
        concurrency: int = 1,
        metadata_json: Any = None,
        status: str | WorkerStatus = WorkerStatus.ONLINE,
        ttl_ms: int = 30000,
    ) -> Worker:
        """Replace capabilities and refresh presence, preserving the original start."""
        require(valid_id(worker_id) and valid_text(service_name))
        check_int(ttl_ms, maximum=MAX_MS)
        values = {
            "service_name": service_name,
            "queues": check_worker_list(queues, maximum=64),
            "job_types": check_worker_list(job_types, maximum=1024),
            "concurrency": check_int(concurrency, maximum=4096),
            "metadata_json": snapshot_json(metadata_json),
            "status": normalize_worker_status(status),
        }
        return await self._save_worker(worker_id, ttl_ms, values, heartbeat=False)

    async def heartbeat_worker(
        self,
        worker_id: str,
        *,
        status: str | WorkerStatus | None = None,
        ttl_ms: int = 30000,
        queues: Sequence[str] | None = None,
        job_types: Sequence[str] | None = None,
        concurrency: int | None = None,
        metadata_json: Any = MISSING,
    ) -> Worker:
        """Patch an existing Worker. [] clears a list, None clears metadata."""
        require(valid_id(worker_id))
        check_int(ttl_ms, maximum=MAX_MS)
        values: dict[str, Any] = {}
        if status is not None:
            values["status"] = normalize_worker_status(status)
        if queues is not None:
            values["queues"] = check_worker_list(queues, maximum=64)
        if job_types is not None:
            values["job_types"] = check_worker_list(job_types, maximum=1024)
        if concurrency is not None:
            values["concurrency"] = check_int(concurrency, maximum=4096)
        if metadata_json is not MISSING:
            values["metadata_json"] = snapshot_json(metadata_json)
        return await self._save_worker(worker_id, ttl_ms, values, heartbeat=True)
