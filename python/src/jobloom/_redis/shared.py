"""Capabilities that always belong to Redis, including during local drain."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import MISSING, asdict, replace
from typing import Any

from .. import transitions as tx
from ..calendar import MAX_MS, instant
from ..contracts import ScheduleDef
from ..errors import require
from ..models import (
    RUN_STATES,
    CacheEntry,
    Cursor,
    LeaderGuard,
    ResourceLimit,
    Run,
    ScheduleOwner,
    ScheduleRun,
    ScheduleState,
    SubmitRunRequest,
    Worker,
    WorkerFilter,
    WorkerStatus,
    check_int,
    check_resource_limit,
    check_worker_list,
    encode_json,
    new_id,
    normalize_worker_filter,
    normalize_worker_status,
    valid_id,
    valid_text,
)
from . import wire
from .transport import Link


class SharedStore:
    """No shared operation ever falls through to an in-process delegate."""

    def __init__(
        self,
        url: str,
        key_prefix: str,
        history_limit: int,
        read_only: bool,
        pool_size: int,
    ):
        self._terms: dict[str, tuple[LeaderGuard, asyncio.TimerHandle]] = {}
        self._link = Link(url, key_prefix, read_only, pool_size, self._lose_all)
        self._history = history_limit

    async def now(self) -> int:
        """Return the authority's UTC millisecond, never the local wall clock."""
        return await self._link.call("time", {}, instant)

    async def submit_run(self, request: SubmitRunRequest) -> Run:
        """Admit one bounded Run and all its immutable inputs in a single script."""
        require(isinstance(request, SubmitRunRequest))
        require(isinstance(request.items, (tuple, list)) and len(request.items) <= 1024)
        items = [wire.job_input(r, member=True) for r in request.prepare()]
        return await self._link.call(
            "submit_run",
            {
                "id": new_id("run"),
                "task_type": request.task_type,
                "queue": request.queue,
                "max_attempts": request.max_attempts,
                "run_concurrency": request.run_concurrency,
                "metadata_json": encode_json(request.metadata_json),
                "items": items,
            },
            wire.run,
        )

    async def get_run(self, run_id: str) -> Run:
        """Read the Run's lifecycle and independent control status."""
        return await self._link.call("get_run", {"run_id": run_id}, wire.run)

    async def list_runs(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        before: Cursor | None = None,
    ) -> list[Run]:
        """Apply an optional lifecycle filter before the descending cursor."""
        require(status is None or status in RUN_STATES)
        return await self._link.call(
            "list_runs", wire.page(limit, before, status=status), wire.many(wire.run)
        )

    async def pause_run(self, run_id: str) -> Run:
        """Prevent further claims without invalidating active attempts."""
        return await self._link.call("pause_run", {"run_id": run_id}, wire.run)

    async def resume_run(self, run_id: str) -> Run:
        """Make eligible members claimable again."""
        return await self._link.call("resume_run", {"run_id": run_id}, wire.run)

    async def cancel_run(self, run_id: str) -> Run:
        """Cancel all active members and revoke any running leases."""
        return await self._link.call("cancel_run", {"run_id": run_id}, wire.run)

    async def clone_run(self, run_id: str, reason: str | None = None) -> Run:
        """Submit an independent child using all original inputs."""
        return await self._link.call(
            "clone_run",
            {
                "id": new_id("run"),
                "source_run_id": run_id,
                "reason": reason,
            },
            wire.run,
        )

    async def rerun_failed(self, run_id: str, reason: str | None = None) -> Run:
        """Submit a fresh child containing only failed inputs."""
        return await self._link.call(
            "rerun_failed",
            {
                "id": new_id("run"),
                "source_run_id": run_id,
                "reason": reason,
            },
            wire.run,
        )

    async def cache_get(self, key: str) -> CacheEntry | None:
        """A cached JSON null is distinct from a missing or expired entry."""
        require(valid_text(key))
        return await self._link.call("cache_get", {"key": key}, wire.cache)

    async def cache_set(
        self, key: str, value_json: Any, expires_at: int | None
    ) -> None:
        """Store a JSON value with an optional absolute expiry in milliseconds."""
        require(valid_text(key))
        await self._link.call(
            "cache_set",
            {
                "key": key,
                "value_json": encode_json(value_json),
                "expires_at": instant(expires_at) if expires_at is not None else None,
            },
            wire.ack,
        )

    def schedule_available(self) -> bool:
        """Routing hint only. Redis checks every occurrence and leader generation."""
        return self._link.online and not self._link.read_only

    async def upsert_schedule(
        self, definition: ScheduleDef, initial_next_run_at: int | None
    ) -> ScheduleState:
        """Validate cron and timezone locally; preserve the cursor on identical definitions."""
        params = tx.definition_values(definition)
        if initial_next_run_at is not None:
            params["initial_next_run_at"] = instant(initial_next_run_at)
        return await self._link.call("upsert_schedule", params, wire.schedule)

    async def get_schedule(self, schedule_id: str) -> ScheduleState:
        """Return a snapshot of one definition and current cursor."""
        return await self._link.call(
            "get_schedule", {"schedule_id": schedule_id}, wire.schedule
        )

    async def list_schedules(self) -> list[ScheduleState]:
        """Read the durable inventory independently of registered callbacks."""
        return await self._link.call("list_schedules", {}, wire.many(wire.schedule))

    async def pause_schedule(self, schedule_id: str) -> ScheduleState:
        """Suspend only automatic dispatch."""
        return await self._link.call(
            "pause_schedule", {"schedule_id": schedule_id}, wire.schedule
        )

    async def resume_schedule(self, schedule_id: str) -> ScheduleState:
        """Re-enable automatic cursor evaluation."""
        return await self._link.call(
            "resume_schedule", {"schedule_id": schedule_id}, wire.schedule
        )

    async def claim_schedule_run(
        self,
        schedule_id: str,
        *,
        instance_id: str,
        trigger_source: str,
        expected_revision: int | None = None,
        scheduled_for: int | None = None,
        next_run_at: int | None = None,
        leader: LeaderGuard | None = None,
        lease_ms: int = 30000,
    ) -> ScheduleRun:
        """CAS the observed tick, lease the execution and validate any live guard."""
        require(valid_text(instance_id))
        params = {
            "schedule_id": schedule_id,
            "run_id": new_id("srun"),
            "instance_id": instance_id,
            "trigger_source": trigger_source,
            "lease_duration_ms": check_int(lease_ms, maximum=MAX_MS),
        }
        if trigger_source == "schedule":
            if leader is not None:
                require(
                    leader.lock_name == "scheduler"
                    and leader.holder_id == instance_id
                    and not leader.lost.is_set(),
                    tx.STALE,
                )
            params.update(
                expected_revision=check_int(expected_revision),
                scheduled_for=instant(scheduled_for),
                next_run_at=instant(next_run_at),
                # Zero is never a valid generation, and is ignored for CAS.
                generation=str(leader.generation) if leader else "0",
            )
        else:
            require(
                trigger_source in ("manual", "event")
                and scheduled_for is None
                and next_run_at is None
            )
        return await self._link.call("claim_schedule_run", params, wire.execution)

    async def heartbeat_schedule_run(
        self, owner: ScheduleOwner, *, lease_ms: int = 30000
    ) -> None:
        """Renew one exact execution without shortening its lease."""
        await self._link.call(
            "heartbeat_schedule_run",
            {
                **asdict(owner),
                "lease_duration_ms": check_int(lease_ms, maximum=MAX_MS),
            },
            wire.ack,
        )

    async def finish_schedule_run(
        self,
        owner: ScheduleOwner,
        status: str,
        *,
        summary: str | None = None,
        error_message: str | None = None,
    ) -> ScheduleRun:
        """Finish the live execution and trim terminal history only."""
        return await self._link.call(
            "finish_schedule_run",
            {
                **asdict(owner),
                "status": status,
                "summary": summary,
                "error_message": error_message,
                "history_limit": self._history,
            },
            wire.execution,
        )

    async def list_schedule_runs(
        self, schedule_id: str, *, limit: int = 50, before: Cursor | None = None
    ) -> list[ScheduleRun]:
        """List running and retained executions by descending start time."""
        return await self._link.call(
            "list_schedule_runs",
            wire.page(limit, before, schedule_id=schedule_id),
            wire.many(wire.execution),
        )

    async def _rescue(self, op: str) -> list[str]:
        # Bound both the Lua work per call and the amount per scheduler pass.
        ids = []
        for _ in range(16):
            page = await self._link.call(
                op,
                {"limit": 256, "history_limit": self._history},
                wire.many(wire.identifier),
            )
            ids.extend(page)
            if len(page) < 256:
                break
        return ids

    async def rescue_schedule_leases(self) -> list[str]:
        """Fail abandoned executions, without re-dispatching the occurrence."""
        return await self._rescue("rescue_schedule_leases")

    def _matches(self, guard: LeaderGuard) -> bool:
        current = self._terms.get(guard.lock_name)
        return bool(
            current
            and current[0].lost is guard.lost
            and current[0].holder_id == guard.holder_id
            and current[0].generation == guard.generation
        )

    def _lose(self, guard: LeaderGuard) -> None:
        if self._matches(guard):
            _, timer = self._terms.pop(guard.lock_name)
            timer.cancel()
            guard.lost.set()

    def _lose_all(self) -> None:
        for guard, _ in tuple(self._terms.values()):
            self._lose(guard)

    async def _grant(
        self, name: str, holder: str, ttl_ms: int, previous: LeaderGuard | None
    ) -> LeaderGuard | None:
        require(not self._link.read_only, "forbidden")
        require(valid_text(name) and valid_text(holder))
        check_int(ttl_ms, maximum=MAX_MS)
        params = {"lock_name": name, "holder_id": holder, "ttl_ms": ttl_ms}
        if previous is not None:
            if not self._matches(previous) or previous.lost.is_set():
                return None
            params["generation"] = str(previous.generation)
        loop = asyncio.get_running_loop()
        # Charge network latency against the observed term. The timer is an
        # early loss signal, never a replacement for a server-side check.
        deadline = loop.time() + ttl_ms / 1000
        epoch = self._link.epoch
        try:
            guard = await self._link.call(
                "renew" if previous else "try_acquire", params, wire.guard
            )
            if guard is None:
                if previous:
                    self._lose(previous)
                return None
            require(self._link.epoch == epoch and loop.time() < deadline, tx.STALE)
            require(guard.lock_name == name and guard.holder_id == holder, tx.STALE)
            if previous:
                require(
                    self._matches(previous) and guard.generation == previous.generation,
                    tx.STALE,
                )
                self._terms[name][1].cancel()
                guard = replace(guard, lost=previous.lost)
            elif current := self._terms.get(name):
                require(current[0].generation < guard.generation, tx.STALE)
                self._lose(current[0])
            self._terms[name] = guard, loop.call_at(deadline, self._lose, guard)
            return guard
        except BaseException:
            if previous:
                self._lose(previous)
            raise

    async def try_acquire(
        self, lock_name: str, holder_id: str, ttl_ms: int
    ) -> LeaderGuard | None:
        """Acquire a fresh generation or return None on contention."""
        return await self._grant(lock_name, holder_id, ttl_ms, None)

    async def renew(self, guard: LeaderGuard, ttl_ms: int) -> LeaderGuard | None:
        """Renew this backend's exact term, preserving its loss signal."""
        return await self._grant(guard.lock_name, guard.holder_id, ttl_ms, guard)

    async def release(self, guard: LeaderGuard) -> bool:
        """Retire the local signal even if the remote reply is lost."""
        require(not self._link.read_only, "forbidden")
        if not self._matches(guard) or guard.lost.is_set():
            return False
        self._lose(guard)
        return await self._link.call(
            "release",
            {
                "lock_name": guard.lock_name,
                "holder_id": guard.holder_id,
                "generation": str(guard.generation),
            },
            wire.boolean,
        )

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
        """Register or refresh a worker presence row on Redis."""
        require(valid_id(worker_id) and valid_text(service_name))
        q_list = check_worker_list(queues, maximum=64)
        t_list = check_worker_list(job_types, maximum=1024)
        check_int(concurrency, 1, 4096)
        st = normalize_worker_status(status)
        check_int(ttl_ms, 1, MAX_MS)
        params: dict[str, Any] = {
            "worker_id": worker_id,
            "service_name": service_name,
            "queues": q_list,
            "job_types": t_list,
            "concurrency": concurrency,
            "status": st,
            "ttl_ms": ttl_ms,
        }
        if metadata_json is not None:
            params["metadata_json"] = encode_json(metadata_json)
        return await self._link.call("upsert_worker", params, wire.worker)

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
        """Renew an existing worker heartbeat and TTL on Redis."""
        require(valid_id(worker_id))
        check_int(ttl_ms, 1, MAX_MS)
        params: dict[str, Any] = {"worker_id": worker_id, "ttl_ms": ttl_ms}
        if status is not None:
            params["status"] = normalize_worker_status(status)
        if queues is not None:
            params["queues"] = check_worker_list(queues, maximum=64)
        if job_types is not None:
            params["job_types"] = check_worker_list(job_types, maximum=1024)
        if concurrency is not None:
            params["concurrency"] = check_int(concurrency, 1, 4096)
        if metadata_json is not MISSING:
            params["metadata_json"] = (
                "" if metadata_json is None else encode_json(metadata_json)
            )
        return await self._link.call("heartbeat_worker", params, wire.worker)

    async def deregister_worker(self, worker_id: str) -> bool:
        """Mark an existing worker offline on Redis."""
        require(valid_id(worker_id))
        return await self._link.call(
            "deregister_worker", {"worker_id": worker_id}, wire.boolean
        )

    async def list_workers(
        self,
        filter: WorkerFilter | None = None,
        *,
        status: str | WorkerStatus | None = None,
        queue: str | None = None,
        job_type: str | None = None,
    ) -> list[Worker]:
        """List registered workers on Redis, projecting expired rows as offline."""
        st, qf, tf = normalize_worker_filter(
            filter, status=status, queue=queue, job_type=job_type
        )
        return await self._link.call(
            "list_workers",
            {"status": st, "queue": qf, "job_type": tf},
            wire.many(wire.worker),
        )

    async def set_resource_limit(
        self,
        resource_key: str,
        max_concurrency: int | None = None,
        min_interval_ms: int | None = None,
    ) -> ResourceLimit:
        """Upsert a shared concurrency_key limit on Redis."""
        rk, mc, mi = check_resource_limit(resource_key, max_concurrency, min_interval_ms)
        return await self._link.call(
            "upsert_resource_limit",
            {
                "resource_key": rk,
                "max_concurrency": mc,
                "min_interval_ms": mi,
            },
            wire.resource_limit_required,
        )

    async def delete_resource_limit(self, resource_key: str) -> bool:
        """Remove a shared resource limit on Redis."""
        require(valid_text(resource_key))
        return await self._link.call(
            "delete_resource_limit", {"resource_key": resource_key}, wire.boolean
        )

    async def get_resource_limit(self, resource_key: str) -> ResourceLimit | None:
        """Read one shared resource limit on Redis."""
        require(valid_text(resource_key))
        return await self._link.call(
            "get_resource_limit", {"resource_key": resource_key}, wire.resource_limit
        )

    async def list_resource_limits(self) -> list[ResourceLimit]:
        """List all shared resource limits ordered by resource_key ASC."""
        return await self._link.call(
            "list_resource_limits", {}, wire.many(wire.resource_limit_required)
        )
