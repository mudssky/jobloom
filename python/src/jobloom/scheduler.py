"""Scheduler planning outside transactions and fenced execution supervision."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from .contracts import BackendMode, ExecutionResult, ScheduleDef
from .errors import JobLoomError, fail, require
from .execution import ScheduleHandler, error_code, invoke
from .models import LeaderGuard, ScheduleRun, ScheduleState, valid_id
from .progress import Observation

if TYPE_CHECKING:
    from .runtime import JobLoom


class Scheduler:
    """One local schedule registry; the store remains the authority for every claim."""

    def __init__(self, app: JobLoom, leader_ttl_ms: int):
        self.app = app
        self.store = app.backend
        self.leader_ttl_ms = leader_ttl_ms
        self._last_role = "single"
        self._guard: LeaderGuard | None = None
        self._register = asyncio.Lock()
        self._tick = asyncio.Lock()
        self._handlers: dict[str, ScheduleHandler] = {}
        self._declarations: dict[
            str, tuple[Callable[[], ScheduleDef], ScheduleHandler]
        ] = {}

    def available(self) -> bool:
        # Degraded health and remote schedule authority intentionally differ
        # during a Redis cutback with delayed local jobs still draining.
        hint = getattr(self.store, "schedule_available", None)
        return hint() if hint else self.store.mode != BackendMode.REDIS_MEMORY_FALLBACK

    def declare(
        self,
        definition: ScheduleDef | str | None,
        options: dict[str, Any],
        handler: ScheduleHandler,
    ) -> None:
        if isinstance(definition, ScheduleDef):
            require(not options)
            saved = deepcopy(definition)
            name = saved.id

            def build() -> ScheduleDef:
                return saved
        else:
            name = definition if definition is not None else handler.__name__

            def build() -> ScheduleDef:
                return ScheduleDef(name, **options)

        require(valid_id(name) and callable(handler))
        require(
            name not in self._declarations and name not in self._handlers,
            "already_exists",
        )
        self._declarations[name] = (build, handler)

    async def _persist(
        self, definition: ScheduleDef, handler: ScheduleHandler
    ) -> ScheduleState:
        now = await self.store.now()
        state = await self.store.upsert_schedule(
            definition, definition.next_after(now, now)
        )
        self._handlers[state.id] = handler
        return state

    async def register(
        self, definition: ScheduleDef, handler: ScheduleHandler
    ) -> ScheduleState:
        require(isinstance(definition, ScheduleDef) and callable(handler))
        async with self._register:
            require(definition.id not in self._declarations, "already_exists")
            return await self._persist(deepcopy(definition), handler)

    async def prepare(self, only: str | None = None) -> None:
        async with self._register:
            for name, (build, handler) in tuple(self._declarations.items()):
                if only is not None and name != only:
                    continue
                try:
                    definition = build()
                except (ValueError, TypeError):
                    fail("invalid_argument")
                await self._persist(definition, handler)
                del self._declarations[name]

    async def manual(self, schedule_id: str) -> tuple[ScheduleRun, asyncio.Task]:
        require(valid_id(schedule_id))
        require(
            schedule_id in self._handlers or schedule_id in self._declarations,
            "registry_not_configured",
        )
        require(self.available(), "backend_unavailable")
        await self.prepare(schedule_id)
        run = await self.store.claim_schedule_run(
            schedule_id,
            instance_id=self.app.instance_id,
            trigger_source="manual",
            lease_ms=self.app.lease_ms,
        )
        return run, self.app._spawn(
            self._execute(replace(run), self._handlers[schedule_id]), isolated=True
        )

    async def _execute(self, run: ScheduleRun, handler: ScheduleHandler) -> ScheduleRun:
        owner = run.owner

        async def renew() -> None:
            await self.store.heartbeat_schedule_run(owner, lease_ms=self.app.lease_ms)

        async def execute() -> tuple[str, str | None, str | None]:
            try:
                value = await invoke(handler)
            except Exception:  # noqa: BLE001 - never expose handler diagnostics
                return "failed", None, "handler failed"
            if isinstance(value, ExecutionResult):
                if value.status != "completed":
                    return "failed", None, "handler failed"
                value = value.result_json
            return "completed", value if isinstance(value, str) else None, None

        status, summary, message = await self.app._executor.leased(renew, execute)
        settled = await self.store.finish_schedule_run(
            owner, status, summary=summary, error_message=message
        )
        self.app._emit(Observation("schedule_settled", status=status))
        return settled

    @property
    def role(self) -> str:
        """A lease loss may arrive between ticks; do not advertise stale leadership."""
        if self._last_role == "leader" and (
            self._guard is None or self._guard.lost.is_set()
        ):
            return "unavailable"
        return self._last_role

    def _role(self, role: str) -> None:
        if self._last_role != role:
            self._last_role = role
            self.app._emit(Observation("leadership", status=role))

    async def release(self) -> None:
        guard, self._guard = self._guard, None
        self._role("single")
        if guard is not None and not guard.lost.is_set():
            try:
                await asyncio.wait_for(
                    self.store.release(guard), self.leader_ttl_ms / 3000
                )
            except Exception as exc:  # noqa: BLE001 - isolate each backend failure, emit only its public code
                self.app._emit(Observation("error", code=error_code(exc)))

    async def _elect(self) -> None:
        current = self._guard
        try:
            if current is None or current.lost.is_set():
                operation = self.store.try_acquire(
                    "scheduler", self.app.instance_id, self.leader_ttl_ms
                )
            else:
                operation = self.store.renew(current, self.leader_ttl_ms)
            self._guard = await asyncio.wait_for(operation, self.leader_ttl_ms / 3000)
            self._role("leader" if self._guard is not None else "standby")
        except Exception as exc:  # noqa: BLE001 - isolate each backend failure, emit only its public code
            self._guard = None
            self._role("unavailable")
            self.app._emit(Observation("error", code=error_code(exc)))

    async def tick(self) -> int:
        async with self._tick:
            if not self.available():
                self._guard = None
                self._role("unavailable")
                return 0
            await self.prepare()
            if not self._handlers:
                return 0
            states = [
                s for s in await self.store.list_schedules() if s.id in self._handlers
            ]
            if any(s.mode == "leader" for s in states):
                await self._elect()
            elif self._guard is not None:
                await self.release()
            else:
                self._role("single")
            now = await self.store.now()
            dispatched = 0
            for state in states:
                if self.app._stopping or not self.available():
                    break
                due = state.next_run_at
                if not state.enabled or state.paused or due is None or due > now:
                    continue
                guard = self._guard if state.mode == "leader" else None
                if state.mode == "leader" and (guard is None or guard.lost.is_set()):
                    continue
                try:
                    run = await self.store.claim_schedule_run(
                        state.id,
                        instance_id=self.app.instance_id,
                        trigger_source="schedule",
                        expected_revision=state.revision,
                        scheduled_for=due,
                        next_run_at=state.next_after(due, now),
                        leader=guard,
                        lease_ms=self.app.lease_ms,
                    )
                except JobLoomError as exc:
                    if exc.code in (
                        "invalid_state_transition",
                        "schedule_already_running",
                    ):
                        continue
                    if exc.code == "fencing_mismatch" and guard:
                        self._guard = None
                        self._role("unavailable")
                    self.app._emit(Observation("error", code=exc.code))
                    continue
                self.app._spawn(self._execute(run, self._handlers[state.id]))
                dispatched += 1
            return dispatched
