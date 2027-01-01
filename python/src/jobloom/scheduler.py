"""Scheduler planning outside transactions and fenced execution supervision."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from .calendar import normalize_timezone
from .contracts import BackendMode, ExecutionResult, ScheduleDef
from .dispatch import confirm_delivery
from .errors import JobLoomError, fail, require
from .execution import ScheduleHandler, error_code, invoke
from .models import Cursor, LeaderGuard, ScheduleRun, ScheduleState, check_int, valid_id
from .progress import Observation

if TYPE_CHECKING:
    from .runtime import JobLoom


class Scheduler:
    """One local schedule registry; the store remains the authority for every claim."""

    def __init__(self, app: JobLoom, leader_ttl_ms: int, page_size: int):
        self.app = app
        self.store = app.backend
        self.leader_ttl_ms = leader_ttl_ms
        self._last_role = "single"
        self._guard: LeaderGuard | None = None
        self._register = asyncio.Lock()
        self._tick = asyncio.Lock()
        self._handlers: dict[str, tuple[int, ScheduleHandler]] = {}
        self._leader_callbacks: set[str] = set()
        self._page_size = page_size
        self._cutoff: int | None = None
        self._after: Cursor | None = None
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

    async def unbind(self, identifier: str, revision: int) -> None:
        """Never remove a newer local registration that won a race with retirement."""
        binding = self._handlers.get(identifier)
        if binding and binding[0] == revision:
            del self._handlers[identifier]
            self._leader_callbacks.discard(identifier)
            if not self.participating:
                await self.release()

    @property
    def participating(self) -> bool:
        return bool(self._leader_callbacks) or self.app._dispatch.leader

    async def _persist(
        self,
        definition: ScheduleDef,
        handler: ScheduleHandler,
        expected: int | None = None,
    ) -> ScheduleState:
        options = {}
        if expected is not None:
            self.app._capability("unregister_schedule")
            options["expected_revision"] = check_int(expected, 0)
        now = await self.store.now()
        state = await self.store.upsert_schedule(
            definition, definition.next_after(now, now), **options
        )
        self._handlers[state.id] = state.revision, handler
        if state.mode == "leader":
            self._leader_callbacks.add(state.id)
        else:
            self._leader_callbacks.discard(state.id)
        return state

    async def register(
        self,
        definition: ScheduleDef,
        handler: ScheduleHandler,
        expected: int | None = None,
    ) -> ScheduleState:
        require(isinstance(definition, ScheduleDef) and callable(handler))
        async with self._register:
            require(definition.id not in self._declarations, "already_exists")
            return await self._persist(deepcopy(definition), handler, expected)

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
        if schedule_id not in self._handlers and schedule_id not in self._declarations:
            # A legacy command cannot acquire Enqueue authority. Keep the
            # callback-only registry error even on a reader without this capability.
            lookup = getattr(self.store, "list_schedule_definitions", None)
            if callable(lookup):
                rows = await lookup(schedule_id)
                require(
                    not rows or rows[0].kind == "callback", "invalid_state_transition"
                )
            fail("registry_not_configured")
        require(self.available(), "backend_unavailable")
        await self.prepare(schedule_id)
        binding = self._handlers.get(schedule_id)
        require(binding is not None, "invalid_state_transition")
        revision, handler = binding
        run = await self.store.claim_schedule_run(
            schedule_id,
            instance_id=self.app.instance_id,
            trigger_source="manual",
            expected_revision=revision,
            lease_ms=self.app.lease_ms,
        )
        return run, self.app._spawn(self._execute(replace(run), handler), isolated=True)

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

    async def _renew_during_page(self, done: asyncio.Event, epoch: int) -> None:
        # A slow store read or async host policy must not starve guard renewal.
        while not done.is_set():
            try:
                await asyncio.wait_for(done.wait(), self.leader_ttl_ms / 3000)
            except asyncio.TimeoutError:
                if self.app._stopped(epoch) or done.is_set() or self._guard is None:
                    return
                await self._elect()
                if self.app._stopped(epoch) or not self.participating:
                    await self.release()
                    return

    async def tick(self) -> int:
        epoch = self.app._epoch
        async with self._tick:
            if self.app._stopped(epoch):
                return 0
            self.app._dispatch.check_scheduler()
            if not self.available():
                self._guard = None
                self._role("unavailable")
                return 0
            await self.prepare()
            if self.app._stopped(epoch):
                return 0
            if self.participating:
                await self._elect()
            elif self._guard is not None:
                await self.release()
            else:
                self._role("single")
            if self.app._stopped(epoch):
                await self.release()
                return 0
            if not self._handlers and self.app._dispatch.policy is None:
                return 0
            if self._guard is None:
                return await self._pass(epoch)
            done = asyncio.Event()
            renew = asyncio.create_task(self._renew_during_page(done, epoch))
            try:
                return await self._pass(epoch)
            finally:
                done.set()
                await renew

    async def _pass(self, epoch: int) -> int:
        due_page = getattr(self.store, "list_due_schedules", None)
        if callable(due_page):
            if self._cutoff is None:
                self._cutoff = await self.store.now()
            if self.app._stopped(epoch):
                return 0
            states = await due_page(
                self._cutoff, limit=self._page_size, after=self._after
            )
            require(len(states) <= self._page_size, "internal_error")
        else:
            # Compatibility applies only to pre-dispatch callback stores.
            require(self.app._dispatch.policy is None, "backend_unavailable")
            now = await self.store.now()
            states = [
                s
                for s in await self.store.list_schedules()
                if s.enabled
                and not s.paused
                and s.next_run_at is not None
                and s.next_run_at <= now
            ]
        dispatched = 0
        for state in states:
            if self.app._stopped(epoch) or not self.available():
                return dispatched
            # Resume after what was actually inspected, not the last row
            # returned by a driver or the last successfully dispatched row.
            self._after = state.next_run_at, state.id
            if normalize_timezone(state.timezone) is None:
                self.app._emit(Observation("error", code="invalid_state_transition"))
                continue
            try:
                dispatched += await self._inspect(state, epoch)
            except JobLoomError as exc:
                if exc.code in (
                    "invalid_state_transition",
                    "schedule_already_running",
                    "forbidden",
                ):
                    continue
                if exc.code == "fencing_mismatch" and state.mode == "leader":
                    self._guard = None
                    self._role("unavailable")
                    self.app._emit(Observation("error", code=exc.code))
                    continue
                if exc.code == "already_exists":
                    self.app._emit(Observation("error", code=exc.code))
                    continue
                raise
        if len(states) < self._page_size or not callable(due_page):
            self._cutoff, self._after = None, None
        return dispatched

    async def _inspect(self, state: ScheduleState, epoch: int) -> int:
        enqueue = state.target_kind == "enqueue"
        if enqueue:
            if self.app._dispatch.policy is None or (
                state.mode == "leader" and not self.app._dispatch.leader
            ):
                return 0
            await self.app._dispatch.approve_current("automatic", state)
        else:
            binding = self._handlers.get(state.id)
            if not binding or binding[0] != state.revision:
                return 0
            # The page is a hint only. A visibly busy exclusive callback
            # can wait for the next sweep without a clock read or failed CAS.
            if not state.allow_concurrent and state.running_run_id is not None:
                return 0
        if self.app._stopped(epoch) or not self.available():
            return 0
        guard = self._guard if state.mode == "leader" else None
        if state.mode == "leader" and (guard is None or guard.lost.is_set()):
            return 0
        now = await self.store.now()
        if self.app._stopped(epoch) or not self.available() or now < state.next_run_at:
            return 0
        proof = dict(
            instance_id=self.app.instance_id,
            trigger_source="schedule",
            expected_revision=state.revision,
            scheduled_for=state.next_run_at,
            next_run_at=state.next_after(state.next_run_at, now),
            leader=guard,
        )
        if enqueue:
            receipt = await self.app._capability("dispatch_schedule")(state.id, **proof)
            confirm_delivery(state, receipt)
            self.app._emit(Observation("schedule_settled", status="completed"))
        else:
            run = await self.store.claim_schedule_run(
                state.id, **proof, lease_ms=self.app.lease_ms
            )
            self.app._spawn(self._execute(run, binding[1]))
        return 1
