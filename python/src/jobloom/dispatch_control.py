"""Host decisions outside storage locks. A store still checks every revision."""

from __future__ import annotations

import asyncio
import json
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING

from . import transitions as tx
from .calendar import supported_calendar
from .contracts import ScheduleDef
from .dispatch import (
    DispatchPolicy,
    DispatchRequest,
    ScheduleDefinition,
    ScheduleDelivery,
    StoredPayload,
    confirm_delivery,
    intent,
    target_fields,
)
from .errors import fail, require
from .execution import invoke
from .models import (
    EnqueueTarget,
    FinishPolicy,
    ScheduleState,
    check_int,
    valid_id,
    valid_text,
)
from .progress import Observation

if TYPE_CHECKING:
    from .runtime import JobLoom


def _policy_fields(fields: dict) -> tuple[dict, str]:
    """Keep the original JSON for policy alongside its detached decoded value."""
    raw = fields["payload_json"]
    return {**fields, "payload_json": json.loads(raw)}, raw


class Dispatcher:
    """One authority and policy per service. A registry is never an implicit grant."""

    def __init__(
        self,
        app: JobLoom,
        namespace: str | None,
        policy: DispatchPolicy | None,
        leader: bool,
    ):
        require(policy is None or (callable(policy) and valid_text(namespace)))
        require(type(leader) is bool and (not leader or policy is not None))
        self.app = app
        self.policy = policy
        self.namespace = namespace
        self.leader = leader

    def _require_policy(self) -> None:
        require(self.policy is not None, "forbidden")
        require(not getattr(self.app.backend, "read_only", False), "forbidden")
        require(getattr(self.app.backend, "governance_enabled", True), tx.INVALID)

    def check_scheduler(self) -> None:
        """Fail before registration or acquiring a term on an unsupported adapter."""
        if self.policy is not None:
            self._require_policy()
            self.app._capability("list_due_schedules")
            self.app._capability("dispatch_schedule")

    async def _approve(
        self, action: str, target: EnqueueTarget | FinishPolicy, **context
    ) -> None:
        self._require_policy()
        request = DispatchRequest(
            self.namespace,
            self.app.service_name,
            action,
            target,
            **context,
        )
        try:
            # As for Job handlers, a blocking synchronous policy must not
            # hold the event loop hostage while a leader guard needs renewal.
            decision = invoke(self.policy, deepcopy(request))
            if action == "automatic":
                # A cancelled policy denies only this occurrence. Cancelling
                # the tick itself still propagates through gather to the policy.
                (result,) = await asyncio.gather(decision, return_exceptions=True)
                if isinstance(result, asyncio.CancelledError):
                    self.app._emit(Observation("error", code="forbidden"))
            else:
                result = await decision
        except Exception:  # noqa: BLE001 - fail closed without revealing business input
            fail("forbidden")
        require(result is True, "forbidden")

    async def finish_policy(
        self, task_type: str, queue: str, policy: FinishPolicy
    ) -> FinishPolicy:
        """Authorize the immutable policy once, not at a later member settlement."""
        require(
            getattr(self.app.backend, "supports_run_finish", False) is True,
            "backend_unavailable",
        )
        self.app._capability("list_run_finishes")
        fields, raw = _policy_fields(target_fields(policy, finish=True))
        saved = FinishPolicy(**fields)
        await self._approve(
            "on_finish",
            saved,
            task_type=task_type,
            source_queue=queue,
            payload_text=raw,
            proposed=True,
        )
        return saved

    async def approve_current(self, action: str, state: ScheduleState) -> EnqueueTarget:
        require(not state.deleted and state.target_kind == "enqueue", tx.INVALID)
        require(state.target_json is not None, tx.INVALID)
        if action in ("automatic", "manual"):
            require(supported_calendar(state.timezone, state.cron_expr), tx.INVALID)
        fields, raw = _policy_fields(json.loads(state.target_json))
        target = EnqueueTarget(**fields)
        await self._approve(
            action,
            target,
            schedule=state._policy_calendar(),
            revision=state.revision,
            payload_text=raw,
        )
        return target

    async def _observed(self, identifier: str, expected: int) -> ScheduleState:
        require(valid_id(identifier))
        check_int(expected)
        state = await self.app.backend.get_schedule(identifier)
        require(state.id == identifier and state.revision == expected, tx.INVALID)
        return state

    async def declare(
        self,
        definition: ScheduleDef,
        target: EnqueueTarget,
        expected: int,
        *,
        ops: bool = False,
    ) -> ScheduleDefinition:
        self._require_policy()
        declare = self.app._capability("declare_schedule")
        check_int(expected, 0)
        definition = ScheduleDef(**tx.definition_values(definition))
        require(not definition.allow_concurrent)
        fields, raw = _policy_fields(target_fields(target))
        target = EnqueueTarget(**fields)
        await self._approve(
            "declare",
            target,
            schedule=definition,
            revision=expected,
            payload_text=raw,
            proposed=True,
        )
        watermark = 0
        if expected:
            state = await self._observed(definition.id, expected)
            require(state.target_kind == "enqueue", tx.INVALID)
            watermark = state.last_scheduled_for or 0
            if not state.deleted:
                old = await self.approve_current("declare", state)
                require(
                    not ops or not (old.dedup_key or old.concurrency_key), tx.INVALID
                )
        anchor = max(await self.app.backend.now(), watermark)
        if ops:
            target = replace(target, payload_json=StoredPayload(raw))
        state = await declare(
            definition,
            target,
            definition.next_after(anchor, anchor),
            expected_revision=expected,
        )
        require(
            state.id == definition.id
            and state.target_kind == "enqueue"
            and not state.deleted
            and state.revision == expected + 1
            and tx.definition_values(state) == tx.definition_values(definition)
            and state.target_json
            and json.loads(state.target_json) == target_fields(target),
            "outcome_unknown",
        )
        return ScheduleDefinition.project(state)

    async def change(
        self,
        identifier: str,
        expected: int,
        paused: bool | None,
        *,
        ops: bool = False,
    ) -> ScheduleDefinition:
        if ops or paused is not None:
            self._require_policy()
        write = self.app._capability(
            "unregister_schedule" if paused is None else "set_schedule_paused"
        )
        state = await self._observed(identifier, expected)
        require(not state.deleted, tx.INVALID)
        if state.target_kind == "enqueue":
            action = (
                "unregister" if paused is None else ("pause" if paused else "resume")
            )
            await self.approve_current(action, state)
        else:
            require(not ops and paused is None, tx.INVALID)
        args = {} if paused is None else {"paused": paused}
        revision = expected + int(paused is None or paused != state.paused)
        kind = state.target_kind
        state = await write(identifier, expected_revision=expected, **args)
        require(
            state.id == identifier
            and state.target_kind == kind
            and state.revision == revision
            and state.deleted == (paused is None)
            and (paused is None or state.paused is paused),
            "outcome_unknown",
        )
        if state.deleted:
            await self.app._scheduler.unbind(identifier, expected)
        return ScheduleDefinition.project(state)

    async def manual(
        self, identifier: str, expected: int, request_id: str
    ) -> ScheduleDelivery:
        self._require_policy()
        write = self.app._capability("dispatch_schedule")
        epoch = self.app._epoch
        require(not self.app._stopped(epoch), "backend_unavailable")
        manual_id = intent("manual", request_id)
        state = await self._observed(identifier, expected)
        await self.approve_current("manual", state)
        require(not self.app._stopped(epoch), "backend_unavailable")
        row = await write(
            identifier,
            instance_id=self.app.instance_id,
            expected_revision=expected,
            trigger_source="manual",
            request_id=request_id,
        )
        confirm_delivery(state, row, manual_id)
        self.app._emit(Observation("schedule_settled", status="completed"))
        return row
