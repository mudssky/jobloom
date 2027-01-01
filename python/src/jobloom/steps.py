"""Optional owner-only step operations and the independent, metadata-only read model."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Protocol

from .calendar import MAX_MS
from .errors import JobLoomError, fail, require, safe_label
from .models import MAX_TOKEN, valid_id

MAX_STEPS = 32
MAX_RESULT = 4096
MAX_TOTAL = 16384
_KEY = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,47}@v[1-9][0-9]{0,8}")
_INVALID = "invalid_state_transition"


@dataclass(frozen=True, slots=True)
class JobStep:
    """One successful step in commit order. Times are UTC Unix milliseconds."""

    ordinal: int
    size_bytes: int
    committed_attempt: int
    committed_at: int
    label: str | None = None
    reused_attempt: int | None = None
    reused_at: int | None = None


@dataclass(frozen=True, slots=True)
class JobSteps:
    """A single snapshot. An empty list is distinct from a missing Job."""

    job_id: str
    present: bool
    steps: list[JobStep]


class StepReader(Protocol):
    """Optional timeline capability, independent of execution authority."""

    async def list_job_steps(self, job_id: str) -> JobSteps:
        """Return ordered metadata only, without any step keys or results."""
        ...


class StepStore(Protocol):
    """Optional fenced storage for handlers, never a public Ops interface."""

    async def load_step(
        self, job_id: str, attempt_id: str, fencing_token: int, step_key: str
    ) -> str | None:
        """Return original JSON text, or None only for a confirmed miss."""
        ...

    async def commit_step(
        self,
        job_id: str,
        attempt_id: str,
        fencing_token: int,
        step_key: str,
        result_json: str,
        *,
        label: str | None = None,
    ) -> None:
        """Commit once under the original lease or confirm identical bytes and label."""
        ...


def check_key(key: str, label: str | None = None) -> None:
    require(type(key) is str and _KEY.fullmatch(key) is not None)
    require(
        label is None or (type(label) is str and label != key and safe_label(label))
    )


def _check(value: Any, remaining: int = MAX_RESULT, depth: int = 0) -> int:
    """Reject coercions before json.dumps. Bound work even for a cyclic or shared tree."""
    require(depth <= 16 and remaining > 0)
    kind = type(value)
    if kind is str:
        require(len(value) + 2 <= remaining)
        value.encode("utf-8")  # includes object names and escaped lone surrogates
        return remaining - len(value) - 2
    remaining -= 1
    if kind is list:
        for child in value:
            remaining = _check(child, remaining, depth + 1)
    elif kind is dict:
        for name, child in value.items():
            require(type(name) is str)
            remaining = _check(name, remaining, depth)
            remaining = _check(child, remaining, depth + 1)
    elif kind is int:
        require(-9007199254740991 <= value <= 9007199254740991)
    else:
        require(value is None or kind is bool)
    return remaining


def _unique(pairs: list[tuple[str, Any]]) -> dict:
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def encode_step(value: Any) -> str:
    """Encode only portable value types; use strings for decimal or large integers."""
    try:
        _check(value)
        text = json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        )
        require(len(text.encode()) <= MAX_RESULT)
        return text
    except (ValueError, TypeError, RecursionError):
        fail("invalid_argument")


def _reject_number(_: str) -> None:
    fail("invalid_argument")


def decode_step(text: str, *, stored: bool = True) -> Any:
    """A corrupt hit is never a miss. Never route JSON numbers through a float."""
    try:
        require(
            type(text) is str
            and 0 < len(text) <= MAX_RESULT
            and len(text.encode()) <= MAX_RESULT
        )
        value = json.loads(
            text,
            object_pairs_hook=_unique,
            parse_float=_reject_number,
            parse_constant=_reject_number,
        )
        _check(value)
        return value
    except (JobLoomError, ValueError, TypeError, RecursionError):
        fail(_INVALID if stored else "invalid_argument")


def check_write(key: str, text: str, label: str | None) -> int:
    check_key(key, label)
    decode_step(text, stored=False)
    return len(text.encode())


def validate_timeline(history: JobSteps, identifier: str) -> JobSteps:
    """Check both storage snapshots and third-party readers before projection."""

    def positive(n: int, high: int) -> bool:
        return type(n) is int and 1 <= n <= high

    def timestamp(n: int) -> bool:
        return type(n) is int and 0 <= n <= MAX_MS

    require(
        type(history) is JobSteps
        and history.job_id == identifier
        and valid_id(identifier)
        and type(history.present) is bool
        and type(history.steps) is list
        and len(history.steps) <= MAX_STEPS
        and (history.present or not history.steps),
        _INVALID,
    )
    total = 0
    for i, row in enumerate(history.steps, 1):
        require(
            type(row) is JobStep
            and type(row.ordinal) is int
            and row.ordinal == i
            and positive(row.size_bytes, MAX_RESULT)
            and positive(row.committed_attempt, MAX_TOKEN)
            and timestamp(row.committed_at)
            and (
                row.label is None or (type(row.label) is str and safe_label(row.label))
            )
            and (
                (row.reused_attempt is None and row.reused_at is None)
                or (
                    positive(row.reused_attempt, MAX_TOKEN)
                    and row.reused_attempt > row.committed_attempt
                    and timestamp(row.reused_at)
                )
            ),
            _INVALID,
        )
        total += row.size_bytes
    require(total <= MAX_TOTAL, _INVALID)
    return history
