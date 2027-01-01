"""Stable v1 domain errors. Never interpolate driver or handler messages."""

from __future__ import annotations

import re
import unicodedata
from typing import NoReturn

_MAX_DELAY_MS = 99_999_999_999_999
_ERROR_CODE_RE = re.compile(r"^[a-z][a-z0-9_.-]{0,63}$")

PROBLEMS = {
    "invalid_argument": (400, "invalid argument"),
    "unauthorized": (401, "authentication required"),
    "forbidden": (403, "operation forbidden"),
    "not_found": (404, "resource not found"),
    "already_exists": (409, "resource already exists"),
    "invalid_state_transition": (409, "invalid state transition"),
    "fencing_mismatch": (409, "fencing token or active attempt mismatch"),
    "schedule_already_running": (409, "schedule is already running"),
    "rate_limited": (429, "rate limit exceeded"),
    "internal_error": (500, "internal error"),
    "backend_unavailable": (503, "backend unavailable"),
    "registry_not_configured": (503, "handler registry not configured"),
    "outcome_unknown": (503, "write outcome unknown"),
}


class JobLoomError(Exception):
    """A stable machine code with a safe explanation, not a raw driver error."""

    def __init__(self, code: str):
        self.code = code if code in PROBLEMS else "internal_error"
        super().__init__(self.code + ": " + PROBLEMS[self.code][1])


def fail(code: str) -> NoReturn:
    raise JobLoomError(code) from None


def require(condition: bool, code: str = "invalid_argument") -> None:
    if not condition:
        fail(code)


def validate_error_code(code: str) -> str:
    """Validate a custom low-cardinality ASCII machine error code."""
    require(isinstance(code, str) and _ERROR_CODE_RE.fullmatch(code) is not None)
    return code


def safe_label(phase: str) -> bool:
    """Handler phases and reviewed Ops labels share one Unicode boundary."""
    return (
        isinstance(phase, str)
        and 1 <= len(phase) <= 64
        and phase == phase.strip()
        and not any(unicodedata.category(c) in ("Cc", "Cs") for c in phase)
    )


def validate_phase(phase: str) -> str:
    require(safe_label(phase))
    return phase


class PermanentError(Exception):
    """Signal a non-retryable handler failure with an optional custom error_code."""

    def __init__(
        self,
        message: str = "permanent failure",
        *,
        code: str | None = None,
    ):
        require(isinstance(message, str) and bool(message.strip()))
        if code is not None:
            validate_error_code(code)
        self.message = message
        self.code = code
        super().__init__(message)


class RetryAfterError(Exception):
    """Signal a retryable handler failure with an explicit delay in milliseconds."""

    def __init__(
        self,
        delay_ms: int,
        message: str = "retry requested",
        *,
        code: str | None = None,
    ):
        require(type(delay_ms) is int and 0 <= delay_ms <= _MAX_DELAY_MS)
        require(isinstance(message, str) and bool(message.strip()))
        if code is not None:
            validate_error_code(code)
        self.delay_ms = delay_ms
        self.message = message
        self.code = code
        super().__init__(message)
