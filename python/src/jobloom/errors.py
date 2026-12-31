"""Stable v1 domain errors. Never interpolate driver or handler messages."""

from __future__ import annotations

from typing import NoReturn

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
