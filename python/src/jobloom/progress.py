"""Opt-in bounded progress events. Never pass storage rows to a renderer."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import TextIO

from .errors import PROBLEMS
from .models import JOB_STATES


@dataclass(frozen=True, slots=True)
class Observation:
    """Low-cardinality status after a confirmed transition, or a safe error."""

    kind: str
    status: str | None = None
    code: str | None = None
    count: int = 0
    cache_hit: bool = False
    wait_ms: int | None = None
    duration_ms: int | None = None


class ProgressReporter:
    """Render one summary per event. Rich is optional even on a terminal."""

    def __init__(self, stream: TextIO | None = None):
        self.stream = stream if stream is not None else sys.stderr
        self._console = None
        if getattr(self.stream, "isatty", lambda: False)():
            try:
                from rich.console import Console
            except ImportError:
                return
            self._console = Console(
                file=self.stream, force_terminal=True, highlight=False, markup=False
            )

    def __call__(self, event: Observation) -> None:
        kind = (
            event.kind
            if event.kind
            in ("job_settled", "schedule_settled", "rescued", "leadership", "error")
            else "error"
        )
        fields = [f"event={kind}"]
        if event.status in (
            *JOB_STATES,
            "failed",
            "skipped",
            "single",
            "leader",
            "standby",
            "unavailable",
        ):
            fields.append(f"status={event.status}")
        if event.code in PROBLEMS:
            fields.append(f"code={event.code}")
        if type(event.count) is int and event.count > 0:
            fields.append(f"count={event.count}")
        if event.cache_hit:
            fields.append("cache_hit=true")
        line = " ".join(fields)
        if self._console is not None:
            self._console.print(
                line, style="red" if kind == "error" else "cyan", soft_wrap=True
            )
        else:
            print(line, file=self.stream, flush=True)
