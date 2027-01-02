from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from enum import Enum
from typing import Any, Literal

from .calendar import MAX_MS, cron_plan, instant, next_cron, normalize_timezone


class Priority(int, Enum):
    LOW = -10
    NORMAL = 0
    HIGH = 10
    URGENT = 100


class BackendMode(str, Enum):
    MEMORY = "memory"
    SQLITE = "sqlite"
    POSTGRES = "postgres"
    REDIS = "redis"
    REDIS_MEMORY_FALLBACK = "redis_memory_fallback"


class FallbackPolicy(str, Enum):
    FAIL_CLOSED = "fail_closed"
    FALLBACK_MEMORY = "fallback_memory"


# Only complete prefixes of this ordered catalog can be upgraded.
_SQL_REVISIONS = {
    "0001": (
        "schema_migrations",
        "runs",
        "jobs",
        "attempts",
        "schedules",
        "schedule_runs",
        "leader_leases",
        "cache",
    ),
    "0002": ("workers", "resource_limits"),
    "0003": ("configs", "config_schemas"),
    "0004": ("queue_pauses",),
    "0005": ("run_finishes",),
    "0006": ("job_steps",),
}
_LOGICAL_TABLES = tuple(name for tables in _SQL_REVISIONS.values() for name in tables)


@dataclass(frozen=True, slots=True)
class DatabaseNamingConfig:
    schema: str | None = None
    table_prefix: str = "jobloom_"

    def table(
        self, logical: str, *, dialect: Literal["sqlite", "postgres"] = "postgres"
    ) -> str:
        """Quote one allowlisted table in its validated namespace, not SQL values."""
        if (
            dialect not in ("sqlite", "postgres")
            or not isinstance(self.table_prefix, str)
            or not isinstance(logical, str)
            or logical not in _LOGICAL_TABLES
        ):
            raise ValueError("invalid_argument: unknown dialect or logical table")
        prefix = self.table_prefix or "jobloom_"
        schema = self.schema if dialect == "postgres" else None
        for name in (prefix, schema):
            if name is not None and (
                not isinstance(name, str)
                or len(name) > 63
                or not re.fullmatch(r"[a-z_][a-z0-9_]*", name)
            ):
                raise ValueError("invalid_argument: invalid SQL identifier")
        # Include the longest derived name: PostgreSQL truncates overlong names.
        if len(prefix) + len("idx_schedule_runs_sched") > 63:
            raise ValueError("invalid_argument: prefix too long")
        table = f'"{prefix}{logical}"'
        return f'"{schema}".{table}' if schema else table


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    backoff_mode: Literal["fixed", "exponential"] = "exponential"
    base_delay_ms: int = 1000
    max_delay_ms: int = 60000
    jitter_ms: int = 250

    def __post_init__(self) -> None:
        if (
            any(
                type(n) is not int or not 0 <= n <= MAX_MS
                for n in (
                    self.max_attempts,
                    self.base_delay_ms,
                    self.max_delay_ms,
                    self.jitter_ms,
                )
            )
            or self.backoff_mode not in ("fixed", "exponential")
            or self.max_attempts < 1
            or self.max_attempts > 2**31 - 1
        ):
            raise ValueError("invalid_argument: invalid retry policy")


@dataclass(frozen=True, slots=True)
class RateLimitPolicy:
    resource: str
    max_concurrency: int | None = None
    min_start_interval_ms: int | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.resource, str)
            or not self.resource.strip()
            or (
                self.max_concurrency is not None
                and (
                    type(self.max_concurrency) is not int
                    or not 1 <= self.max_concurrency <= 2**31 - 1
                )
            )
            or (
                self.min_start_interval_ms is not None
                and (
                    type(self.min_start_interval_ms) is not int
                    or not 0 <= self.min_start_interval_ms <= MAX_MS
                )
            )
        ):
            raise ValueError("invalid_argument: invalid resource limit")


@dataclass(frozen=True, slots=True)
class CachePolicy:
    """Explicit-key caching with optional in-runtime, same-authority fill coalescing."""

    enabled: bool = False
    ttl_seconds: int | None = None
    coalesce: bool = False

    def __post_init__(self) -> None:
        if type(self.coalesce) is not bool or (self.coalesce and not self.enabled):
            raise ValueError("invalid_argument: coalescing requires an enabled cache")
        if type(self.enabled) is not bool or (
            self.ttl_seconds is not None
            and (
                type(self.ttl_seconds) is not int
                or not 1 <= self.ttl_seconds <= 2**31 - 1
            )
        ):
            raise ValueError("invalid_argument: invalid cache TTL")


@dataclass(slots=True)
class ExecutionResult:
    status: Literal["completed", "retry", "failed"]
    result_json: Any = None
    error_code: str | None = None
    error_message: str | None = None
    retry_after_ms: int | None = None

    def __post_init__(self) -> None:
        if any(
            value is not None and not isinstance(value, str)
            for value in (self.error_code, self.error_message)
        ):
            raise ValueError("invalid_argument: invalid handler diagnostic")
        if self.status not in ("completed", "retry", "failed"):
            raise ValueError("invalid_argument: invalid execution status")
        if self.retry_after_ms is not None and (
            self.status != "retry"
            or type(self.retry_after_ms) is not int
            or not 0 <= self.retry_after_ms <= MAX_MS
        ):
            raise ValueError("invalid_argument: invalid retry delay")

    @classmethod
    def completed(cls, result_json: Any = None) -> ExecutionResult:
        return cls(status="completed", result_json=result_json)

    @classmethod
    def retry(
        cls,
        error_message: str,
        *,
        retry_after_ms: int | None = None,
        error_code: str | None = None,
    ) -> ExecutionResult:
        return cls(
            status="retry",
            error_code=error_code,
            error_message=error_message,
            retry_after_ms=retry_after_ms,
        )

    @classmethod
    def failed(
        cls, error_message: str, *, error_code: str | None = None
    ) -> ExecutionResult:
        return cls(status="failed", error_code=error_code, error_message=error_message)


@dataclass(slots=True)
class ScheduleDef:
    id: str
    name: str = ""
    cron_expr: str | None = None
    interval_seconds: int | None = None
    timezone: str = "UTC"
    mode: Literal["cas", "leader"] = "cas"
    allow_concurrent: bool = False
    description: str | None = None

    def __post_init__(self) -> None:
        self._validate_calendar(stored=False)

    def _validate_calendar(self, *, stored: bool) -> None:
        if (
            not isinstance(self.id, str)
            or not self.id.strip()
            or self.id in (".", "..")
            or any(c in self.id for c in ("/", "\\"))
            or not isinstance(self.timezone, str)
            or not isinstance(self.name, str)
            or any(unicodedata.category(c) in ("Cc", "Cs") for c in self.id + self.name)
            or type(self.allow_concurrent) is not bool
            or self.mode not in ("cas", "leader")
        ):
            raise ValueError("invalid_argument: invalid schedule")
        self.name = self.name or self.id
        if (self.cron_expr is None) == (self.interval_seconds is None):
            raise ValueError("invalid_argument: choose exactly one trigger")
        if self.interval_seconds is not None:
            if (
                type(self.interval_seconds) is not int
                or not 1 <= self.interval_seconds <= 2**31 - 1
            ):
                raise ValueError("invalid_argument: invalid interval")
        elif self.cron_expr is not None:
            if not isinstance(self.cron_expr, str) or not self.cron_expr.strip():
                raise ValueError("invalid_argument: invalid cron expression")
            if not stored:
                cron_plan(self.cron_expr)
        zone = normalize_timezone(self.timezone)
        if zone is not None:
            self.timezone = zone
        elif not stored:
            raise ValueError("invalid_argument: unknown time zone")

    @classmethod
    def every(cls, schedule_id: str, seconds: int, **options: Any) -> ScheduleDef:
        """Create a fixed-rate schedule in integral seconds."""
        return cls(id=schedule_id, interval_seconds=seconds, **options)

    @classmethod
    def cron(cls, schedule_id: str, expression: str, **options: Any) -> ScheduleDef:
        """Create a numeric five- or six-field cron schedule."""
        return cls(id=schedule_id, cron_expr=expression, **options)

    def next_after(self, anchor: int, now: int) -> int:
        """Coalesce overdue ticks without drifting from the scheduled anchor."""
        now = instant(now)
        if self.interval_seconds is not None:
            width = self.interval_seconds * 1000
            anchor = instant(anchor)
            return instant(anchor + (max(now - anchor, 0) // width + 1) * width)
        assert self.cron_expr is not None
        return next_cron(self.cron_expr, self.timezone, now)
