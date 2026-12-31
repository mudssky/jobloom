from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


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


@dataclass(frozen=True, slots=True)
class DatabaseNamingConfig:
    schema: str | None = None
    table_prefix: str = "jobloom_"

    def table(self, logical: str) -> str:
        base = f"{self.table_prefix}{logical}"
        return f"{self.schema}.{base}" if self.schema else base


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    backoff_mode: str = "exponential"  # fixed | exponential
    base_delay_ms: int = 1000
    max_delay_ms: int = 60000
    jitter_ms: int = 250


@dataclass(frozen=True, slots=True)
class RateLimitPolicy:
    resource: str
    max_concurrency: int | None = None
    min_start_interval_ms: int | None = None


@dataclass(frozen=True, slots=True)
class CachePolicy:
    enabled: bool = False
    ttl_seconds: int | None = None


@dataclass(slots=True)
class ExecutionResult:
    status: str  # completed | retry | failed
    result_json: dict[str, Any] | None = None
    error_code: str | None = None
    error_message: str | None = None
    retry_after_ms: int | None = None

    @classmethod
    def completed(cls, result_json: dict[str, Any] | None = None) -> ExecutionResult:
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
    name: str
    cron_expr: str | None = None
    interval_seconds: int | None = None
    timezone: str = "UTC"
    mode: str = "cas"
    allow_concurrent: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)
