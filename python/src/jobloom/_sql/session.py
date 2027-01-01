"""Native async drivers sharing bound SQL, exact int64s and explicit row codecs."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import fields
from datetime import timedelta
from typing import Any, TypeVar

from ..calendar import EPOCH, instant, wall_ms
from ..dispatch import StoredPayload
from ..errors import JobLoomError, fail, require
from ..models import (
    Attempt,
    Job,
    ResourceLimit,
    Run,
    ScheduleRun,
    ScheduleState,
    encode_json,
)
from ..transitions import INVALID
from .layout import SQLITE_CLOCK, Layout

R = TypeVar("R")
T = TypeVar("T", Job, Attempt, ResourceLimit, Run, ScheduleState, ScheduleRun)
_TABLES = {
    Job: "jobs",
    Attempt: "attempts",
    ResourceLimit: "resource_limits",
    Run: "runs",
    ScheduleState: "schedules",
    ScheduleRun: "schedule_runs",
}
_COLUMNS = {model: tuple(f.name for f in fields(model)) for model in _TABLES}
_BOOL = ("allow_concurrent", "paused", "enabled", "deleted", "retired_once")
_PRIVATE_TEXT = ("target_json", "on_finish_json")


class SQLiteBusyError(JobLoomError):
    """A SQLite busy result. Restart the whole owning transaction, not a statement.

    Python 3.11+ exposes the extended SQLite code, including BUSY_SNAPSHOT
    (517). Older Python exposes only an error message; never invent code 517.
    """

    def __init__(self, code: int):
        self.sqlite_code = code
        self.restart_required = True
        super().__init__("backend_unavailable")


async def retry_busy(work: Callable[[], Awaitable[R]]) -> R:
    """Retry only managed, restartable units after a confirmed SQLite busy.

    WAL initialization can return SQLITE_BUSY without invoking the driver's
    busy handler. Reopen the whole independent transaction on a fresh snapshot;
    never apply this helper to host transactions or uncertain commits.
    """
    started = asyncio.get_running_loop().time()
    for retry in range(5):
        try:
            return await work()
        except SQLiteBusyError:
            if retry == 4 or asyncio.get_running_loop().time() - started >= 5:
                raise
            await asyncio.sleep(0.005 * (2**retry))
    raise AssertionError("unreachable")


def driver_error(exc: Exception, *, commit: bool = False) -> JobLoomError:
    """Map native failures without returning their SQL, connection or row text."""
    state = getattr(exc, "sqlstate", None)
    code = getattr(exc, "sqlite_errorcode", None)
    if type(exc).__module__ == "sqlite3":
        if code is None:
            # sqlite3 only added sqlite_errorcode to exceptions in Python 3.11.
            message = str(exc)
            if message == "database is locked":
                code = 5
            elif message.startswith("UNIQUE constraint failed"):
                code = 2067
            elif message.startswith("attempt to write a readonly database"):
                code = 8
        if code is not None and code & 255 == 5:
            return SQLiteBusyError(code)
        if code is not None and code & 255 == 8:
            return JobLoomError("forbidden")
    if state == "23505" or code in (1555, 2067):
        return JobLoomError("already_exists")
    if state in ("25006", "42501"):
        return JobLoomError("forbidden")
    if state in ("22003", "23514", "23502", "23503", "22021", "22P02", "22P05") or (
        code is not None and code & 255 == 19
    ):
        return JobLoomError("invalid_argument")
    if commit and (
        not state or state.startswith("08") or state in ("57P01", "57P02", "57P03")
    ):
        return JobLoomError("outcome_unknown")
    return JobLoomError("backend_unavailable")


def _time(name: str) -> bool:
    return name.endswith("_at") or name in (
        "locked_until",
        "scheduled_for",
        "last_scheduled_for",
        "execution_deadline",
        "cooldown_until",
    )


class Session:
    """All identifier fragments come from Layout or fixed internal field sets."""

    def __init__(self, connection: Any, layout: Layout):
        self.connection = connection
        self.layout = layout
        self.pg = layout.pg
        self.collation = ' COLLATE "C"' if self.pg else ""
        self.live = "clock_timestamp()" if self.pg else SQLITE_CLOCK
        self.jobs = layout.tables["jobs"]
        self.steps = layout.tables["job_steps"]
        self.runs = layout.tables["runs"]
        self.finishes = layout.tables["run_finishes"]
        self.attempts = layout.tables["attempts"]
        self.schedules = layout.tables["schedules"]
        self.executions = layout.tables["schedule_runs"]
        self.leaders = layout.tables["leader_leases"]
        self.cache = layout.tables["cache"]
        self.workers = layout.tables["workers"]
        self.resource_limits = layout.tables["resource_limits"]
        self.pauses = layout.tables["queue_pauses"]
        self.configs = layout.tables["configs"]
        self.config_schemas = layout.tables["config_schemas"]
        self.woke = False

    async def wake(self) -> None:
        """Polling-only writers still signal peers, and only on transaction commit."""
        if self.woke:
            return
        self.woke = True
        if self.pg:
            await self.execute("SELECT pg_notify(?,'')", self.layout.channel)

    def lock(self, skip: bool = False) -> str:
        if not self.pg:
            return ""
        return " FOR UPDATE SKIP LOCKED" if skip else " FOR UPDATE"

    async def scope_lock(
        self, table: str, key: str | list[str], *, shared: bool = False
    ) -> None:
        """Fence absent rows too. Use the same physical-table identity across SDKs."""
        if self.pg:
            lock = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
            await self.execute(
                f"""SELECT {lock}(hashtextextended(k,to_regclass(?)::oid::bigint))
                    FROM (SELECT k FROM unnest(?::text[]) AS keys(k) ORDER BY k COLLATE "C") ordered""",
                table,
                [key] if isinstance(key, str) else key,
            )

    def stamp(self, ms: int | None) -> Any:
        if ms is None:
            return None
        ms = instant(ms)
        return EPOCH + timedelta(milliseconds=ms) if self.pg else ms

    def encode(self, name: str, value: Any) -> Any:
        if value is None and name not in ("payload_json", "value_json"):
            return None
        if _time(name):
            return self.stamp(value)
        if name.endswith("_json") and name not in _PRIVATE_TEXT:
            if self.pg:
                from psycopg.types.json import Jsonb

                if isinstance(value, StoredPayload):
                    return Jsonb(value, dumps=lambda payload: payload.text)
                return Jsonb(value, dumps=encode_json)
            return (
                value.text if isinstance(value, StoredPayload) else encode_json(value)
            )
        return value

    def decode(self, name: str, value: Any) -> Any:
        if value is None:
            return None
        if _time(name):
            return instant(value)
        if name in _BOOL:
            require(value in (0, 1), INVALID)
            return bool(value)
        if not self.pg and name.endswith("_json") and name not in _PRIVATE_TEXT:
            try:
                return json.loads(value)
            except (ValueError, TypeError, RecursionError):
                fail(INVALID)
        return value

    def record(self, model: type[T], row: tuple) -> T:
        try:
            return model(
                **{
                    k: self.decode(k, v)
                    for k, v in zip(_COLUMNS[model], row, strict=True)
                }
            )
        except (TypeError, ValueError):
            fail(INVALID)

    async def _query(self, sql: str, args: tuple, *, fetch: bool) -> Any:
        try:
            if self.pg:
                from psycopg.rows import tuple_row

                cursor = self.connection.cursor(row_factory=tuple_row)
                sql = sql.replace("?", "%s")
            else:
                cursor = self.connection.cursor()
            async with cursor as cur:
                if not self.pg:
                    cur.row_factory = None
                await cur.execute(sql, args)
                return await cur.fetchall() if fetch else cur.rowcount
        except JobLoomError:
            raise
        except Exception as exc:  # noqa: BLE001 - driver diagnostics contain parameters
            raise driver_error(exc, commit=sql == "COMMIT") from None

    async def execute(self, sql: str, *args: Any) -> int:
        return await self._query(sql, args, fetch=False)

    async def change(self, sql: str, *args: Any, mismatch: str = INVALID) -> None:
        require(await self.execute(sql, *args) == 1, mismatch)

    async def rows(self, sql: str, *args: Any) -> list[tuple]:
        return await self._query(sql, args, fetch=True)

    async def scalar(self, sql: str, *args: Any) -> Any:
        rows = await self.rows(sql, *args)
        require(bool(rows), "not_found")
        return rows[0][0]

    async def now(self) -> int:
        if not self.pg:
            return wall_ms()
        return await self.scalar(
            "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint"
        )

    async def records(self, model: type[T], suffix: str = "", *args: Any) -> list[T]:
        cols = ",".join(_COLUMNS[model])
        table = self.layout.tables[_TABLES[model]]
        rows = await self.rows(f"SELECT {cols} FROM {table} {suffix}", *args)
        return [self.record(model, row) for row in rows]

    async def validate_target(self, private: str | None) -> None:
        """A valid JSON string can still be illegal in PostgreSQL JSONB (e.g. NUL).

        Reject at definition time, before TEXT can poison later settlement.
        Do not fetch, rewrite or log the business value.
        """
        if self.pg and private is not None:
            await self.execute(
                "SELECT ?::jsonb IS NOT NULL", json.loads(private)["payload_json"]
            )

    async def find(
        self, model: type[T], identifier: str, *, lock: bool = False, skip: bool = False
    ) -> T | None:
        suffix = "WHERE id=?" + (self.lock(skip) if lock else "")
        records = await self.records(model, suffix, identifier)
        return records[0] if records else None

    async def get(self, model: type[T], identifier: str, *, lock: bool = False) -> T:
        row = await self.find(model, identifier, lock=lock)
        require(row is not None, "not_found")
        return row

    async def insert(self, rows: list[T], *, ignore: bool = False) -> int:
        """Chunk bound parameters, never the surrounding atomic transaction."""
        model = type(rows[0])
        table = self.layout.tables[_TABLES[model]]
        cols = _COLUMNS[model]
        group = "(" + ",".join("?" for _ in cols) + ")"
        inserted = 0
        for i in range(0, len(rows), 32):
            chunk = rows[i : i + 32]
            values = [self.encode(k, getattr(item, k)) for item in chunk for k in cols]
            statement = f"INSERT INTO {table} ({','.join(cols)}) VALUES " + ",".join(
                [group] * len(chunk)
            )
            if ignore:
                statement += " ON CONFLICT DO NOTHING"
            inserted += await self.execute(statement, *values)
        require(ignore or inserted == len(rows), INVALID)
        return inserted

    async def update(
        self,
        record: T,
        columns: str,
        guard: str = "",
        *args: Any,
        mismatch: str | None = INVALID,
    ) -> bool:
        """Update only changed columns and recheck any ownership predicate in SQL."""
        keys = columns.split()
        model = type(record)
        require(set(keys) <= set(_COLUMNS[model]), "internal_error")
        table = self.layout.tables[_TABLES[model]]
        sets = ",".join(k + "=?" for k in keys)
        values = [self.encode(k, getattr(record, k)) for k in keys]
        changed = await self.execute(
            f"UPDATE {table} SET {sets} WHERE id=?" + guard,
            *values,
            record.id,
            *args,
        )
        if mismatch is not None:
            require(changed == 1, mismatch)
        return changed == 1
