"""Optional aiosqlite driver. A backend owns one serialized async connection."""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from ._sql.session import Session, SQLiteBusyError, driver_error, retry_busy
from ._sql.store import _DEFAULT_NAMES, SQLStore
from .contracts import BackendMode, DatabaseNamingConfig
from .errors import JobLoomError, require
from .models import check_int

__all__ = ["SQLiteBackend", "SQLiteBusyError"]


class SQLiteBackend(SQLStore):
    """One single-host namespace. Open an independent backend for another actor."""

    mode = BackendMode.SQLITE

    @classmethod
    async def open(
        cls,
        path: str | os.PathLike[str],
        *,
        naming: DatabaseNamingConfig = _DEFAULT_NAMES,
        auto_migrate: bool = False,
        read_only: bool = False,
        busy_timeout_ms: int = 5000,
        preserve_journal_mode: bool = False,
        history_limit: int = 100,
    ) -> SQLiteBackend:
        """Open a path or :memory:. No caller-supplied URI can override the mode."""
        require(
            all(
                type(v) is bool
                for v in (auto_migrate, read_only, preserve_journal_mode)
            )
        )
        require(not (auto_migrate and read_only))
        check_int(busy_timeout_ms, maximum=60000)
        require(isinstance(path, (str, os.PathLike)))
        raw = os.fspath(path)
        require(
            isinstance(raw, str)
            and bool(raw.strip())
            and "\0" not in raw
            and not raw.startswith("file:")
            and "://" not in raw
        )
        memory = raw == ":memory:"
        require(not memory or not read_only)
        store = cls(naming, read_only, history_limit)
        store._lock = asyncio.Lock()
        store._wakeup_event: asyncio.Event | None = (
            None if read_only else asyncio.Event()
        )
        mode = "ro" if read_only else "rwc" if auto_migrate else "rw"
        try:
            import aiosqlite

            uri = raw if memory else Path(raw).absolute().as_uri() + "?mode=" + mode
            store._db = await aiosqlite.connect(
                uri,
                uri=not memory,
                isolation_level=None,
                timeout=busy_timeout_ms / 1000,
            )
        except Exception as exc:  # noqa: BLE001 - keep paths and driver diagnostics private
            raise driver_error(exc) from None
        try:
            session = Session(store._db, store._layout)
            await session.execute("PRAGMA foreign_keys=ON")
            if read_only:
                await session.execute("PRAGMA query_only=ON")
            elif not memory and not preserve_journal_mode:
                require(
                    await retry_busy(lambda: session.scalar("PRAGMA journal_mode=WAL"))
                    == "wal",
                    "backend_unavailable",
                )
            await store._prepare(auto_migrate)
        except BaseException:
            await store.close()
            raise
        return store

    @property
    def wakeup_event(self) -> asyncio.Event | None:
        return self._wakeup_event

    def _fire_wakeup(self) -> None:
        if self._wakeup_event is not None:
            self._wakeup_event.set()

    @asynccontextmanager
    async def _session(self) -> AsyncIterator[Session]:
        async with self._lock:
            require(not self._closed, "backend_unavailable")
            yield Session(self._db, self._layout)

    def _has_transaction(self, connection: Any) -> bool:
        import aiosqlite

        try:
            return (
                isinstance(connection, aiosqlite.Connection)
                and connection.in_transaction
            )
        except (ValueError, RuntimeError):
            return False

    async def close(self) -> None:
        """Wait for the current transaction and release the managed connection."""
        async with self._lock:
            if not self._closed:
                self._closed = True
                try:
                    await self._db.close()
                except Exception:  # noqa: BLE001 - hide native diagnostics
                    raise JobLoomError("backend_unavailable") from None
