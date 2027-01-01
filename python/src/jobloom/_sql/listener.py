"""One dedicated PostgreSQL listener per compatible event loop and authority."""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import suppress
from typing import Any

from ..errors import fail, require


def _identity(dsn: str, connection: Any) -> bytes:
    # Include effective defaults (role, endpoint, TLS options) and the original
    # client configuration. Never put credentials or these keys in diagnostics.
    info = connection.info
    parts = (
        dsn,
        info.host,
        info.port,
        info.dbname,
        info.user,
        info.password,
        sorted(info.get_parameters().items()),
        connection.pgconn.ssl_in_use,
    )
    return hashlib.sha256(repr(parts).encode()).digest()


class Listener:
    """Each subscriber owns its event. No query, term or transaction uses this socket."""

    _shared: dict[tuple[asyncio.AbstractEventLoop, bytes, str], Listener] = {}

    def __init__(self, dsn: str, key: tuple[asyncio.AbstractEventLoop, bytes, str]):
        self._dsn = dsn
        self._key = key
        self._lock = asyncio.Lock()
        self._events: set[asyncio.Event] = set()
        self._task: asyncio.Task | None = None
        self.connection: Any = None

    @classmethod
    async def subscribe(
        cls, dsn: str, connection: Any, channel: str, wake: asyncio.Event
    ) -> Listener:
        """Join only after LISTEN succeeds; release even a cancelled initial signup."""
        key = (asyncio.get_running_loop(), _identity(dsn, connection), channel)
        listener = cls._shared.get(key)
        if listener is None:
            listener = cls._shared[key] = cls(dsn, key)
        listener._events.add(wake)
        try:
            async with listener._lock:
                if listener._task is None:
                    listener.connection = await listener._connect()
                    listener._task = asyncio.create_task(listener._watch())
            return listener
        except BaseException:
            await listener.unsubscribe(wake)
            raise

    async def _connect(self) -> Any:
        import psycopg

        connection = None
        try:
            connection = await psycopg.AsyncConnection.connect(
                self._dsn, autocommit=True, connect_timeout=5
            )
            require(
                _identity(self._dsn, connection) == self._key[1], "backend_unavailable"
            )
            # The channel is a fixed prefix followed by a hex digest.
            await connection.execute(f'LISTEN "{self._key[2]}"')
            return connection
        except BaseException as exc:
            if connection is not None:
                with suppress(Exception):
                    await connection.close()
            if not isinstance(exc, Exception):
                raise
            fail("backend_unavailable")

    def _wake(self) -> None:
        for event in self._events:
            event.set()

    async def _watch(self) -> None:
        backoff = 0.1
        while self._events:
            try:
                if self.connection is None:
                    self.connection = await self._connect()
                    self._wake()  # reconcile changes missed during the disconnect
                async for _ in self.connection.notifies():
                    backoff = 0.1
                    self._wake()
            except Exception:  # noqa: BLE001 - fall back to polling, never log driver text
                self._wake()
            finally:
                if self.connection is not None:
                    with suppress(Exception):
                        await self.connection.close()
                    self.connection = None
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 5)

    async def unsubscribe(self, wake: asyncio.Event) -> None:
        """The last subscriber stops reconnects and closes the dedicated session."""
        self._events.discard(wake)
        if self._events:
            return
        self._shared.pop(self._key, None)
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        # The task could have been cancelled before entering its finally block.
        if self.connection is not None:
            with suppress(Exception):
                await self.connection.close()
            self.connection = None
