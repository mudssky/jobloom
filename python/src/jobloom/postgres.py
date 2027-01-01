"""Optional psycopg async adapter. Importing this module does not load psycopg."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from ._sql import schedules
from ._sql.session import Session, driver_error
from ._sql.store import _DEFAULT_NAMES, SQLStore
from .calendar import MAX_MS
from .contracts import BackendMode, DatabaseNamingConfig
from .errors import JobLoomError, require
from .models import LeaderGuard, check_int, valid_text


@dataclass(slots=True)
class _Term:
    session: Session
    guard: LeaderGuard
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    watcher: asyncio.Task | None = None


class PostgresBackend(SQLStore):
    """A bounded query pool plus a monitored connection per active leader term.

    The durable generation in leader_leases, not an advisory lock or a
    connectivity flag, is the shared authority across the v1 SDKs.
    """

    mode = BackendMode.POSTGRES

    @classmethod
    async def open(
        cls,
        dsn: str,
        *,
        naming: DatabaseNamingConfig = _DEFAULT_NAMES,
        auto_migrate: bool = False,
        read_only: bool = False,
        pool_size: int = 4,
        enable_listen_notify: bool | None = None,
    ) -> PostgresBackend:
        """Verify or explicitly initialize a namespace; acquire connections lazily."""
        require(
            valid_text(dsn) and type(auto_migrate) is bool and type(read_only) is bool
        )
        if enable_listen_notify is not None:
            require(type(enable_listen_notify) is bool)
        notify = (not read_only) if enable_listen_notify is None else enable_listen_notify
        require(not (read_only and (auto_migrate or notify)))
        check_int(pool_size, maximum=256)
        store = cls(naming, read_only)
        store._dsn = dsn
        store._notify = notify
        store._wakeup_event: asyncio.Event | None = asyncio.Event() if notify else None
        store._listener_task: asyncio.Task[None] | None = None
        store._listener_conn: Any = None
        store._pool: asyncio.LifoQueue[Session | None] = asyncio.LifoQueue(pool_size)
        for _ in range(pool_size):
            store._pool.put_nowait(None)
        store._lifecycle = asyncio.Lock()
        store._closing: asyncio.Task | None = None
        store._terms: dict[tuple[str, int], _Term] = {}
        try:
            await store._prepare(auto_migrate)
            if notify:
                listener = await store._listen_connect()
                store._listener_conn = listener
                store._listener_task = asyncio.create_task(store._listen_loop(listener))
        except BaseException:
            await store.close()
            raise
        return store

    @property
    def notify_enabled(self) -> bool:
        return self._notify

    @property
    def wakeup_event(self) -> asyncio.Event | None:
        return self._wakeup_event

    def _fire_wakeup(self) -> None:
        if self._wakeup_event is not None:
            self._wakeup_event.set()

    async def _listen_connect(self) -> Any:
        q = await self._connect()
        try:
            await q.execute(f'LISTEN "{self._layout.channel}"')
        except BaseException:
            await q.connection.close()
            raise
        return q.connection

    async def _listen_loop(self, conn: Any) -> None:
        """Listen on the namespace PG channel and coalesce wakeups; reconnect with backoff."""
        backoff = 0.1
        cur = conn
        try:
            while not self._closed:
                if cur is not None:
                    self._listener_conn = cur
                    try:
                        async for _ in cur.notifies():
                            backoff = 0.1
                            self._fire_wakeup()
                            if self._closed:
                                return
                    except asyncio.CancelledError:
                        raise
                    except Exception:  # noqa: BLE001 - listener reconnects independently
                        pass
                    finally:
                        self._listener_conn = None
                        try:
                            await cur.close()
                        except Exception:  # noqa: BLE001
                            pass
                        cur = None
                if self._closed:
                    return
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 5.0)
                if self._closed:
                    return
                try:
                    cur = await self._listen_connect()
                except asyncio.CancelledError:
                    raise
                except Exception:  # noqa: BLE001
                    cur = None
        finally:
            if cur is not None:
                try:
                    await cur.close()
                except Exception:  # noqa: BLE001
                    pass
            self._listener_conn = None

    async def _connect(self) -> Session:
        try:
            import psycopg

            connection = await psycopg.AsyncConnection.connect(
                self._dsn, autocommit=True, connect_timeout=5
            )
        except Exception as exc:  # noqa: BLE001 - credentials never enter public exceptions
            raise driver_error(exc) from None
        q = Session(connection, self._layout)
        try:
            await q.execute("SET TIME ZONE 'UTC'")
            if self._read_only:
                await q.execute("SET default_transaction_read_only=on")
        except BaseException:
            await connection.close()
            raise
        return q

    @asynccontextmanager
    async def _session(self) -> AsyncIterator[Session]:
        require(not self._closed, "backend_unavailable")
        q = await self._pool.get()
        try:
            require(not self._closed, "backend_unavailable")
            if q is None or q.connection.closed:
                q = await self._connect()
            yield q
        finally:
            # A cancelled or broken session must never leak a transaction
            # into an unrelated operation. A failed command is not replayed.
            if q is not None and (
                q.connection.closed or q.connection.info.transaction_status != 0
            ):
                try:
                    await q.connection.close()
                finally:
                    self._pool.put_nowait(None)
            else:
                self._pool.put_nowait(q)

    def _has_transaction(self, connection: Any) -> bool:
        import psycopg

        return (
            isinstance(connection, psycopg.AsyncConnection)
            and not connection.closed
            and connection.info.transaction_status
            == psycopg.pq.TransactionStatus.INTRANS
        )

    async def try_acquire(
        self, lock_name: str, holder_id: str, ttl_ms: int
    ) -> LeaderGuard | None:
        """Acquire and pin a generation; never reconnect a lost term."""
        self._writable()
        require(valid_text(lock_name) and valid_text(holder_id))
        check_int(ttl_ms, maximum=MAX_MS)
        async with self._lifecycle:
            self._writable()
            q = await self._connect()
            retained = False
            try:
                guard = await self._owned(
                    q, schedules.acquire, lock_name, holder_id, ttl_ms
                )
                if guard is not None:
                    term = _Term(q, guard)
                    self._terms[guard.lock_name, guard.generation] = term
                    term.watcher = asyncio.create_task(self._watch(term))
                    retained = True
                return guard
            finally:
                if not retained:
                    await q.connection.close()

    async def _watch(self, term: _Term) -> None:
        """Signal connection or authority loss; this loop never renews leases."""
        q, guard = term.session, term.guard
        probe = f"""SELECT EXISTS(SELECT 1 FROM {q.leaders}
                 WHERE lock_name=? AND holder_id=? AND generation=? AND expires_at>clock_timestamp())"""
        try:
            while not guard.lost.is_set():
                try:
                    await asyncio.wait_for(guard.lost.wait(), 0.1)
                    break
                except asyncio.TimeoutError:
                    pass
                async with term.lock:
                    if guard.lost.is_set():
                        break
                    current = await asyncio.wait_for(
                        q.scalar(
                            probe, guard.lock_name, guard.holder_id, guard.generation
                        ),
                        1,
                    )
                    if not current:
                        break
        except (JobLoomError, asyncio.TimeoutError):
            guard.lost.set()
        finally:
            guard.lost.set()
            async with term.lock:
                await q.connection.close()
                self._terms.pop((guard.lock_name, guard.generation), None)

    async def _change(
        self, guard: LeaderGuard, ttl_ms: int | None
    ) -> LeaderGuard | None:
        self._writable()
        term = self._terms.get((guard.lock_name, guard.generation))
        if (
            term is None
            or guard.holder_id != term.guard.holder_id
            or guard.lost.is_set()
        ):
            return None
        async with term.lock:
            if term.guard.lost.is_set():
                return None
            try:
                next_term = await self._owned(
                    term.session, schedules.change_term, term.guard, ttl_ms
                )
            except BaseException:
                term.guard.lost.set()
                raise
            if ttl_ms is None or next_term is None:
                term.guard.lost.set()
            return next_term

    async def renew(self, guard: LeaderGuard, ttl_ms: int) -> LeaderGuard | None:
        """CAS on the original connection and generation or signal loss."""
        check_int(ttl_ms, maximum=MAX_MS)
        return await self._change(guard, ttl_ms)

    async def release(self, guard: LeaderGuard) -> bool:
        """Release only a still-live term on this backend's own session."""
        return await self._change(guard, None) is not None

    async def close(self) -> None:
        """Stop monitoring, mark any outstanding guards lost and close the pool."""
        async with self._lifecycle:
            if self._closing is None:
                self._closed = True
                self._closing = asyncio.create_task(self._shutdown())
        # A cancelled closer must not partially drain the queue or leave
        # waiters stranded. Another closer can await the same shutdown.
        await asyncio.shield(self._closing)

    async def _shutdown(self) -> None:
        if self._listener_task is not None:
            self._listener_task.cancel()
            if self._listener_conn is not None:
                try:
                    await self._listener_conn.close()
                except Exception:  # noqa: BLE001
                    pass
            try:
                await self._listener_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._listener_task = None
        terms = list(self._terms.values())
        for term in terms:
            term.guard.lost.set()
        await asyncio.gather(*(term.watcher for term in terms))
        for _ in range(self._pool.maxsize):
            q = await self._pool.get()
            if q is not None:
                await q.connection.close()
        # Wake requests already waiting for a slot. They recheck _closed.
        while not self._pool.full():
            self._pool.put_nowait(None)
