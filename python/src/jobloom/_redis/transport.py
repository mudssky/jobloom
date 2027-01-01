"""One atomic script per operation; no retry on lost or malformed replies."""

from __future__ import annotations

import asyncio
import errno
import hashlib
import re
import ssl
from collections.abc import Callable
from contextlib import suppress
from functools import lru_cache
from importlib.resources import files
from typing import Any, TypeVar, cast
from urllib.parse import unquote, urlsplit

from ..calendar import instant
from ..errors import JobLoomError, fail, require
from ..models import encode_json, valid_text
from . import wire

T = TypeVar("T")
_TIMEOUT = 3


@lru_cache(maxsize=1)
def _script() -> tuple[bytes, str]:
    source = files("jobloom").joinpath("assets").joinpath("dispatch.lua").read_bytes()
    # EVALSHA uses the Redis script identifier, not a security digest.
    return source, hashlib.sha1(source, usedforsecurity=False).hexdigest()


def _endpoint(url: str) -> dict:
    # from_url gives URL query parameters precedence over driver options.
    # Never accept retry, TLS, protocol or resource overrides from a DSN.
    require(valid_text(url) and not any(c.isspace() for c in url))
    try:
        parsed = urlsplit(url)
        require(
            parsed.scheme in ("redis", "rediss")
            and bool(parsed.hostname)
            and not parsed.netloc.endswith(":")
            and parsed.port != 0
            and not parsed.query
            and not parsed.fragment
            and re.fullmatch(r"/?(?:[0-9]{1,9})?", parsed.path)
        )
        return {
            "host": parsed.hostname,
            "port": parsed.port or 6379,
            "db": int(parsed.path.lstrip("/") or 0),
            "username": unquote(parsed.username, errors="strict")
            if parsed.username
            else None,
            "password": unquote(parsed.password, errors="strict")
            if parsed.password
            else None,
            "tls": parsed.scheme == "rediss",
        }
    except ValueError:
        fail("invalid_argument")


def _offline(exc: Exception) -> bool:
    from redis.exceptions import ConnectionError as RedisConnectionError
    from redis.exceptions import TimeoutError as RedisTimeoutError

    # redis-py wraps OS failures in ConnectionError. Authentication failures,
    # ACL denials, TLS validation and pool contention are not connectivity loss.
    cause = exc.__cause__ or exc.__context__
    if isinstance(exc, ssl.SSLError) or isinstance(cause, ssl.SSLError):
        return False
    if isinstance(exc, (EOFError, RedisTimeoutError, asyncio.TimeoutError)):
        return True
    if type(exc) is RedisConnectionError:
        if exc.args == ("Connection closed by server.",):
            return True
        exc = cause
    return isinstance(exc, (ConnectionError, EOFError, asyncio.TimeoutError)) or (
        isinstance(exc, OSError)
        and exc.errno
        in (errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ENETDOWN, errno.ETIMEDOUT)
    )


class Link:
    """Single-event-loop pool and epoch-guarded reachability observations."""

    def __init__(
        self,
        url: str,
        prefix: str,
        read_only: bool,
        pool_size: int,
        on_loss: Callable[[], None],
    ):
        endpoint = _endpoint(url)
        try:
            import redis
            from redis.asyncio.connection import ConnectionPool, SSLConnection
            from redis.asyncio.retry import Retry
            from redis.backoff import NoBackoff
        except ImportError:
            fail("backend_unavailable")

        if endpoint.pop("tls"):
            endpoint.update(
                connection_class=SSLConnection,
                ssl_check_hostname=True,
                ssl_cert_reqs="required",
            )
        self._pool = ConnectionPool(
            **endpoint,
            protocol=2,
            max_connections=pool_size,
            socket_timeout=_TIMEOUT,
            socket_connect_timeout=_TIMEOUT,
            retry=Retry(NoBackoff(), 0),
        )
        self._legacy = redis.VERSION < (5, 3)
        self._slots = asyncio.Semaphore(pool_size)
        self._prefix = prefix
        self._loss = on_loss
        self._state = "starting"
        self.epoch = 0
        self.read_only = read_only
        self._monitor: asyncio.Task | None = None
        self._closing: asyncio.Task | None = None

    @property
    def online(self) -> bool:
        return self._state == "online"

    @property
    def offline(self) -> bool:
        return self._state == "offline"

    @property
    def closed(self) -> bool:
        return self._state == "closed"

    def _transition(self, epoch: int, state: str) -> None:
        # A late reply on an obsolete socket cannot evict its successor.
        if self.epoch != epoch or self.closed or self._state == state:
            return
        self._state = state
        self.epoch += 1
        if not self.online:
            self._loss()

    async def start(self, allow_fallback: bool) -> None:
        try:
            await self.call("time", {}, instant, probe=True)
        except JobLoomError:
            if not (allow_fallback and self.offline):
                raise
        if not self.read_only:
            self._monitor = asyncio.create_task(self._watch())

    async def _watch(self) -> None:
        # A pending I/O future can finish at the same instant as cancellation
        # (notably wait_for on Python 3.10). Closing is a durable stop condition,
        # not just a one-shot signal the driver might consume.
        while not self.closed:
            await asyncio.sleep(0.5)
            if self.closed:
                return
            with suppress(JobLoomError):
                # Validate the layout as well as the socket, not just PING.
                await self.call("time", {}, instant, probe=True)

    async def close(self) -> None:
        if self._closing is None:
            self._transition(self.epoch, "closed")
            self._closing = asyncio.create_task(self._shutdown())
        await asyncio.shield(self._closing)

    async def _shutdown(self) -> None:
        if self._monitor is not None:
            self._monitor.cancel()
            await asyncio.gather(self._monitor, return_exceptions=True)
        # Shut down only after all borrowed connections have been returned.
        for _ in range(self._pool.max_connections):
            await self._slots.acquire()
        for _ in range(self._pool.max_connections):
            self._slots.release()  # let any waiters observe the closed state
        try:
            await self._pool.disconnect()
        except Exception:  # noqa: BLE001 - driver diagnostics may include credentials
            fail("backend_unavailable")

    async def _send(self, op: str, body: bytes, epoch: int) -> bytes:
        from redis.exceptions import NoScriptError

        script, sha = _script()
        args = (1, self._prefix, op, body)
        connection = None
        sent = False
        try:
            # Split acquisition from transmission. A dial or handshake failure
            # cannot be mistaken for the lost acknowledgement of a write.
            connection = await self._pool.get_connection(
                *(("EVALSHA",) if self._legacy else ())
            )
            require(self.epoch == epoch, "backend_unavailable")
            sent = True
            if self.read_only:
                await connection.send_command("EVAL_RO", script, *args)
            else:
                await connection.send_command("EVALSHA", sha, *args)
                try:
                    return await connection.read_response()
                except NoScriptError:
                    # Only NOSCRIPT proves the script never ran.
                    await connection.send_command("EVAL", script, *args)
            return await connection.read_response()
        except asyncio.CancelledError:
            # A cancellation between send and receive must not leave an
            # unread acknowledgement on the next caller's socket.
            if connection is not None:
                with suppress(Exception):
                    await connection.disconnect(nowait=True)
            raise
        except JobLoomError:
            raise
        except Exception as exc:  # noqa: BLE001 - sanitize every driver/transport failure
            self._transition(epoch, "offline" if _offline(exc) else "refused")
            fail(
                "outcome_unknown"
                if sent and op not in wire.READS
                else "backend_unavailable"
            )
        finally:
            if connection is not None:
                await self._pool.release(connection)

    async def call(
        self, op: str, args: dict, convert: Callable[[Any], T], *, probe: bool = False
    ) -> T:
        require(not self.read_only or op in wire.READS, "forbidden")
        require(
            not self.closed and (probe or self.online or self.read_only),
            "backend_unavailable",
        )
        body = encode_json(args).encode()
        require(len(body) <= 8 << 20)
        epoch = self.epoch
        for _ in range(64):
            async with self._slots:
                require(self.epoch == epoch, "backend_unavailable")
                raw = await self._send(op, body, epoch)
            try:
                result = wire.decode(raw, op, convert)
            except JobLoomError:
                if probe:
                    self._transition(epoch, "refused")
                raise
            if result is not wire.AGAIN:
                if probe or self.read_only:
                    self._transition(epoch, "online")
                return cast(T, result)
            # Confirmed housekeeping-only promotion. Yield for cancellation
            # before asking for the same claim again.
            await asyncio.sleep(0)
        fail("rate_limited")
