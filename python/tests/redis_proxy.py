"""A loopback-only RESP2 fault injector. Never change the upstream server."""

from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import suppress
from urllib.parse import urlsplit


async def _frame(reader: asyncio.StreamReader) -> tuple[bytes, list[bytes]]:
    line = await reader.readuntil(b"\r\n")
    if line[:1] == b"$":
        length = int(line[1:-2])
        assert -1 <= length <= 16 << 20
        return line + (await reader.readexactly(length + 2) if length >= 0 else b""), []
    if line[:1] != b"*":
        return line, []
    count = int(line[1:-2])
    assert 0 < count < 32
    values = [(await _frame(reader))[0] for _ in range(count)]
    return line + b"".join(values), [v.partition(b"\r\n")[2][:-2] for v in values]


class Proxy:
    """Disconnect only this test's SDK sockets, or drop one confirmed response."""

    def __init__(self, url: str, *, online: bool = True):
        self._target = urlsplit(url)
        if self._target.scheme != "redis":
            raise AssertionError(
                "fault injection needs the isolated plain RESP2 server"
            )
        self._writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task] = set()
        self.online = online
        self.drop: str | None = None
        self.miss: str | None = None
        self.hold: str | None = None
        self.held = asyncio.Event()
        self.resume = asyncio.Event()
        self.replies: Counter[str] = Counter()
        self.commands: Counter[str] = Counter()

    async def __aenter__(self):
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        host, port = self._server.sockets[0].getsockname()
        user, sep, _ = self._target.netloc.rpartition("@")
        self.url = self._target._replace(netloc=f"{user}{sep}{host}:{port}").geturl()
        return self

    async def __aexit__(self, *exc):
        self._server.close()
        self.resume.set()
        self.disconnect()
        await self._server.wait_closed()
        await asyncio.gather(*self._tasks)

    def disconnect(self) -> None:
        self.online = False
        for writer in tuple(self._writers):
            writer.close()

    async def _serve(self, incoming, outgoing):
        task = asyncio.current_task()
        self._tasks.add(task)
        clients = [outgoing]
        self._writers.add(outgoing)
        try:
            if not self.online:
                return
            remote, upstream = await asyncio.open_connection(
                self._target.hostname, self._target.port or 6379
            )
            clients.append(upstream)
            self._writers.add(upstream)
            while self.online:
                request, parts = await _frame(incoming)
                if (
                    self.miss
                    and parts[0].upper() == b"EVALSHA"
                    and parts[4] == self.miss.encode()
                ):
                    # Provoke a real NOSCRIPT on this command without ever
                    # flushing the server-wide script cache.
                    self.miss = None
                    request = request.replace(parts[1], b"0" * len(parts[1]), 1)
                upstream.write(request)
                await upstream.drain()
                response, _ = await _frame(remote)
                if parts and parts[0].upper() in (b"EVALSHA", b"EVAL", b"EVAL_RO"):
                    # Never retain raw arguments, credentials or business JSON.
                    self.commands[parts[0].decode().upper()] += 1
                    if response.startswith(b"$"):
                        op = parts[4].decode()
                        self.replies[op] += 1
                        if op == self.drop:
                            self.drop = None
                            return
                        if op == self.hold:
                            self.hold = None
                            self.held.set()
                            await self.resume.wait()
                outgoing.write(response)
                await outgoing.drain()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            for writer in clients:
                writer.close()
                with suppress(OSError):
                    await writer.wait_closed()
                self._writers.discard(writer)
            self._tasks.discard(task)
