from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote

from jobloom import Backend, ClaimedJob, EnqueueRequest, Job, JobLoom, JobLoomError

T0 = 1_767_225_600_000


@dataclass
class Clock:
    ms: int = T0
    realtime: float | None = None

    def __call__(self) -> int:
        if self.realtime is not None:
            return self.ms + int((time.monotonic() - self.realtime) * 1000)
        return self.ms


@dataclass
class Case:
    store: Backend
    peer: Backend
    base: int
    clock: Clock | None = None
    database: Any = None

    async def at(self, offset: int) -> None:
        """Live stores own their clock; only Memory supports equality injection."""
        await self.until(self.base + offset)

    async def until(self, target: int) -> None:
        if self.clock is not None:
            self.clock.ms = target
            await asyncio.sleep(0)
            return
        end = time.monotonic() + 10
        while (remaining := target - await self.store.now()) > 0:
            assert time.monotonic() < end
            await asyncio.sleep(min(remaining / 1000, 0.04))

    async def enqueue(self, job_type: str = "fetch", **kwargs) -> Job:
        result = await self.store.enqueue(EnqueueRequest(job_type, **kwargs))
        assert not result.deduplicated
        return result.job

    async def claim(
        self, worker: str = "a", limit: int = 1, lease_ms: int = 1000
    ) -> list[ClaimedJob]:
        backend = self.peer if worker == "b" else self.store
        return await backend.claim(worker, limit=limit, lease_ms=lease_ms)

    async def members(self, run_id: str) -> dict[str, Job]:
        return {row.item_key: row for row in await self.store.list_jobs(run_id=run_id)}

    async def statuses(self, job_id: str) -> list[str]:
        rows = await self.store.list_attempts(job_id)
        return [r.status for r in sorted(rows, key=lambda v: v.attempt_no)]

    async def dlq(self) -> set[str]:
        return {r.id for r in await self.store.list_jobs(status="dead")}

    async def batch(self, items: list[dict], **kwargs):
        return await JobLoom(self.store).submit_run("fetch", items, **kwargs)

    async def pair(self):
        return await self.batch([{"item_key": "x", "priority": 10}, {"item_key": "y"}])


def error(exc: BaseException, code: str) -> bool:
    return isinstance(exc, JobLoomError) and exc.code == code


async def http(
    handler,
    path: str,
    *,
    method: str = "GET",
    body: bytes = b"",
    token: str | None = None,
    root: str = "",
    raw: bool = True,
    headers: list[tuple[bytes, bytes]] | None = None,
    chunk: int = 0,
) -> tuple[int, dict[str, Any], dict[bytes, bytes]]:
    route, _, query = path.partition("?")
    request_headers = list(headers or [])
    if token is not None:
        request_headers.append((b"authorization", b"Bearer " + token.encode()))
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "method": method,
        "root_path": root,
        "path": unquote(route),
        "query_string": query.encode(),
        "headers": request_headers,
    }
    if raw:
        scope["raw_path"] = route.encode()
    sent = []
    parts = [body[:chunk], body[chunk:]] if chunk else [body]

    async def receive():
        if not parts:
            await asyncio.Future()  # connected client, no more request chunks
        return {"type": "http.request", "body": parts.pop(0), "more_body": bool(parts)}

    async def send(message):
        sent.append(message)

    await handler(scope, receive, send)
    start, end = sent
    assert (
        start["type"] == "http.response.start" and end["type"] == "http.response.body"
    )
    response_headers = dict(start["headers"])
    assert response_headers[b"content-type"].startswith(b"application/json")
    assert response_headers[b"cache-control"] == b"no-store"
    return start["status"], json.loads(end["body"]), response_headers


async def seed_token(case: Case, key: str, token: int):
    """The harness alone can seed an untouched pending fixture's token."""
    from .redis_support import RedisDatabase

    row = await case.store.get_job(key)
    assert row.status == "pending" and row.fencing_token == row.attempts == 0
    db = case.database
    if db is None:
        case.store._jobs[key].fencing_token = token
    elif isinstance(db, RedisDatabase):
        async with db.native() as client:
            name = db.prefix + ":v1/jobs"
            item = json.loads(await client.hget(name, key))
            item["fencing_token"] = str(token)
            assert await client.hset(name, key, json.dumps(item)) == 0
    else:
        sql = f"UPDATE {db.table('jobs')} SET fencing_token=? WHERE id=? AND fencing_token=0"
        async with db.native() as connection:
            cur = await connection.execute(
                sql.replace("?", "%s") if db.pg else sql, (token, key)
            )
            assert cur.rowcount == 1
