"""One disposable Redis namespace per test. Never mutate server configuration."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from uuid import uuid4

from jobloom.redis import RedisBackend

REDIS_ENABLED = os.environ.get("JOBLOOM_TEST_EPHEMERAL") == "1" and bool(
    os.environ.get("JOBLOOM_TEST_REDIS_URL")
)


@dataclass
class RedisDatabase:
    prefix: str
    url: str = field(repr=False)

    async def open(self, *, url: str | None = None, **options) -> RedisBackend:
        return await RedisBackend.open(
            url or self.url, key_prefix=self.prefix, **options
        )

    @asynccontextmanager
    async def native(self):
        from redis.asyncio import Redis
        from redis.exceptions import RedisError

        try:
            async with Redis.from_url(self.url, protocol=2) as client:
                yield client
        except RedisError:
            raise AssertionError("disposable Redis unavailable") from None


@asynccontextmanager
async def redis_namespace() -> AsyncIterator[RedisDatabase]:
    assert REDIS_ENABLED
    prefix = "jt_" + uuid4().hex
    db = RedisDatabase(prefix, os.environ["JOBLOOM_TEST_REDIS_URL"])
    try:
        yield db
    finally:
        # Only keys belonging to the freshly generated prefix are eligible.
        namespace = (prefix + ":v1/").encode()
        async with db.native() as client:
            keys = [
                key async for key in client.scan_iter(match=namespace + b"*", count=512)
            ]
            if keys:
                assert all(key.startswith(namespace) for key in keys)
                await client.unlink(*keys)
