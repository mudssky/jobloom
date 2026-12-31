"""One isolated namespace per case, two actors and an optional controllable clock."""

import pytest_asyncio

from jobloom import MemoryBackend

from .redis_support import REDIS_ENABLED, redis_namespace
from .sql_support import PG_ENABLED, SQL_DRIVERS, namespace
from .support import Case, Clock

# A normal local run needs no server and never even opens a test DSN.
collect_ignore = [] if PG_ENABLED else ["test_postgres.py"]
if not REDIS_ENABLED:
    collect_ignore.extend(["test_redis.py", "test_redis_faults.py"])


@pytest_asyncio.fixture(
    params=["memory", *SQL_DRIVERS] + (["redis"] if REDIS_ENABLED else [])
)
async def case(request, tmp_path):
    if request.param == "memory":
        clock = Clock()
        store = MemoryBackend(clock=clock)
        yield Case(store, store, clock.ms, clock)
        return
    if request.param == "redis":
        async with redis_namespace() as db:
            async with await db.open() as store, await db.open() as peer:
                yield Case(store, peer, await store.now(), database=db)
        return
    async with namespace(request.param, tmp_path) as db:
        async with await db.open(auto_migrate=True) as store, await db.open() as peer:
            yield Case(store, peer, await store.now(), database=db)


@pytest_asyncio.fixture(params=SQL_DRIVERS)
async def database(request, tmp_path):
    async with namespace(request.param, tmp_path) as db:
        yield db


@pytest_asyncio.fixture(params=["redis"])
async def redis_db(request):
    async with redis_namespace() as db:
        yield db
