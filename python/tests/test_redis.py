"""Redis-specific storage, safety boundaries and script round trips."""

import asyncio
import errno
import json
import secrets
import ssl
from urllib.parse import urlsplit

import pytest

from jobloom import (
    EnqueueRequest,
    FallbackPolicy,
    JobLoom,
    JobLoomError,
    ScheduleDef,
)
from jobloom._redis.transport import _offline
from jobloom.calendar import MAX_MS
from jobloom.redis import RedisBackend

from .redis_proxy import Proxy
from .redis_support import RedisDatabase
from .support import Case, http

pytestmark = pytest.mark.asyncio


async def test_C56_governance_redis_upgrade(redis_db: RedisDatabase):
    """Build the 0001 hashes and ready entries without a new writer or an implicit migration."""
    prefix = redis_db.prefix + ":v1/"
    queue = prefix + "q:7:default:"
    job = {
        "id": "j",
        "queue": "default",
        "job_type": "t",
        "status": "pending",
        "payload_json": "{}",
        "priority": 0,
        "attempts": 0,
        "max_attempts": 3,
        "fencing_token": "9007199254740993",
        "run_at": 1,
        "created_at": 1,
        "updated_at": 1,
        "submission_id": "kept",
    }
    entry = f"{1:014}j"
    async with redis_db.native() as client:
        await client.set(prefix + "version", "0001")
        await client.hset(prefix + "jobs", "j", json.dumps(job))
        await client.hset(queue + "receipts", "kept", "j")
        await client.hset(queue + "counts", "pending", "1")
        await client.zadd(prefix + "queues", {"default": 0})
        for kind in ("-", "1:t"):
            await client.zadd(queue + "ready:" + kind, {entry: 0})
            for scope in ("-", "7:default"):
                for status in ("-", "7:pending"):
                    await client.zadd(
                        prefix + "list:" + scope + kind + status, {entry: 0}
                    )
        with pytest.raises(JobLoomError, match="invalid_state_transition"):
            await redis_db.open(read_only=True)
        assert await client.get(prefix + "version") == b"0001"
        for version in (b"0001", b"0001", b"0002", b"0003", b"0004"):
            final = version == b"0004"
            assert (
                await RedisBackend.upgrade_storage(
                    redis_db.url, key_prefix=redis_db.prefix, limit=1
                )
                is final
            )
            if not final:
                assert await client.get(prefix + "version") == version
                with pytest.raises(JobLoomError, match="invalid_state_transition"):
                    await redis_db.open()
        assert await client.get(prefix + "version") == b"0004"
        assert not await client.exists(prefix + "upgrade")
    async with await redis_db.open() as store:
        await store.pause_queue("default")
        assert not await store.claim("w")
        await store.resume_queue("default")
        receipt = await store.enqueue(EnqueueRequest("t", submission_id="kept"))
        assert receipt.deduplicated and receipt.job.id == "j"
        (claim,) = await store.claim("w")
        assert claim.job.execution_timeout_ms is claim.job.expires_at is None
        assert claim.job.fencing_token == 9007199254740994 and claim.job.attempts == 1


async def test_only_confirmed_link_loss_is_fallback_eligible():
    from redis.exceptions import AuthenticationError
    from redis.exceptions import ConnectionError as RedisConnectionError

    for cause, expected in (
        (ConnectionRefusedError(), True),
        (ConnectionResetError(), True),
        (ssl.SSLCertVerificationError(), False),
        (OSError(errno.EMFILE, "limit"), False),
    ):
        wrapped = RedisConnectionError("connection failed")
        wrapped.__cause__ = cause
        assert _offline(wrapped) is expected
    assert not _offline(AuthenticationError())
    assert not _offline(RedisConnectionError("Invalid Database"))


async def test_read_only_uses_eval_ro_and_never_initializes(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url) as proxy,
        await db.open(url=proxy.url, read_only=True) as reader,
    ):
        assert await reader.list_jobs() == []
        assert not reader.schedule_available()
        app = JobLoom(reader)
        for action in (
            reader.enqueue(EnqueueRequest("fetch")),
            reader.claim("a"),
            app.submit_run("fetch", [{}]),
            reader.try_acquire("scheduler", "a", 5000),
            reader.upsert_schedule(ScheduleDef.every("s", 1), None),
            reader.cache_set("v1:key", "value", None),
            reader.rescue_expired_leases(),
            reader.rescue_schedule_leases(),
        ):
            with pytest.raises(JobLoomError, match="forbidden"):
                await action
        async with db.native() as client:
            assert not await client.exists(db.prefix + ":v1/version")

        async with await db.open() as writer:
            req = EnqueueRequest("fetch", {"secret": "SENTINEL"})
            (job,) = await writer.enqueue_batch([req])
            with pytest.raises(JobLoomError, match="forbidden"):
                await reader.cancel_job(job.id)
            assert await reader.get_job(job.id) == job
            status, data, _ = await http(app.asgi(), "/api/v1/jobs")
            assert status == 200 and data["jobs"][0]["id"] == job.id
            assert "SENTINEL" not in str(data)
            await writer.cache_set("v1:key", None, None)
            assert (await reader.cache_get("v1:key")).value_json is None
            assert await reader.cache_get("v1:missing") is None
            await writer.cache_set("v1:key", 1, await writer.now())
            assert await reader.cache_get("v1:key") is None
        assert set(proxy.commands) == {"EVAL_RO"}


async def test_unknown_layout_and_auth_never_enable_fallback(redis_db: RedisDatabase):
    db = redis_db
    fallback = FallbackPolicy.FALLBACK_MEMORY
    endpoint = urlsplit(db.url)
    invalid = endpoint._replace(
        netloc=":" + secrets.token_hex(16) + "@" + endpoint.netloc.rpartition("@")[2]
    ).geturl()
    with pytest.raises(JobLoomError, match="backend_unavailable") as denied:
        await db.open(url=invalid, fallback=fallback)
    assert str(denied.value) == "backend_unavailable: backend unavailable"
    async with db.native() as client:
        assert await client.set(db.prefix + ":v1/version", "future", nx=True, ex=60)
        with pytest.raises(JobLoomError, match="invalid_state_transition"):
            await db.open(fallback=fallback)
        assert not await client.exists(db.prefix + ":v1/jobs")


async def test_housekeeping_only_claim_and_atomic_limits(redis_db: RedisDatabase):
    async with await redis_db.open() as store:
        case = Case(store, store, await store.now())
        due = case.base + 600
        items = [EnqueueRequest("fetch", run_at=due) for _ in range(512)]
        items.append(EnqueueRequest("fetch", run_at=due + 1, priority=2**31 - 1))
        rows = await store.enqueue_batch(items)
        assert len(rows) == len(items)
        assert await store.claim("a") == []
        await case.until(due + 1)
        (claim,) = await store.claim("a")
        assert claim.job.id == rows[-1].id
        too_many = [EnqueueRequest("fetch")] * 1025
        for action in (
            store.claim("b", limit=257),
            store.claim("b", accepted_job_types=["fetch"] * 1025),
            store.enqueue_batch(too_many),
            JobLoom(store).submit_run("fetch", [{}] * 1025),
            store.enqueue(EnqueueRequest("fetch", "x" * (8 << 20))),
            store.enqueue(EnqueueRequest("fetch", run_at=MAX_MS + 1)),
        ):
            with pytest.raises(JobLoomError, match="invalid_argument"):
                await action
        (stats,) = await store.queue_stats()
        assert (stats.pending, stats.running) == (512, 1)


async def test_exact_nested_json_and_live_schedule_retention(redis_db: RedisDatabase):
    async with await redis_db.open(history_limit=1) as store:
        value = {
            "created_at": "音楽",
            "number": 2**63 + 17,
            "empty": [],
            "result_json": None,
        }
        run = await JobLoom(store).submit_run(
            "fetch", [{"payload_json": value}], metadata_json=value
        )
        assert run.metadata_json == value
        (claimed,) = await store.claim("a")
        assert claimed.job.payload_json == value
        await store.complete(*claimed.owner, value)
        (attempt,) = await store.list_attempts(claimed.job.id)
        assert attempt.result_json == value
        await store.cache_set("v1:key", value, None)
        assert (await store.cache_get("v1:key")).value_json == value

        await store.upsert_schedule(
            ScheduleDef.every("s", 1, allow_concurrent=True), None
        )
        live = await store.claim_schedule_run(
            "s", instance_id="a", trigger_source="manual"
        )
        for _ in range(3):
            run = await store.claim_schedule_run(
                "s", instance_id="a", trigger_source="event"
            )
            await store.finish_schedule_run(run.owner, "completed")
        rows = await store.list_schedule_runs("s")
        assert len(rows) == 2 and live in rows
        await store.heartbeat_schedule_run(live.owner)
        await store.finish_schedule_run(live.owner, "skipped")
        assert len(await store.list_schedule_runs("s")) == 1


async def test_pool_pressure_and_close_do_not_enable_fallback(redis_db: RedisDatabase):
    store = await redis_db.open(pool_size=1, fallback=FallbackPolicy.FALLBACK_MEMORY)
    try:
        guard = await store.try_acquire("scheduler", "a", 10000)
        assert guard is not None
        jobs = await asyncio.gather(
            *(
                store.enqueue(EnqueueRequest("fetch", disposable=True))
                for _ in range(25)
            )
        )
        assert len({item.job.id for item in jobs}) == 25 and not store.degraded
        await asyncio.gather(store.close(), store.close())
        assert guard.lost.is_set()
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await store.enqueue(EnqueueRequest("fetch", disposable=True))
        assert not store.local_backlog
    finally:
        await store.close()


async def test_read_only_reconnect_uses_no_background_monitor(redis_db: RedisDatabase):
    async with (
        Proxy(redis_db.url) as proxy,
        await redis_db.open(url=proxy.url, read_only=True) as viewer,
    ):
        proxy.disconnect()
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await viewer.list_jobs()
        assert viewer.degraded
        proxy.online = True
        assert await viewer.list_jobs() == [] and not viewer.degraded
        assert set(proxy.commands) == {"EVAL_RO"}
