"""C87–88. Drop real write replies, then reconcile on independent handles."""

import asyncio
import hashlib
import json
import os
import time
from pathlib import Path

import pytest

from jobloom import (
    EnqueueRequest,
    FallbackPolicy,
    JobLoom,
    JobLoomError,
    JobSteps,
    current_context,
)
from jobloom.contracts import _SQL_REVISIONS
from jobloom.redis import RedisBackend

from .redis_proxy import Proxy
from .redis_support import REDIS_ENABLED, RedisDatabase
from .sql_support import CommitFault, Database, scalar
from .support import Case

pytestmark = pytest.mark.asyncio
INVALID = "invalid_state_transition"
KEY = "read@v1"


async def lost_ack(writer, peer, drop):
    runtime = JobLoom(writer)
    calls = []

    @runtime.task("fetch")
    async def handle(job):
        async def once():
            calls.append(job.id)
            drop()
            return None

        return await current_context().step(KEY, once)

    job = (await peer.enqueue(EnqueueRequest("fetch"))).job
    with pytest.raises(JobLoomError, match="outcome_unknown"):
        await runtime.run_once()
    assert calls == [job.id]
    active = await peer.get_job(job.id)
    assert active.status == "running"
    proof = active.id, active.active_attempt_id, active.fencing_token
    assert await peer.load_step(*proof, KEY) == "null"
    await peer.fail_or_retry(*proof, error_message="restart", retry_at=await peer.now())
    next_worker = JobLoom(peer)
    next_worker.register_job("fetch", handle)
    assert await next_worker.run_once() == 1
    assert (await peer.get_job(job.id)).status == "completed" and calls == [job.id]
    (step,) = (await peer.list_job_steps(job.id)).steps
    assert step.committed_attempt == 1 and step.reused_attempt == 2


async def test_C87_committed_sql_without_ack(database: Database, monkeypatch):
    async with await database.open(auto_migrate=True) as a, await database.open() as b:
        fault = CommitFault(a)
        monkeypatch.setattr(a, "_session", fault.open)
        await lost_ack(a, b, lambda: setattr(fault, "drop", True))
        # Exactly claim + miss + commit. The ambiguous transaction was not replayed.
        assert fault.attempts == fault.committed == 3


async def test_step_deadline_crossed_during_job_lock_wait(database: Database):
    async with (
        await database.open(auto_migrate=True) as store,
        await database.open() as peer,
        database.native() as hold,
    ):
        job = (
            await store.enqueue(EnqueueRequest("fetch", execution_timeout_ms=250))
        ).job
        (active,) = await store.claim("worker")
        await hold.execute("BEGIN" if database.pg else "BEGIN IMMEDIATE")
        if database.pg:
            await hold.execute(
                f"SELECT id FROM {database.table('jobs')} WHERE id=%s FOR UPDATE",
                (job.id,),
            )
        pending = asyncio.create_task(peer.commit_step(*active.owner, KEY, "true"))
        try:
            await asyncio.sleep(0.02)
            assert not pending.done()
            await Case(store, peer, 0).until(active.attempt.execution_deadline)
        finally:
            await hold.execute("ROLLBACK")
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await pending
        assert not (await store.list_job_steps(job.id)).steps


@pytest.mark.parametrize("operation", ["INSERT", "UPDATE"])
async def test_C86_expiry_inside_step_mutation_rolls_back(
    database: Database, operation
):
    async with (
        await database.open(auto_migrate=True) as store,
        await database.open() as peer,
    ):
        reuse = operation == "UPDATE"
        job = (
            await store.enqueue(
                EnqueueRequest("fetch", execution_timeout_ms=None if reuse else 200)
            )
        ).job
        if reuse:
            (old,) = await store.claim("old")
            await store.commit_step(*old.owner, KEY, "1")
            await store.fail_or_retry(
                *old.owner, error_message="retry", retry_at=await store.now()
            )
        before = await peer.list_job_steps(job.id)
        table = database.table("job_steps")
        # Wait *after* the statement's clock predicate has already passed.
        if database.pg:
            delay = f'"{database.naming.schema}".delay_step'
            async with database.native() as db:
                await db.execute(f"""CREATE FUNCTION {delay}() RETURNS trigger LANGUAGE plpgsql AS
                    $$ BEGIN PERFORM pg_sleep(0.35); RETURN NEW; END $$""")
                await db.execute(f"""CREATE TRIGGER delay_step AFTER {operation} ON {table}
                    FOR EACH ROW EXECUTE FUNCTION {delay}()""")
        else:
            await store._db.create_function("delay_step", 0, lambda: time.sleep(0.35))
            await store._db.execute(f"""CREATE TEMP TRIGGER delay_step AFTER {operation} ON {table}
                BEGIN SELECT delay_step(); END""")
        (active,) = await store.claim("worker", lease_ms=200 if reuse else 30000)
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            if reuse:
                await store.load_step(*active.owner, KEY)
            else:
                await store.commit_step(*active.owner, KEY, "2")
        assert await peer.list_job_steps(job.id) == before


async def test_C88_preserve_sql_job_and_reject_previous_client(
    database: Database, monkeypatch
):
    with monkeypatch.context() as old:
        old.delitem(_SQL_REVISIONS, "0006")
        async with await database.open(auto_migrate=True) as previous:
            job = (
                await previous.enqueue(
                    EnqueueRequest("fetch", payload_json={"keep": True})
                )
            ).job
    for read_only in (True, False):
        with pytest.raises(JobLoomError, match=INVALID):
            await database.open(read_only=read_only)
    async with (
        await database.open(auto_migrate=True) as writer,
        database.native() as conn,
    ):
        assert (
            await scalar(
                conn, f"SELECT max(version) FROM {database.table('schema_migrations')}"
            )
            == "0006"
        )
        assert await writer.get_job(job.id) == job
        assert await writer.list_job_steps(job.id) == JobSteps(job.id, True, [])
        assert (
            await scalar(conn, f"SELECT count(*) FROM {database.table('job_steps')}")
            == 0
        )
    with monkeypatch.context() as old:
        old.delitem(_SQL_REVISIONS, "0006")
        for upgrade in (False, True):
            with pytest.raises(JobLoomError, match=INVALID):
                await database.open(auto_migrate=upgrade)


if REDIS_ENABLED:

    async def test_C87_committed_redis_without_ack(redis_db: RedisDatabase):
        async with Proxy(redis_db.url) as proxy, await redis_db.open() as peer:
            async with await redis_db.open(url=proxy.url) as writer:
                await lost_ack(
                    writer, peer, lambda: setattr(proxy, "drop", "commit_step")
                )
            assert proxy.replies["commit_step"] == 1

    async def test_C88_redis_cutover_no_synthetic_steps(redis_db: RedisDatabase):
        from jobloom._redis.transport import _script

        path = os.environ.get("JOBLOOM_TEST_REDIS_0003_SCRIPT")
        if path:
            script = Path(path).read_bytes()
            assert (
                hashlib.sha256(script).hexdigest()
                == "266ccb2996532c2c0577c968a3f387458c9389e92832ef020144e0c29e4ef06b"
            )
        else:
            script = _script()[0]
        db = redis_db
        marker = db.prefix + ":v1/version"
        async with db.native() as client:
            digest = await client.script_load(script)

            async def legacy(op, **args):
                return json.loads(
                    await client.evalsha(digest, 1, db.prefix, op, json.dumps(args))
                )

            assert (await legacy("enqueue", id="old", job_type="fetch"))["data"]["job"][
                "id"
            ] == "old"
            if not path:
                # An installed package has the current script only. The integration
                # gate additionally provides the hashed previous script above.
                await client.set(marker, "0003")
            with pytest.raises(JobLoomError, match=INVALID):
                await db.open(read_only=True)
            assert await client.get(marker) == b"0003"
            for _ in range(2):
                assert await RedisBackend.upgrade_storage(db.url, key_prefix=db.prefix)
                assert await client.get(marker) == b"0004"
            if path:
                assert await legacy("claim", worker_id="stale") == {"error": INVALID}
            async with await db.open(read_only=True) as reader:
                assert (await reader.get_job("old")).status == "pending"
                assert await reader.list_job_steps("old") == JobSteps("old", True, [])
            assert not await client.exists(db.prefix + ":v1/steps:old")

    async def test_fallback_never_executes_private_steps(redis_db: RedisDatabase):
        async with await redis_db.open(
            fallback=FallbackPolicy.FALLBACK_MEMORY
        ) as store:
            app = JobLoom(store)
            calls = []

            @app.task("fetch")
            async def handle(_):
                await current_context().step(KEY, lambda: calls.append(True))

            job = (await app.enqueue("fetch")).job
            with pytest.raises(JobLoomError, match="backend_unavailable"):
                await app.run_once()
            with pytest.raises(JobLoomError, match="backend_unavailable"):
                await app.list_job_steps(job.id)
            assert not calls and not store.local_backlog
