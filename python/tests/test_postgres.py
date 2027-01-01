"""Only collected when both disposable-service variables are explicitly set."""

import asyncio
import os
from dataclasses import replace
from uuid import uuid4

import pytest

from jobloom import (
    CleanupResult,
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    RetentionPolicy,
    ScheduleDef,
)

from .sql_support import namespace
from .support import Case

pytestmark = pytest.mark.asyncio


async def test_checkpoint_sees_commit_after_wait_despite_session_default(tmp_path):
    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True, pool_size=1) as worker,
        db.native() as holder,
    ):
        await worker.enqueue(EnqueueRequest("t"))
        (claim,) = await worker.claim("a")
        async with worker._session() as session:
            await session.execute("SET default_transaction_isolation='repeatable read'")
        async with holder.transaction():
            await holder.execute(f"SELECT id FROM {db.table('jobs')} FOR UPDATE")
            pending = asyncio.create_task(
                worker.commit_step(*claim.owner, "second@v1", "1")
            )
            await asyncio.sleep(0.05)
            assert not pending.done()
            await holder.execute(
                f"""INSERT INTO {db.table("job_steps")}
                    (job_id,step_key,ordinal,result_json,size_bytes,committed_attempt,committed_at)
                    VALUES (%s,'first@v1',1,'1',1,1,clock_timestamp())""",
                (claim.job.id,),
            )
        await asyncio.wait_for(pending, 5)
        assert [
            s.ordinal for s in (await worker.list_job_steps(claim.job.id)).steps
        ] == [1, 2]


async def test_release_during_alternate_reservation_yields_to_head(
    tmp_path, monkeypatch
):
    from jobloom._sql.session import Session

    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as left,
        await db.open() as right,
    ):
        await left.set_resource_limit("A", max_concurrency=1)
        await left.enqueue(EnqueueRequest("t", queue="hold", concurrency_key="A"))
        (owner,) = await right.claim("holder", queue="hold")
        rows = await left.enqueue_batch(
            [
                *[
                    EnqueueRequest("t", priority=1, concurrency_key="A")
                    for _ in range(128)
                ],
                EnqueueRequest("t"),
            ]
        )
        alternate = rows[-1].id
        update = Session.update
        released = False

        async def release_before_claim(q, record, *args, **kwargs):
            nonlocal released
            if record.id == alternate and not released:
                released = True
                await asyncio.wait_for(right.complete(*owner.owner), 3)
            return await update(q, record, *args, **kwargs)

        monkeypatch.setattr(Session, "update", release_before_claim)
        assert await left.claim("worker") == []
        assert released and not await right.list_attempts(alternate)
        (first,) = await left.claim("worker")
        assert first.job.concurrency_key == "A"


@pytest.mark.parametrize("driver", ["postgres"])
async def test_C53_reverse_key_order(driver, tmp_path, monkeypatch):
    from jobloom._sql import jobs

    async with (
        namespace(driver, tmp_path) as db,
        await db.open(auto_migrate=True) as left,
        await db.open() as right,
    ):
        for key in ("A", "B"):
            await left.set_resource_limit(key, max_concurrency=1)
        await left.enqueue_batch(
            [
                EnqueueRequest("t", queue=queue, concurrency_key=key, priority=priority)
                for queue, keys in [("left", "AB"), ("right", "BA")]
                for priority, key in zip([10, 0], keys, strict=True)
            ]
        )
        participants = {}
        both = asyncio.Event()
        lock = jobs._lock_limits

        async def synchronized(q, rows):
            participants[q.connection.info.backend_pid] = "".join(
                row[2] for row in rows
            )
            if len(participants) == 2:
                both.set()
            await both.wait()
            return await lock(q, rows)

        with monkeypatch.context() as m:
            m.setattr(jobs, "_lock_limits", synchronized)
            batches = await asyncio.wait_for(
                asyncio.gather(
                    left.claim("a", queue="left", limit=2),
                    right.claim("b", queue="right", limit=2),
                ),
                5,
            )
        assert sorted(participants.values()) == ["AB", "BA"]
        assert sorted(c.job.concurrency_key for batch in batches for c in batch) == [
            "A",
            "B",
        ]
        assert not await left.claim("a", queue="left", limit=2)
        assert not await right.claim("b", queue="right", limit=2)
        assert sum(j.attempts for j in await left.list_jobs()) == 2


@pytest.mark.parametrize("driver", ["postgres"])
async def test_C54_listener_reuse_and_recovery(driver, tmp_path):
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    from jobloom.postgres import PostgresBackend

    async with (
        namespace(driver, tmp_path) as db,
        db.native() as control,
        await db.open(auto_migrate=True, enable_listen_notify=False) as writer,
        await db.open() as a,
        await db.open() as b,
    ):
        assert writer._listener is None
        listener = a._listener
        assert listener is b._listener and len(listener._events) == 2
        original = listener.connection
        pid = original.info.backend_pid
        assert original is not None and a.wakeup_event is not b.wakeup_event
        # Exercise a different effective principal on this disposable database.
        role = "reader_" + uuid4().hex
        principal, schema = sql.Identifier(role), sql.Identifier(db.naming.schema)
        await control.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(principal))
        try:
            await control.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema, principal)
            )
            await control.execute(
                sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
                    schema, principal
                )
            )
            as_role = make_conninfo(
                os.environ["JOBLOOM_TEST_PG_DSN"], options="-c role=" + role
            )
            async with (
                await PostgresBackend.open(as_role, naming=db.naming) as other_role,
                namespace(driver, tmp_path) as ns,
                await ns.open(auto_migrate=True) as other_ns,
            ):
                assert (
                    len(
                        {
                            handle._listener.connection.info.backend_pid
                            for handle in (a, b, other_role, other_ns)
                        }
                    )
                    == 3
                )
        finally:
            await control.execute(sql.SQL("DROP OWNED BY {}").format(principal))
            await control.execute(sql.SQL("DROP ROLE {}").format(principal))
        await control.execute("BEGIN")
        await writer.enqueue_in_tx(control, EnqueueRequest("rollback"))
        await control.rollback()
        await asyncio.sleep(0.05)
        assert not a.wakeup_event.is_set() and not b.wakeup_event.is_set()
        assert not await writer.list_jobs()
        assert pid != control.info.backend_pid
        await control.execute("SELECT pg_terminate_backend(%s)", (pid,))
        job = await writer.enqueue(EnqueueRequest("poll"))
        await writer.upsert_config("global", "default", {"local_limit": 2})
        assert (await b.get_job(job.job.id)).status == "pending"
        assert (await b.get_config("global", "default")).config_json == {
            "local_limit": 2
        }

        async def reconnected():
            while listener.connection is None or listener.connection is original:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(reconnected(), 5)
        assert listener.connection.info.backend_pid != pid
        for store in (a, b):
            store.wakeup_event.clear()
        await writer.cancel_job(job.job.id)
        await asyncio.wait_for(
            asyncio.gather(a.wakeup_event.wait(), b.wakeup_event.wait()), 2
        )
        assert (await a.get_job(job.job.id)).status == "cancelled"
        await a.close()
        assert len(listener._events) == 1 and not listener.connection.closed
        await b.close()
        assert (
            listener.connection is None
            and listener._task.done()
            and not listener._events
        )


@pytest.mark.parametrize("driver", ["postgres"])
async def test_C24_stale_leader_after_disconnect(driver, tmp_path):
    async with (
        namespace(driver, tmp_path) as db,
        await db.open(auto_migrate=True, pool_size=1) as first,
        await db.open() as peer,
    ):
        case = Case(first, peer, await first.now())
        due = case.base + 2000
        state = await first.upsert_schedule(
            ScheduleDef.every("guarded", 10, mode="leader"), due
        )
        old = await first.try_acquire("scheduler", "a", 1000)
        assert old is not None
        await case.at(1)
        # Target only the dedicated session created for this exact acquisition.
        witness = first._terms[old.lock_name, old.generation].session.connection
        pid = witness.info.backend_pid
        async with db.native() as control:
            assert pid != control.info.backend_pid
            cursor = await control.execute("SELECT pg_terminate_backend(%s)", (pid,))
            assert (await cursor.fetchone())[0]
        await asyncio.wait_for(old.lost.wait(), 1)
        await case.until(old.expires_at + 100)
        current = await peer.try_acquire("scheduler", "b", 5000)
        assert current is not None and current.generation > old.generation
        await case.at(1200)
        assert await first.now() >= case.base + 1200
        assert await first.renew(old, 1000) is None
        assert await first.release(old) is False
        await case.until(due)
        inputs = {
            "trigger_source": "schedule",
            "expected_revision": state.revision,
            "scheduled_for": due,
            "next_run_at": due + 10000,
        }
        for proof in (old, replace(old, lost=asyncio.Event())):
            with pytest.raises(JobLoomError, match="fencing_mismatch"):
                await first.claim_schedule_run(
                    "guarded", instance_id="a", leader=proof, **inputs
                )
        live = await peer.claim_schedule_run(
            "guarded", instance_id="b", leader=current, **inputs
        )
        assert live.instance_id == "b" and live.scheduled_for == due
        assert await first.list_schedule_runs("guarded") == [live]
        assert not current.lost.is_set() and await peer.release(current)


async def test_locked_alternate_head_cannot_hide_higher_priority_sibling(tmp_path):
    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as store,
        db.native() as lock,
    ):
        await store.set_resource_limit("A", max_concurrency=1)
        await store.cooldown_resource("A", 60000)
        await store.enqueue_batch(
            [EnqueueRequest("t", concurrency_key="A", priority=100) for _ in range(260)]
        )
        head, sibling, lower = await store.enqueue_batch(
            [
                EnqueueRequest("t", concurrency_key=key, priority=rank)
                for key, rank in (("B", 30), ("B", 20), ("C", 10))
            ]
        )
        await lock.execute("BEGIN")
        await lock.execute(
            f"SELECT id FROM {db.table('jobs')} WHERE id=%s FOR UPDATE", (head.id,)
        )
        claims = await asyncio.wait_for(store.claim("w"), 2)
        assert not claims or claims[0].job.id == sibling.id
        assert (await store.get_job(lower.id)).attempts == 0
        await lock.rollback()
        assert (await store.claim("w"))[0].job.id == head.id


async def test_skip_locked_priority_window_and_run_head(tmp_path):
    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as store,
        db.native() as lock,
    ):
        jobs = db.table("jobs")
        runs = db.table("runs")
        await store.enqueue_batch(
            [EnqueueRequest("fetch", priority=100) for _ in range(65)]
        )
        batch = await JobLoom(store).submit_run("fetch", [{"priority": 50}])
        follower = (await store.enqueue(EnqueueRequest("fetch"))).job
        await lock.execute("BEGIN")
        await lock.execute(f"SELECT id FROM {runs} WHERE id=%s FOR UPDATE", (batch.id,))
        cur = await lock.execute(f"SELECT id FROM {jobs} WHERE priority>90 FOR UPDATE")
        assert cur.rowcount == 65
        (claim,) = await asyncio.wait_for(store.claim("free"), 2)
        assert claim.job.id == follower.id
        await lock.rollback()
        assert (await store.claim("free"))[0].job.priority == 100


async def test_cleanup_skips_locked_parent_and_incomplete_member_set(tmp_path):
    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as store,
        db.native() as lock,
    ):
        app = JobLoom(store)
        groups = [await app.submit_run("fetch", [{}, {}]) for _ in range(3)]
        for group in groups:
            await store.cancel_run(group.id)
        standalone = (await app.enqueue("fetch")).job
        await store.cancel_job(standalone.id)
        await asyncio.sleep(0.005)
        await lock.execute("BEGIN")
        await lock.execute(
            f"SELECT id FROM {db.table('runs')} WHERE id=%s FOR UPDATE", (groups[0].id,)
        )
        await lock.execute(
            f"SELECT id FROM {db.table('jobs')} WHERE run_id=%s LIMIT 1 FOR UPDATE",
            (groups[1].id,),
        )
        await lock.execute(
            f"SELECT id FROM {db.table('jobs')} WHERE id=%s FOR UPDATE",
            (standalone.id,),
        )
        policy = RetentionPolicy(jobs_ms=1)
        assert await asyncio.wait_for(store.cleanup(policy), 1) == CleanupResult(2, 1)
        for group in groups[:2]:
            assert len(await store.list_jobs(run_id=group.id)) == 2
        await lock.rollback()
        assert await store.cleanup(policy) == CleanupResult(5, 2)
        assert await store.queue_stats() == []

        # A corrupt count plus one locked member must not accidentally
        # appear to be a complete one-item group.
        broken = await app.submit_run("fetch", [{}, {}])
        await store.cancel_run(broken.id)
        await lock.execute(
            f"UPDATE {db.table('runs')} SET total_items=1,cancelled_items=1 WHERE id=%s",
            (broken.id,),
        )
        await asyncio.sleep(0.005)
        await lock.execute("BEGIN")
        await lock.execute(
            f"SELECT id FROM {db.table('jobs')} WHERE run_id=%s LIMIT 1 FOR UPDATE",
            (broken.id,),
        )
        assert await asyncio.wait_for(store.cleanup(policy), 1) == CleanupResult()
        await lock.rollback()
        assert len(await store.list_jobs(run_id=broken.id)) == 2


async def test_expiry_is_rechecked_after_a_real_lock_wait(tmp_path):
    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as store,
        db.native() as other,
    ):
        j = (await store.enqueue(EnqueueRequest("fetch"))).job
        (claim,) = await store.claim("before", lease_ms=300)
        await other.execute("BEGIN")
        await other.execute(
            f"SELECT id FROM {db.table('jobs')} WHERE id=%s FOR UPDATE", (j.id,)
        )
        delayed = asyncio.create_task(store.complete(*claim.owner, {"late": True}))
        await asyncio.sleep(0.07)
        assert not delayed.done()
        await asyncio.sleep(0.28)
        await other.rollback()
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await delayed
        assert (await store.get_job(j.id)).status == "running"
        assert await store.rescue_expired_leases() == [j.id]


async def test_new_leader_generation_survives_same_holder_reacquisition(tmp_path):
    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as store,
        await db.open() as peer,
    ):
        old = await store.try_acquire("scheduler", "same", 3000)
        assert (
            old is not None
            and await peer.try_acquire("scheduler", "same", 3000) is None
        )
        extended = await store.renew(old, 5000)
        assert (
            extended.generation == old.generation
            and extended.expires_at > old.expires_at
        )
        assert await store.release(extended) and old.lost.is_set()
        current = await peer.try_acquire("scheduler", "same", 3000)
        assert current.generation > old.generation
        assert not await store.release(old) and await store.renew(old, 5000) is None
        assert await peer.release(current)


async def test_config_cap_serializes_equivalent_pg_schema_names(tmp_path):
    """Explicit schema and search_path can address the same physical rows."""
    import os

    from psycopg.conninfo import make_conninfo

    from jobloom import DatabaseNamingConfig
    from jobloom.postgres import PostgresBackend

    async with (
        namespace("postgres", tmp_path) as db,
        await db.open(auto_migrate=True) as first,
    ):
        dsn = make_conninfo(
            os.environ["JOBLOOM_TEST_PG_DSN"],
            options=f"-csearch_path={db.naming.schema}",
        )
        naming = DatabaseNamingConfig(table_prefix=db.naming.table_prefix)
        async with await PostgresBackend.open(dsn, naming=naming) as peer:
            for scope in ("queue", "global"):
                await JobLoom(first).upsert_config(
                    scope, "default", {"global_limit": 1}
                )
                for _ in range(4):
                    # Disjoint job types rule out incidental serialization on a job lock.
                    await first.enqueue_batch(
                        [EnqueueRequest("a"), EnqueueRequest("b")]
                    )
                    a, b = await asyncio.gather(
                        first.claim("a", accepted_job_types=["a"]),
                        peer.claim("b", accepted_job_types=["b"]),
                    )
                    assert len(a) + len(b) == 1
                    await first.complete(*(a or b)[0].owner)
                    (other,) = await peer.claim("c")
                    await peer.complete(*other.owner)
                assert await JobLoom(first).delete_config(scope, "default")


async def test_dispatch_targets_must_fit_eventual_jsonb_before_admission(tmp_path):
    from .dispatch_support import FINISH, TARGET, dispatcher

    async with (
        namespace("postgres", tmp_path) as database,
        await database.open(auto_migrate=True) as db,
    ):
        app = dispatcher(db)
        definition = ScheduleDef.every("safe", 10)
        await app.declare_schedule(definition, TARGET, expected_revision=0)
        poisoned = {"nested": ["\x00"]}
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.declare_schedule(
                definition, replace(TARGET, payload_json=poisoned), expected_revision=1
            )
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.submit_run(
                "fetch", [{}], on_finish=replace(FINISH, payload_json=poisoned)
            )
        assert (await db.get_schedule("safe")).revision == 1
        assert await db.list_runs() == await db.list_jobs() == []
