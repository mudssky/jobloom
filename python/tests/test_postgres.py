"""Only collected when both disposable-service variables are explicitly set."""

import asyncio
from dataclasses import replace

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
