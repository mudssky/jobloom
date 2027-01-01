"""Shared integration checks on the two physical SQL adapters."""

import asyncio
import hashlib
from dataclasses import replace
from importlib.resources import files

import pytest

from jobloom import (
    DatabaseNamingConfig,
    EnqueueRequest,
    JobLoomError,
    ScheduleDef,
)
from jobloom.postgres import PostgresBackend
from jobloom.sqlite import SQLiteBackend

from .sql_support import Database, scalar

pytestmark = pytest.mark.asyncio


async def test_bootstrap_checksum_namespace_and_read_only(database: Database):
    driver = PostgresBackend if database.pg else SQLiteBackend
    dialect = "postgres" if database.pg else "sqlite"
    ddl = driver.upgrade_sql(naming=database.naming)
    raw = files("jobloom").joinpath("assets").joinpath(dialect + ".sql").read_bytes()
    assert hashlib.sha256(raw).hexdigest() in ddl
    assert database.table("jobs") in ddl and database.table("runs") in ddl
    async with database.native() as connection:
        if database.pg:
            await connection.execute(ddl)
        else:
            await connection.executescript(ddl)
    async with await database.open(auto_migrate=True) as store:
        row = await store.enqueue(EnqueueRequest("fetch", {"x": 2**53 + 1}))
        async with await database.open(read_only=True) as reader:
            assert await reader.get_job(row.job.id) == row.job
            with pytest.raises(JobLoomError, match="forbidden"):
                await reader.enqueue(EnqueueRequest("no"))
            with pytest.raises(JobLoomError, match="forbidden"):
                await reader.try_acquire("scheduler", "reader", 1000)
            async with database.native() as host:
                await host.execute("BEGIN")
                with pytest.raises(JobLoomError, match="forbidden"):
                    await reader.enqueue_in_tx(host, EnqueueRequest("no"))
                await host.rollback()
            async with reader._session() as q:
                with pytest.raises(JobLoomError, match="forbidden"):
                    await q.execute(f"DELETE FROM {q.jobs} WHERE false")
        other = replace(database.naming, table_prefix="q2_")
        async with await database.open(naming=other, auto_migrate=True) as peer:
            assert await peer.list_jobs() == []
            one, two = await asyncio.gather(
                store.try_acquire("scheduler", "a", 2000),
                peer.try_acquire("scheduler", "a", 2000),
            )
            assert one is not None and two is not None
            assert await store.release(one) and await peer.release(two)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await database.open(read_only=True, auto_migrate=True)


@pytest.mark.parametrize(
    "case_id", ["unversioned", "unknown", "checksum", "partial", "ahead", "empty"]
)
async def test_reject_incompatible_namespaces(database: Database, case_id):
    if case_id != "unversioned":
        async with await database.open(auto_migrate=True):
            pass
    revisions = database.table("schema_migrations")
    jobs = database.table("jobs")
    cache = database.table("cache")
    statement = {
        "unversioned": f"CREATE TABLE {jobs} (id TEXT)",
        "unknown": f"UPDATE {revisions} SET version='9999' WHERE version='0002'",
        "checksum": f"UPDATE {revisions} SET checksum='corrupt' WHERE version='0001'",
        "partial": f"DROP TABLE {cache}",
        "ahead": f"DELETE FROM {revisions} WHERE version='0003'",
        "empty": f"DELETE FROM {revisions}",
    }[case_id]
    async with database.native() as conn:
        await conn.execute(statement)
    for migrate in (False, True):
        with pytest.raises(JobLoomError, match="invalid_state_transition"):
            await database.open(auto_migrate=migrate)


async def test_distinct_resource_page_has_constant_query_count(
    database: Database, monkeypatch
):
    from jobloom._sql.session import Session

    queries = 0
    original = Session._query

    async def counted(self, *args, **kwargs):
        nonlocal queries
        queries += 1
        return await original(self, *args, **kwargs)

    async with await database.open(auto_migrate=True) as store:
        await store.enqueue_batch(
            [
                EnqueueRequest("t", priority=200 - i, concurrency_key=f"key{i}")
                for i in range(170)
            ]
        )
        # Include both existing and absent rows. A per-key query or advisory
        # lock would require at least 128 round trips to reserve a single Job.
        for i in range(0, 128, 4):
            await store.set_resource_limit(f"key{i}", max_concurrency=1)
        monkeypatch.setattr(Session, "_query", counted)
        (first,) = await store.claim("w", limit=1)
        assert first.job.priority == 200
        assert queries <= 24


async def test_host_transaction_rolls_back_receipt_and_business_update(
    database: Database,
):
    receipt = EnqueueRequest("fetch", {"input": "一"}, submission_id="change")
    async with (
        await database.open(auto_migrate=True) as store,
        database.native() as conn,
    ):
        revisions = database.table("schema_migrations")
        marker = await scalar(conn, f"SELECT checksum FROM {revisions}")
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await store.enqueue_in_tx(conn, receipt)
        await conn.execute("BEGIN")
        # A host table scoped to this physical session, not the public schema.
        await conn.execute("CREATE TEMP TABLE host_changes (id TEXT PRIMARY KEY)")
        await conn.execute("INSERT INTO host_changes VALUES ('abc')")
        first = await store.enqueue_in_tx(conn, receipt)
        again = await store.enqueue_in_tx(conn, receipt)
        assert again.deduplicated and first.job == again.job
        assert await scalar(conn, "SELECT count(*) FROM host_changes") == 1
        assert await store.list_jobs() == []
        await conn.rollback()
        assert await store.list_jobs() == []
        await conn.execute("BEGIN")
        await conn.execute("CREATE TEMP TABLE host_changes (id TEXT PRIMARY KEY)")
        await conn.execute("INSERT INTO host_changes VALUES ('abc')")
        second = await store.enqueue_in_tx(conn, receipt)
        assert not second.deduplicated and second.job.id != first.job.id
        assert await store.list_jobs() == []
        await conn.commit()
        assert await scalar(conn, "SELECT count(*) FROM host_changes") == 1
        assert await store.list_jobs() == [second.job]
        assert await scalar(conn, f"SELECT checksum FROM {revisions}") == marker


async def test_concurrent_migration_and_disjoint_claims(database: Database):
    async with await database.open(auto_migrate=True) as first:
        async with await database.open() as second:
            # An independent actor verifies the same migration while admissions
            # continue. No operation ever promotes its own unversioned tables.
            async def reopen():
                async with await database.open(auto_migrate=True) as third:
                    return await third.now()

            await asyncio.gather(reopen(), reopen())
            inputs = [
                EnqueueRequest("fetch", {"i": i}, item_key=f"input-{i}")
                for i in range(90)
            ]
            submitted = await first.enqueue_batch(inputs)
            assert [r.payload_json["i"] for r in submitted] == list(range(90))
            attempts = await asyncio.gather(
                *(
                    store.claim(str(i), limit=12, lease_ms=10000)
                    for i, store in enumerate((first, second) * 4)
                )
            )
            claims = [row for group in attempts for row in group]
            if len(claims) < 90:
                claims.extend(await first.claim("drain", limit=90, lease_ms=10000))
            assert len(claims) == len({c.job.id for c in claims}) == 90
            assert {c.job.id for c in claims} == {j.id for j in submitted}
            assert {c.job.attempts for c in claims} == {1}
            assert (await second.queue_stats())[0].running == 90
            # A conflict in the final statement rolls back the preceding pages.
            conflict = EnqueueRequest("fetch", submission_id="taken")
            await first.enqueue(conflict)
            with pytest.raises(JobLoomError, match="already_exists"):
                await second.enqueue_batch([*inputs, conflict])
            assert len(await first.list_jobs(limit=200)) == 91


async def test_pagination_ordinal_wire_and_cache_expiry(database: Database):
    async with await database.open(auto_migrate=True) as store:
        jobs = await store.enqueue_batch(
            [
                EnqueueRequest("fetch" if k % 2 else "other", priority=k)
                for k in range(12)
            ]
        )
        wanted = sorted((j.id for j in jobs if j.job_type == "fetch"), reverse=True)
        rows = await store.list_jobs(job_type="fetch", limit=4)
        more = await store.list_jobs(
            job_type="fetch", limit=4, before=(rows[-1].created_at, rows[-1].id)
        )
        assert [r.id for r in rows + more] == wanted and len(more) == 2
        await store.cache_set("v1:before", None, await store.now() + 150)
        assert (await store.cache_get("v1:before")).value_json is None
        await asyncio.sleep(0.16)
        assert await store.cache_get("v1:before") is None
        await store.cache_set("v1:after", {"x": [True, 2**53 + 1]}, None)
        assert (await store.cache_get("v1:after")).value_json == {
            "x": [True, 2**53 + 1]
        }
        await store.cache_set("v1:after", 0, await store.now())
        assert await store.cache_get("v1:after") is None
        await store.upsert_schedule(ScheduleDef.cron("cron", "0 1 * * 1"), None)
        assert (await store.get_schedule("cron")).next_run_at is None


async def test_reject_untrusted_names_before_sql_generation():
    for driver in (SQLiteBackend, PostgresBackend):
        for prefix in ("x.y", "bad name", "bad;", "bad--", "a" * 41, "Upper"):
            with pytest.raises(JobLoomError, match="invalid_argument"):
                driver.upgrade_sql(naming=DatabaseNamingConfig(table_prefix=prefix))
    with pytest.raises(JobLoomError, match="invalid_argument"):
        PostgresBackend.upgrade_sql(naming=DatabaseNamingConfig(schema='other"."table'))
    assert "other" not in SQLiteBackend.upgrade_sql(
        naming=DatabaseNamingConfig(schema="other")
    )


async def test_C56_governance_sql_upgrade(database: Database):
    from jobloom._sql.layout import SQLITE_CLOCK, Layout
    from jobloom._sql.session import Session

    legacy = Layout(database.pg, database.naming)
    legacy.revisions = legacy.revisions[:3]
    clock = "clock_timestamp()" if database.pg else SQLITE_CLOCK
    async with database.native() as conn:
        await conn.execute("BEGIN")
        await legacy.prepare(Session(conn, legacy), True)
        await conn.execute(f"""INSERT INTO {database.table("jobs")}
            (id,job_type,submission_id,fencing_token,run_at,created_at,updated_at)
            VALUES ('j','t','kept',9007199254740993,{clock},{clock},{clock})""")
        await conn.commit()
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await database.open(read_only=True)
    async with (
        await database.open(auto_migrate=True) as store,
        database.native() as conn,
    ):
        await store.pause_queue("default")
        with pytest.raises(JobLoomError, match="invalid_state_transition"):
            await legacy.prepare(Session(conn, legacy), False)
        assert not await store.claim("worker")
        await store.resume_queue("default")
        result = await store.enqueue(EnqueueRequest("t", submission_id="kept"))
        assert result.deduplicated and result.job.id == "j"
        (claim,) = await store.claim("worker")
        assert claim.job.execution_timeout_ms is claim.job.expires_at is None
        assert (claim.job.attempts, claim.job.fencing_token) == (1, 9007199254740994)


async def test_simultaneous_first_startup(database: Database):
    from jobloom.contracts import _SQL_REVISIONS

    async def start():
        async with await database.open(auto_migrate=True) as store:
            return await store.list_jobs()

    assert await asyncio.gather(start(), start(), start()) == [[], [], []]
    async with database.native() as conn:
        assert await scalar(
            conn, f"SELECT count(*) FROM {database.table('schema_migrations')}"
        ) == len(_SQL_REVISIONS)


async def test_cancelled_blocked_write_is_rolled_back_before_reuse(database: Database):
    async with (
        await database.open(auto_migrate=True) as store,
        database.native() as owner,
    ):
        original = await store.enqueue(EnqueueRequest("work", dedup_key="one"))
        if database.pg:
            await owner.execute("BEGIN")
            await owner.execute(
                f"SELECT id FROM {database.table('jobs')} WHERE id=%s FOR UPDATE",
                (original.job.id,),
            )
        else:
            await owner.execute("BEGIN IMMEDIATE")
        blocked = asyncio.create_task(store.cancel_job(original.job.id))
        await asyncio.sleep(0.03)
        assert not blocked.done()
        blocked.cancel()
        await owner.rollback()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(blocked, 2)
        assert (await store.get_job(original.job.id)).status == "pending"
        assert (await store.cancel_job(original.job.id)).status == "cancelled"


async def test_fail_closed_after_close(database: Database):
    store = await database.open(auto_migrate=True)
    await asyncio.gather(store.close(), store.close())
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await store.now()
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await store.enqueue(EnqueueRequest("late"))
