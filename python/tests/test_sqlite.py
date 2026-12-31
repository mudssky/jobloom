"""SQLite contention, borrowed transaction safety and file policies."""

import sqlite3
import sys

import pytest

from jobloom import EnqueueRequest, JobLoomError
from jobloom.sqlite import SQLiteBackend, SQLiteBusyError

from .sql_support import namespace, scalar

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("driver", ["sqlite"])
async def test_C27_sqlite_busy_snapshot(driver, tmp_path):
    async with (
        namespace(driver, tmp_path) as db,
        await db.open(auto_migrate=True, busy_timeout_ms=20) as store,
    ):
        jobs = db.table("jobs")
        req = EnqueueRequest("fetch", submission_id="req")
        async with db.native(timeout=0.020) as a, db.native(timeout=0.020) as b:
            assert (await scalar(a, "PRAGMA journal_mode")).lower() == "wal"
            assert await scalar(a, "PRAGMA busy_timeout") == 20
            await a.execute("BEGIN DEFERRED")
            assert await scalar(a, f"SELECT count(*) FROM {jobs}") == 0
            await b.execute("BEGIN IMMEDIATE")
            other = await store.enqueue_in_tx(b, EnqueueRequest("fetch"))
            await b.commit()
            with pytest.raises(SQLiteBusyError) as raised:
                await store.enqueue_in_tx(a, req)
            # Python 3.10 cannot distinguish extended busy codes. The same
            # obsolete WAL snapshot must still force an explicit restart.
            assert raised.value.sqlite_code == (
                517 if sys.version_info >= (3, 11) else 5
            )
            assert raised.value.restart_required and a.in_transaction
            assert await scalar(a, f"SELECT count(*) FROM {jobs}") == 0
            await a.rollback()
            await b.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.OperationalError) as busy:
                await a.execute("BEGIN IMMEDIATE")
            if sys.version_info >= (3, 11):
                assert busy.value.sqlite_errorcode == 5
            else:
                assert str(busy.value) == "database is locked"
            await b.rollback()
            await a.execute("BEGIN IMMEDIATE")
            admitted = await store.enqueue_in_tx(a, req)
            assert a.in_transaction and not admitted.deduplicated
            await a.commit()
        rows = await store.list_jobs()
        assert {r.id for r in rows} == {other.job.id, admitted.job.id}
        saved = await store.get_job(admitted.job.id)
        assert saved.submission_id == "req" and saved.status == "pending"


async def test_read_only_does_not_create_files_or_change_journal(tmp_path):
    path = tmp_path / "missing.db"
    with pytest.raises(JobLoomError):
        await SQLiteBackend.open(path, read_only=True)
    assert not path.exists()
    async with await SQLiteBackend.open(
        path, auto_migrate=True, preserve_journal_mode=True
    ) as writable:
        assert await scalar(writable._db, "PRAGMA journal_mode") == "delete"
    async with await SQLiteBackend.open(path, read_only=True) as view:
        assert await scalar(view._db, "PRAGMA journal_mode") == "delete"
        assert await scalar(view._db, "PRAGMA query_only") == 1
        with pytest.raises(sqlite3.OperationalError):
            await view._db.execute('DELETE FROM "jobloom_jobs"')


async def test_bounded_owned_writer_backoff(tmp_path):
    async with (
        namespace("sqlite", tmp_path) as db,
        await db.open(auto_migrate=True, busy_timeout_ms=10) as store,
    ):
        async with db.native() as host:
            await host.execute("BEGIN IMMEDIATE")
            with pytest.raises(SQLiteBusyError) as exc:
                await store.enqueue(EnqueueRequest("fetch"))
            assert exc.value.sqlite_code == 5 and host.in_transaction
            await host.rollback()
        assert await store.list_jobs() == []
        assert (await store.enqueue(EnqueueRequest("fetch"))).job.status == "pending"
