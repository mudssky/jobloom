"""C75/C76. Fault injection is restricted to the disposable fixture handles."""

import hashlib
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

import pytest

from jobloom import FallbackPolicy, JobLoomError
from jobloom._sql.session import Session
from jobloom.calendar import EPOCH
from jobloom.contracts import _SQL_REVISIONS
from jobloom.redis import RedisBackend

from .dispatch_support import FINISH, declare, deliver, dispatcher
from .redis_proxy import Proxy
from .redis_support import REDIS_ENABLED, RedisDatabase
from .sql_support import Database, scalar
from .support import Case

pytestmark = pytest.mark.asyncio
STALE = "invalid_state_transition"


class _Fault:
    """Withhold the driver's successful COMMIT reply, or fail before a chosen insert."""

    def __init__(self, store):
        self.session = store._session
        self.drop = False
        self.reject = None
        self.attempts = 0
        self.committed = 0

    @asynccontextmanager
    async def open(self):
        async with self.session() as q:
            self.connection = q.connection
            yield Session(self, q.layout)

    def __getattr__(self, name):
        return getattr(self.connection, name)

    @asynccontextmanager
    async def cursor(self, **options):
        async with self.connection.cursor(**options) as real:
            fault = self

            class Cursor:
                def __getattr__(self, name):
                    return getattr(real, name)

                async def execute(self, sql, args):
                    if sql == "BEGIN" or sql == "BEGIN IMMEDIATE":
                        fault.attempts += 1
                    if fault.reject and sql.startswith("INSERT INTO " + fault.reject):
                        raise ConnectionError()
                    await real.execute(sql, args)
                    if sql == "COMMIT":
                        fault.committed += 1
                        if fault.drop:
                            fault.drop = False
                            raise ConnectionError()

            yield Cursor()


async def test_C75_drop_sql_commit_reply(database: Database, monkeypatch):
    async with await database.open(auto_migrate=True) as a, await database.open() as b:
        s = await declare(a)
        r = await dispatcher(a).submit_run("fetch", [{}], on_finish=FINISH)
        await Case(a, b, 0).until(s.next_run_at)
        fault = _Fault(a)
        monkeypatch.setattr(a, "_session", fault.open)
        fault.reject = database.table("schedule_runs")
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await deliver(a, s)
        assert (await b.get_schedule("s")).next_run_at == s.next_run_at
        assert (
            not await b.list_schedule_deliveries("s") and len(await b.list_jobs()) == 1
        )

        fault.reject, fault.drop = None, True
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            await deliver(a, s)
        with pytest.raises(JobLoomError, match=STALE):
            await deliver(b, s)
        (member,) = await b.claim("w")
        fault.reject = database.table("run_finishes")
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await a.complete(*member.owner)
        assert (await b.get_job(member.job.id)).status == "running"
        assert not (await b.list_run_finishes(r.id)).finishes and not await b.list_jobs(
            queue="reports"
        )
        fault.reject, fault.drop = None, True
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            await a.complete(*member.owner)
        assert (fault.attempts, fault.committed) == (4, 2)

    async with await database.open(read_only=True) as reader:
        assert (
            len(await reader.list_schedule_deliveries("s"))
            == len((await reader.list_run_finishes(r.id)).finishes)
            == 1
        )
        assert len(await reader.list_jobs()) == 3


async def test_C76_sql_layout_barrier(database: Database, monkeypatch):
    ledger = database.table("schema_migrations")
    # Emulate the pre-dispatch ordered catalog. Native SDK cross-version
    # acceptance separately uses the actual historical clients.
    with monkeypatch.context() as old:
        old.delitem(_SQL_REVISIONS, "0005")
        async with await database.open(auto_migrate=True):
            pass
    async with database.native() as conn:

        async def seed(sql, *params):
            await conn.execute(sql.replace("?", "%s") if database.pg else sql, params)

        at = EPOCH + timedelta(seconds=60) if database.pg else 60000
        await seed(
            f"""INSERT INTO {database.table("schedules")}
            (id,name,interval_seconds,paused,revision,next_run_at,updated_at)
            VALUES ('cb','cb',60,TRUE,7,?,?)""",
            at,
            at,
        )
        for name in ("a", "b"):
            await seed(
                f"""INSERT INTO {database.table("schedule_runs")}
                (id,schedule_id,instance_id,trigger_source,status,started_at,finished_at)
                VALUES (?,'cb','w','manual','completed',?,?)""",
                name,
                at,
                at,
            )
        await seed(
            f"""INSERT INTO {database.table("runs")}
            (id,task_type,status,total_items,completed_items,created_at,updated_at,finished_at)
            VALUES ('r','fetch','completed',1,1,?,?,?)""",
            at,
            at,
            at,
        )
        await seed(
            f"""INSERT INTO {database.table("jobs")}
            (id,job_type,run_id,status,run_at,created_at,updated_at,finished_at)
            VALUES ('member','fetch','r','completed',?,?,?,?)""",
            at,
            at,
            at,
            at,
        )
        with pytest.raises(JobLoomError, match=STALE):
            await database.open(read_only=True)
        assert await scalar(conn, f"SELECT MAX(version) FROM {ledger}") == "0004"
    async with await database.open(auto_migrate=True) as current:
        await declare(current)
    with monkeypatch.context() as old:
        old.delitem(_SQL_REVISIONS, "0005")
        for migrate in (False, True):
            with pytest.raises(JobLoomError, match=STALE):
                await database.open(auto_migrate=migrate)
    async with await database.open(read_only=True) as reader:
        await _preserved(reader, 60000)


async def _preserved(reader, at):
    cb = await reader.get_schedule("cb")
    assert (cb.revision, cb.next_run_at, cb.paused, cb.target_kind) == (
        7,
        at,
        True,
        "callback",
    )
    assert len(await reader.list_schedule_runs("cb")) == 2
    assert not await reader.list_schedule_deliveries("cb")
    assert not (await reader.list_run_finishes("r")).finishes
    assert (await reader.get_run("r")).status == "completed"
    assert await reader.list_jobs(status="pending") == []


# redis_db is a fixture even when the local run has no service. Collect
# these cases only in an explicitly provisioned matrix, like test_redis.py.
if REDIS_ENABLED:

    async def test_C75_drop_redis_committed_replies(redis_db: RedisDatabase):
        async with Proxy(redis_db.url) as proxy, await redis_db.open() as peer:
            s = await declare(peer)
            r = await dispatcher(peer).submit_run("fetch", [{}], on_finish=FINISH)
            await Case(peer, peer, 0).until(s.next_run_at)
            async with await redis_db.open(url=proxy.url) as writer:
                proxy.drop = "dispatch_schedule"
                with pytest.raises(JobLoomError, match="outcome_unknown"):
                    await deliver(writer, s)
                assert not writer.local_backlog
            with pytest.raises(JobLoomError, match=STALE):
                await deliver(peer, s)
            (member,) = await peer.claim("owner")
            async with await redis_db.open(url=proxy.url) as writer:
                proxy.drop = "complete"
                with pytest.raises(JobLoomError, match="outcome_unknown"):
                    await writer.complete(*member.owner)
            proxy.disconnect()
            async with await redis_db.open(
                url=proxy.url, fallback=FallbackPolicy.FALLBACK_MEMORY
            ) as local:
                with pytest.raises(JobLoomError, match=STALE):
                    await deliver(local, s)
                with pytest.raises(JobLoomError, match=STALE):
                    await dispatcher(local).submit_run("fetch", [{}], on_finish=FINISH)
                assert local.local_backlog == 0
            assert proxy.replies["dispatch_schedule"] == proxy.replies["complete"] == 1
            assert len(await peer.list_jobs()) == 3
            assert (
                len(await peer.list_schedule_deliveries("s"))
                == len((await peer.list_run_finishes(r.id)).finishes)
                == 1
            )

    async def test_redis_last_finish_conflict_no_partial_earlier_run(
        redis_db: RedisDatabase,
    ):
        from jobloom._redis.transport import _script

        async with await redis_db.open() as store:
            app = dispatcher(store)
            clock = await store.now()
            runs = [
                await app.submit_run(
                    "fetch", [{"expires_at": clock + 400}], on_finish=FINISH
                )
                for _ in range(2)
            ]
            last = max(r.id for r in runs)
            async with redis_db.native() as client:
                data = json.dumps(
                    {
                        "id": "fin_" + last + "_1",
                        "job_type": "conflict",
                        "queue": "other",
                    }
                )
                response = await client.eval(
                    _script()[0], 1, redis_db.prefix, "enqueue", data
                )
                assert "data" in json.loads(response)
            await Case(store, store, 0).until(clock + 400)
            with pytest.raises(JobLoomError, match="already_exists"):
                await store.expire_jobs()
            for r in runs:
                assert (await store.get_run(r.id)).status == "pending"
                assert not (await store.list_run_finishes(r.id)).finishes
            assert not await store.list_jobs(queue="reports")

    async def test_C76_redis_layout_barrier(redis_db: RedisDatabase):
        from jobloom._redis.transport import _script

        db, p = redis_db, redis_db.prefix + ":v1/"
        path = os.environ.get("JOBLOOM_TEST_REDIS_0002_SCRIPT")
        if path:
            script = Path(path).read_bytes()
            assert (
                hashlib.sha256(script).hexdigest()
                == "b413335d033e8948cd88b8757ad0751c598c053c8e3a174160c35bef40f029d3"
            )
        else:
            script = _script()[0]
        async with db.native() as client:
            digest = await client.script_load(script)

            async def legacy(op, **args):
                raw = await client.evalsha(digest, 1, db.prefix, op, json.dumps(args))
                return json.loads(raw)

            for index in range(7):
                await legacy(
                    "upsert_schedule",
                    id="cb",
                    name="cb",
                    interval_seconds=54 + index,
                    initial_next_run_at=60000,
                )
            for index in range(18):
                await legacy(
                    "upsert_schedule",
                    id=f"other{index}",
                    name="old",
                    interval_seconds=1,
                    initial_next_run_at=60000,
                )
            await legacy("pause_schedule", schedule_id="cb")
            for key in ("a", "b"):
                args = dict(run_id=key, schedule_id="cb", instance_id="w")
                await legacy("claim_schedule_run", **args, trigger_source="manual")
                await legacy("finish_schedule_run", **args, status="completed")
            await legacy("submit_run", id="r", task_type="fetch", items=[{}])
            (claim,) = (await legacy("claim", worker_id="w"))["data"]
            await legacy(
                "complete",
                job_id=claim["job"]["id"],
                attempt_id=claim["attempt"]["id"],
                fencing_token=claim["job"]["fencing_token"],
            )
            if not path:
                # Local fixture without historical assets: reproduce only the
                # prior shape and marker, never duplicate an old script in the SDK.
                await client.delete(p + "schedule_ids:active", p + "schedules:due")
                for key, value in (await client.hgetall(p + "schedules")).items():
                    raw = json.loads(value)
                    for field in ("target_kind", "retired_once", "deleted"):
                        del raw[field]
                    await client.hset(p + "schedules", key, json.dumps(raw))
                await client.set(p + "version", "0002")
            for final in (False, False, True):
                with pytest.raises(JobLoomError, match=STALE):
                    await db.open(read_only=True)
                assert await client.get(p + "version") == b"0002"
                assert (
                    await RedisBackend.upgrade_storage(
                        db.url, key_prefix=db.prefix, limit=8
                    )
                    is final
                )
            assert await client.get(p + "version") == b"0003"
            async with await db.open() as current:
                await declare(current)
            if path:
                for op in ("list_schedules", "claim"):
                    assert await legacy(op, worker_id="w") == {"error": STALE}
            async with await db.open(read_only=True) as reader:
                await _preserved(reader, 60000)
                assert len(await reader.list_due_schedules(60000)) == 18
