"""Observed failures against isolated real Redis, never an emulated dispatcher."""

import asyncio
from dataclasses import replace

import pytest

from jobloom import (
    BackendMode,
    CachePolicy,
    CleanupResult,
    EnqueueRequest,
    ExecutionResult,
    FallbackPolicy,
    JobLoom,
    JobLoomError,
    RetentionPolicy,
    ScheduleDef,
)
from jobloom.calendar import wall_ms

from .redis_proxy import Proxy
from .redis_support import RedisDatabase
from .support import Case, http

pytestmark = pytest.mark.asyncio
LOCAL = FallbackPolicy.FALLBACK_MEMORY


async def test_shutdown_survives_probe_finishing_during_cancellation(
    redis_db: RedisDatabase, monkeypatch
):
    store = await redis_db.open()
    started = asyncio.Event()

    async def probe(op, args, convert, *, probe=False):
        assert probe and op == "time"
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return wall_ms()  # model a read racing the cancellation of wait_for

    monkeypatch.setattr(store._link, "call", probe)
    try:
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.wait_for(store.close(), 2)
        assert store._link._monitor.done()
    finally:
        store._link._monitor.cancel()
        await store.close()


async def test_C55_lost_cooldown_ack_never_replays_or_switches(redis_db: RedisDatabase):
    async with (
        Proxy(redis_db.url) as proxy,
        await redis_db.open(url=proxy.url) as a,
        await redis_db.open() as b,
    ):
        await b.set_resource_limit("A", max_concurrency=1)
        job = await b.enqueue(EnqueueRequest("fetch", concurrency_key="A"))
        proxy.drop = "cooldown_resource"
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            await a.cooldown_resource("A", 2200)
        proxy.disconnect()
        await connected(a, False)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await a.pause_queue("default")
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await a.enqueue(EnqueueRequest("fetch", disposable=True))
        cutoff = (await b.get_resource_limit("A")).cooldown_until
        assert cutoff > await b.now() and not await b.claim("b")
        proxy.online = True
        await connected(a)
        assert (await a.get_resource_limit("A")).cooldown_until == cutoff
        assert proxy.replies["cooldown_resource"] == 1 and a.local_backlog == 0
        await Case(a, b, 0).until(cutoff)
        (claim,) = await b.claim("b")
        assert claim.job.id == job.job.id and claim.job.attempts == 1


async def test_disposable_handle_rejects_governed_admissions(redis_db: RedisDatabase):
    async with (
        Proxy(redis_db.url, online=False) as proxy,
        await redis_db.open(url=proxy.url, fallback=LOCAL) as local,
    ):
        for action in (
            local.enqueue(
                EnqueueRequest("fetch", disposable=True, execution_timeout_ms=1)
            ),
            local.enqueue(
                EnqueueRequest("fetch", disposable=True, expires_at=wall_ms() + 1000)
            ),
            local.cooldown_resource("key", 10),
            local.pause_queue("default"),
        ):
            with pytest.raises(JobLoomError, match="invalid_state_transition"):
                await action
        assert local.local_backlog == 0


async def connected(store, expected=True):
    async def observe():
        while store.schedule_available() != expected:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(observe(), 6)


async def due_locally(store, job_id, target):
    async def wait():
        while (remaining := target - await store.job_now(job_id)) > 0:
            await asyncio.sleep(remaining / 1000)

    await asyncio.wait_for(wait(), 6)


async def test_C16_redis_fallback_to_memory(redis_db: RedisDatabase):
    db = redis_db
    async with Proxy(db.url) as proxy, await db.open(url=proxy.url) as strict:
        proxy.disconnect()
        await connected(strict, False)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await db.open(url=proxy.url)
        req = EnqueueRequest("fetch", disposable=True)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await strict.enqueue(req)
        assert (
            strict.mode == BackendMode.REDIS
            and strict.degraded
            and not strict.local_backlog
        )

        async with await db.open(url=proxy.url, fallback=LOCAL) as local:
            app = JobLoom(local)
            calls = []

            @app.schedule("shared", interval_seconds=1)
            async def shared():
                calls.append(True)

            for action in (
                app.submit_run("fetch", [{"item_key": "shared"}]),
                app.enqueue("fetch"),
                app.enqueue("fetch", disposable=True, submission_id="receipt"),
                app.enqueue_batch([req]),
                app.trigger_schedule_now("shared"),
                local.try_acquire("scheduler", "local", 1000),
                local.get_job("remote"),
                local.cancel_job("remote"),
                local.retry_dead_job("remote"),
                local.list_jobs(run_id="remote"),
                local.cache_get("v1:key"),
                local.cache_set("v1:key", 1, None),
            ):
                with pytest.raises(JobLoomError, match="backend_unavailable"):
                    await action
            j = (await local.enqueue(req)).job
            (first,) = await local.claim("local")
            assert first.job.id == j.id and local.local_backlog == 1
            await local.complete(*first.owner)
            assert (await local.get_job(j.id)).status == "completed"
            assert await local.list_jobs() == [await local.get_job(j.id)]
            assert (await local.queue_stats())[0].completed == 1
            assert not local.local_backlog and await app.tick() == 0 and not calls
            status, health, _ = await http(app.asgi(), "/api/v1/health")
            assert status == 200 and health["degraded"] and "://" not in str(health)
            assert health["backend_mode"] == "redis_memory_fallback"
            await app.shutdown()
        async with await db.open() as peer:
            assert await peer.list_jobs() == await peer.list_schedules() == []


async def test_C24_stale_leader_after_disconnect(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url) as proxy,
        await db.open(url=proxy.url) as a,
        await db.open() as b,
    ):
        case = Case(b, a, await b.now())
        due = case.base + 2000
        await b.upsert_schedule(ScheduleDef.every("s", 10, mode="leader"), due)
        old = await a.try_acquire("scheduler", "a", 1000)
        assert old and not old.lost.is_set()
        proxy.disconnect()
        await connected(a, False)
        assert old.lost.is_set()
        await case.at(1100)
        live = await b.try_acquire("scheduler", "b", 5000)
        assert live and live.generation > old.generation
        proxy.online = True
        await connected(a)
        assert await a.renew(old, 5000) is None and not await a.release(old)
        assert await a.try_acquire("scheduler", "a", 5000) is None
        await case.until(due)
        params = dict(
            trigger_source="schedule",
            scheduled_for=due,
            expected_revision=1,
            next_run_at=due + 10000,
        )
        # Bypass the local event as well to exercise the actual Redis guard.
        for proof in [old, replace(old, lost=asyncio.Event()), None]:
            with pytest.raises(JobLoomError, match="fencing_mismatch"):
                await a.claim_schedule_run("s", instance_id="a", leader=proof, **params)
        newer = await b.renew(live, 5000)
        assert newer.lost is live.lost and not live.lost.is_set()
        run = await b.claim_schedule_run("s", instance_id="b", leader=newer, **params)
        assert run.instance_id == "b" and run.scheduled_for == due
        assert await a.list_schedule_runs("s") == [run]
        await b.finish_schedule_run(run.owner, "completed")
        assert await b.release(newer) and live.lost.is_set()
        next_term = await b.try_acquire("scheduler", "b", 150)
        assert next_term.generation > live.generation
        await asyncio.wait_for(next_term.lost.wait(), 1)
        await case.until(next_term.expires_at)
        assert await b.renew(next_term, 1000) is None
        third = await a.try_acquire("scheduler", "b", 5000)
        assert third.generation > next_term.generation
        assert not await b.release(next_term) and await a.release(third)


async def test_C25_redis_lost_admission_reply(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url) as proxy,
        await db.open(url=proxy.url, fallback=LOCAL) as a,
        await db.open() as b,
    ):
        req = EnqueueRequest("fetch", submission_id="req1", disposable=True)
        initial_evals = proxy.commands["EVAL"]
        proxy.miss = "enqueue"
        proxy.drop = "enqueue"
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            await a.enqueue(req)
        assert proxy.miss is None and proxy.commands["EVAL"] == initial_evals + 1
        assert proxy.replies["enqueue"] == 1 and a.local_backlog == 0
        (first,) = await b.claim("b", limit=10)
        assert first.job.submission_id == "req1"
        await b.complete(*first.owner)
        await connected(a)
        assert proxy.replies["enqueue"] == 1
        seen = await a.enqueue(req)
        assert seen.deduplicated and seen.job.id == first.job.id
        assert seen.job.status == "completed" and seen.job.attempts == 1
        assert len(await a.list_attempts(first.job.id)) == 1
        assert await a.list_jobs() == await b.list_jobs() == [seen.job]
        assert proxy.replies["enqueue"] == 2 and a.local_backlog == 0

        # A request without a receipt is also unsafe to retry on a lost reply.
        proxy.drop = "enqueue"
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            await a.enqueue(replace(req, submission_id=None))
        assert proxy.replies["enqueue"] == 3 and not a.local_backlog
        assert len(await b.list_jobs(status="pending")) == 1


async def test_C26_redis_cutback_drain(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url, online=False) as proxy,
        await db.open(url=proxy.url, fallback=LOCAL) as a,
        await db.open() as b,
    ):
        app = JobLoom(a)
        calls = []

        @app.task()
        async def fetch(job):
            calls.append(job.id)

        retry = (await app.enqueue("fetch", disposable=True, priority=100)).job
        live = (await app.enqueue("fetch", disposable=True, priority=10)).job
        waiting = (await app.enqueue("fetch", disposable=True)).job
        retry_at = wall_ms() + 2700
        delayed = (
            await app.enqueue("fetch", disposable=True, run_at=retry_at + 400)
        ).job
        (first,) = await a.claim("a")
        assert first.job.id == retry.id
        await a.fail_or_retry(*first.owner, retry_at=retry_at)
        (second,) = await a.claim("a")
        assert second.job.id == live.id and a.local_backlog == 4
        proxy.online = True
        await connected(a)
        fresh = (await app.enqueue("fetch", disposable=True)).job
        (remote,) = await b.claim("b", limit=10)
        assert remote.job.id == fresh.id and a.job_cache(fresh.id) is a
        assert a.job_cache(live.id) is None and a.local_backlog == 4
        assert a.mode == BackendMode.REDIS_MEMORY_FALLBACK and app.health()["degraded"]
        await a.heartbeat(*second.owner, phase="local")
        await a.complete(*second.owner)
        assert await app.run_once(limit=5) == 1 and calls == [waiting.id]
        proxy.disconnect()
        await connected(a, False)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await a.complete(*remote.owner)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await a.get_job(fresh.id)
        assert (
            await a.get_job(delayed.id)
        ).status == "pending" and a.local_backlog == 2
        proxy.online = True
        await connected(a)
        assert (await b.get_job(fresh.id)).status == "running" and a.degraded
        await b.complete(*remote.owner)
        assert await app.run_once() == 0
        await due_locally(a, retry.id, retry_at)
        assert await app.run_once() == 1 and calls[-1] == retry.id
        assert a.local_backlog == 1 and a.degraded
        await due_locally(a, delayed.id, delayed.run_at)
        assert await app.run_once() == 1 and calls == [waiting.id, retry.id, delayed.id]
        assert (
            not a.local_backlog
            and a.mode == BackendMode.REDIS
            and not app.health()["degraded"]
        )
        assert (await a.list_attempts(live.id))[0].phase == "local"
        assert (await a.queue_stats())[0].completed == 5
        assert (await b.queue_stats())[0].completed == 1 and len(
            await b.list_jobs()
        ) == 1
        seen, before = [], None
        while page := await a.list_jobs(limit=2, before=before):
            assert len(page) <= 2
            for job in page:
                key = (job.created_at, job.id)
                assert before is None or key < before
                before = key
                seen.append(job.id)
        assert len(seen) == 5 and set(seen) == {
            retry.id,
            live.id,
            waiting.id,
            delayed.id,
            fresh.id,
        }


async def test_local_replay_rescue_and_cache_stay_local(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url, online=False) as proxy,
        await db.open(url=proxy.url, fallback=LOCAL) as a,
        await db.open() as b,
    ):
        app = JobLoom(a)
        calls = []

        @app.task(cache=CachePolicy(enabled=True, ttl_seconds=60))
        async def fetch(job):
            calls.append(job.id)
            if len(calls) == 1:
                return ExecutionResult.retry("busy", retry_after_ms=0)
            if len(calls) == 2:
                return ExecutionResult.failed("failed")
            return {"local": True}

        req = EnqueueRequest(
            "fetch", disposable=True, dedup_key="work", cache_key="v1:x"
        )
        j = (await a.enqueue(req)).job
        assert (await a.enqueue(req)).deduplicated and a.local_backlog == 1
        assert await app.run_once(limit=2) == 2 and not a.local_backlog
        assert (await a.get_job(j.id)).status == "dead"
        proxy.online = True
        await connected(a)
        await b.cache_set("v1:x", {"remote": True}, None)
        await a.retry_dead_job(j.id)
        assert a.local_backlog == 1 and a.degraded
        (lost,) = await a.claim("a", lease_ms=50)
        await asyncio.sleep(0.08)
        assert await a.rescue_expired_leases() == [j.id]
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await a.complete(*lost.owner)
        assert await app.run_once() == 1 and calls == [j.id] * 3
        assert (await a.get_job(j.id)).result_json == {"local": True}
        assert (await b.cache_get("v1:x")).value_json == {"remote": True}
        assert not a.degraded and await b.list_jobs() == []


async def test_remote_schedules_resume_during_drain(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url, online=False) as proxy,
        await db.open(url=proxy.url, fallback=LOCAL) as a,
        await db.open() as b,
    ):
        app = JobLoom(
            a, scheduler_only=True, scheduler_interval_ms=25, rescue_interval_ms=25
        )
        due = await b.now()
        await b.upsert_schedule(ScheduleDef.every("refresh", 3600), due)
        old = await b.claim_schedule_run(
            "refresh", instance_id="crashed", trigger_source="manual", lease_ms=100
        )
        waiting = await app.enqueue("fetch", disposable=True, run_at=due + 86400000)
        entered = asyncio.Event()

        @app.schedule("refresh", interval_seconds=3600)
        async def refresh():
            entered.set()

        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await app.trigger_schedule_now("refresh")
        stop = asyncio.Event()
        runtime = asyncio.create_task(app.start(stop))
        try:
            await asyncio.sleep(0.12)
            assert not entered.is_set()
            proxy.online = True
            await asyncio.wait_for(entered.wait(), 5)
        finally:
            stop.set()
            await asyncio.wait_for(runtime, 5)
        assert (
            a.schedule_available() and app.health()["degraded"] and a.local_backlog == 1
        )
        assert (await app.trigger_schedule_now("refresh")).status == "completed"
        history = await b.list_schedule_runs("refresh")
        assert len(history) == 3
        assert [v.id for v in history if v.status == "failed"] == [old.id]
        assert [v.scheduled_for for v in history if v.trigger_source == "schedule"] == [
            due
        ]
        assert await b.list_jobs() == []
        await a.cancel_job(waiting.job.id)
        assert not app.health()["degraded"]


async def test_lost_completion_never_reruns_handler(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url) as proxy,
        await db.open(url=proxy.url, fallback=LOCAL) as a,
        await db.open() as b,
    ):
        app = JobLoom(a)
        calls = []

        @app.task()
        async def fetch(job):
            calls.append(job.id)
            return {"ok": True}

        job = (await app.enqueue("fetch", disposable=True)).job
        proxy.drop = "complete"
        with pytest.raises(JobLoomError, match="outcome_unknown"):
            await app.run_once()
        assert (await b.get_job(job.id)).status == "completed"
        await connected(a)
        assert await app.run_once() == 0 and not a.local_backlog
        assert calls == [job.id] and proxy.replies["complete"] == 1


async def test_cancelled_admission_disposes_the_socket(redis_db: RedisDatabase):
    db = redis_db
    async with (
        Proxy(db.url) as proxy,
        await db.open(url=proxy.url, fallback=LOCAL, pool_size=1) as a,
        await db.open() as b,
    ):
        proxy.hold = "enqueue"
        req = EnqueueRequest("fetch", submission_id="stable", disposable=True)
        admission = asyncio.create_task(a.enqueue(req))
        try:
            await asyncio.wait_for(proxy.held.wait(), 3)
            admission.cancel()
            with pytest.raises(asyncio.CancelledError):
                await admission
            (job,) = await b.list_jobs()
            assert await a.get_job(job.id) == job
            assert (
                not a.degraded and not a.local_backlog and proxy.replies["enqueue"] == 1
            )
            same = await a.enqueue(req)
            assert same.job == job and same.deduplicated
        finally:
            proxy.resume.set()
            await asyncio.gather(admission, return_exceptions=True)


async def test_leadership_health_observes_loss_between_ticks(redis_db: RedisDatabase):
    async with (
        Proxy(redis_db.url) as proxy,
        await redis_db.open(url=proxy.url) as store,
    ):
        app = JobLoom(store)
        await app.register_schedule(
            ScheduleDef.every("s", 60, mode="leader"), lambda: None
        )
        assert await app.tick() == 0
        assert app.health()["leadership"] == "leader"
        proxy.disconnect()
        await connected(store, False)
        status, snapshot, _ = await http(app.asgi(), "/api/v1/health")
        assert status == 200 and snapshot["leadership"] == "unavailable"
        assert snapshot["degraded"] and snapshot["backend_mode"] == "redis"
        await app.shutdown()


async def test_retention_never_migrates_or_deletes_local_history(
    redis_db: RedisDatabase,
):
    async with (
        Proxy(redis_db.url, online=False) as proxy,
        await redis_db.open(url=proxy.url, fallback=LOCAL) as a,
        await redis_db.open() as b,
    ):
        local = await a.enqueue(EnqueueRequest("fetch", disposable=True))
        await a.cancel_job(local.job.id)
        remote = await b.enqueue(EnqueueRequest("fetch"))
        await b.cancel_job(remote.job.id)
        policy = RetentionPolicy(jobs_ms=1)
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await a.cleanup(policy)
        assert (await a.get_job(local.job.id)).status == "cancelled"
        proxy.online = True
        await connected(a)
        assert await a.cleanup(policy) == CleanupResult(jobs=1)
        assert await b.list_jobs() == []
        assert [j.id for j in await a.list_jobs()] == [local.job.id]
