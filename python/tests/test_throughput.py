"""Rotating admissions, producer backpressure and independent coalesced leases."""

import asyncio
from dataclasses import replace

import pytest

from jobloom import (
    CachePolicy,
    EnqueueRequest,
    ExecutionResult,
    JobLoom,
    JobLoomError,
    MemoryBackend,
)

from .support import Case

pytestmark = pytest.mark.asyncio


async def test_fair_rotation_keeps_local_priority_and_skips_ineligible_heads(
    case: Case,
):
    queues = ["empty", "paused", "a", "unknown", "b"]
    app = JobLoom(case.store, queues=queues)
    queues.clear()
    seen = []

    @app.task()
    async def fetch(job):
        seen.append((job.queue, job.priority))

    paused = await app.submit_run("fetch", [{}], queue="paused")
    await case.store.pause_run(paused.id)
    await app.enqueue("ignored", queue="unknown", priority=100)
    for priority in (10, 20, 30):
        await app.enqueue("fetch", queue="a", priority=priority)
        await app.enqueue("fetch", queue="b", priority=-priority)
    assert await app.run_once(limit=4) == 4
    assert seen == [("a", 30), ("b", -10), ("a", 20), ("b", -20)]
    assert await app.run_once("b") == 1 and seen[-1] == ("b", -30)
    assert await app.run_once(limit=5) == 1
    assert (await case.store.get_run(paused.id)).running_items == 0
    assert (await case.store.list_jobs(queue="unknown"))[0].attempts == 0


async def test_simultaneous_slots_and_early_stop_on_backend_error():
    class Store(MemoryBackend):
        calls = []
        blocked = asyncio.Event()

        async def claim(self, worker_id, **options):
            self.calls.append(options["queue"])
            if len(self.calls) <= 2:
                await self.blocked.wait()
            if options["queue"] == "fault":
                raise JobLoomError("backend_unavailable")
            return await super().claim(worker_id, **options)

    store = Store()
    app = JobLoom(store, queues=["a", "b", "fault", "last"], concurrency=2)
    app.register_job("x", lambda job: None)
    for q in ("a", "b", "last"):
        await app.enqueue("x", queue=q)
    tasks = [asyncio.create_task(app.run_once()) for _ in range(2)]
    await asyncio.sleep(0)
    assert store.calls == ["a", "b"]
    store.blocked.set()
    assert await asyncio.gather(*tasks) == [1, 1]
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await app.run_once()
    assert store.calls == ["a", "b", "fault"]
    for queues in ([], "abc", ["a", "a"], [" "], [str(i) for i in range(65)]):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            JobLoom(queues=queues)


async def test_chunked_admission_has_no_read_ahead_or_partial_commit(case: Case):
    app = JobLoom(case.store)
    consumed = []

    async def source():
        data = {}
        for i in range(5):
            consumed.append(i)
            data["i"] = i
            yield EnqueueRequest("x", data, submission_id=str(i if i != 3 else 0))

    stream = app.enqueue_chunks(source(), chunk_size=2)
    first = await anext(stream)
    assert [j.payload_json for j in first] == [{"i": 0}, {"i": 1}] and consumed == [
        0,
        1,
    ]
    with pytest.raises(JobLoomError, match="already_exists"):
        await anext(stream)
    assert consumed == [0, 1, 2, 3] and len(await case.store.list_jobs()) == 2
    sizes = [
        len(batch)
        async for batch in app.enqueue_chunks(
            (EnqueueRequest("x") for _ in range(5)), chunk_size=2
        )
    ]
    assert sizes == [2, 2, 1]


async def test_chunk_failure_cancellation_and_ambiguous_delivery_stop_consumption():
    consumed = []

    def source():
        for i in range(5):
            consumed.append(i)
            yield EnqueueRequest("x", i)

    class Ambiguous(MemoryBackend):
        async def enqueue_batch(self, rows):
            await super().enqueue_batch(rows)
            raise JobLoomError("outcome_unknown")

    app = JobLoom(Ambiguous())
    with pytest.raises(JobLoomError, match="outcome_unknown"):
        await anext(app.enqueue_chunks(source(), chunk_size=2))
    assert consumed == [0, 1] and len(await app.backend.list_jobs()) == 2
    for size in (0, True, 1025):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await anext(app.enqueue_chunks(source(), chunk_size=size))
    assert consumed == [0, 1]
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await anext(app.enqueue_chunks([EnqueueRequest("x"), None]))
    consumed.clear()
    stream = JobLoom().enqueue_chunks(source(), chunk_size=1)
    await anext(stream)
    await stream.aclose()
    assert consumed == [0]

    consumed.clear()
    blocked = asyncio.Event()

    class Slow(MemoryBackend):
        async def enqueue_batch(self, rows):
            blocked.set()
            await asyncio.Event().wait()

    stream = JobLoom(Slow()).enqueue_chunks(source(), chunk_size=2)
    task = asyncio.create_task(anext(stream))
    await asyncio.wait_for(blocked.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert consumed == [0, 1]


async def test_same_authority_coalescing_publishes_only_post_commit(case: Case):
    app = JobLoom(case.store, concurrency=4)
    calls = []
    release = asyncio.Event()

    @app.task(cache=CachePolicy(True, 60, coalesce=True))
    async def fetch(job):
        calls.append(job.id)
        await release.wait()
        return {"from": job.id}

    for _ in range(4):
        await app.enqueue("fetch", cache_key="v1:x")
    tasks = [asyncio.create_task(app.run_once()) for _ in range(4)]
    try:
        for _ in range(100):
            if calls and len(await case.store.list_jobs(status="running")) == 4:
                break
            await asyncio.sleep(0.01)
        assert len(await case.store.list_jobs(status="running")) == 4
        assert len(calls) == 1 and await case.store.cache_get("v1:x") is None
    finally:
        release.set()
        assert await asyncio.gather(*tasks) == [1] * 4
    rows = await case.store.list_jobs()
    assert all(
        j.status == "completed"
        and j.attempts == 1
        and j.result_json == {"from": calls[0]}
        for j in rows
    )
    assert not app._executor._fills and len(calls) == 1


async def test_coalesced_waiter_renews_and_cancellation_never_unblocks_next_owner():
    class Store(MemoryBackend):
        beats = set()

        async def heartbeat(self, *args, **options):
            await super().heartbeat(*args, **options)
            self.beats.add(args[0])

    store = Store()
    app = JobLoom(store, lease_ms=150, concurrency=3)
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    @app.task(cache=CachePolicy(True, 60, coalesce=True))
    async def fetch(job):
        calls.append(job.id)
        entered.set()
        await release.wait()
        return 123

    jobs = [
        (await app.enqueue("fetch", cache_key="v1:x", priority=p)).job
        for p in (3, 2, 1)
    ]
    first = asyncio.create_task(app.run_once())
    await asyncio.wait_for(entered.wait(), 1)
    waiter, last = (asyncio.create_task(app.run_once()) for _ in range(2))
    await asyncio.sleep(0.22)
    assert store.beats == {j.id for j in jobs}
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await asyncio.sleep(0.06)
    assert calls == [jobs[0].id]
    release.set()
    assert await asyncio.gather(first, last) == [1, 1]
    assert (
        not app._executor._fills
        and (await store.get_job(jobs[-1].id)).result_json == 123
    )


@pytest.mark.parametrize("failure", ["dead", "fenced", "uncertain", "cache", "cancel"])
async def test_fill_failure_hands_off_without_inheriting_results(failure):
    class Store(MemoryBackend):
        async def complete(self, *args, **kw):
            value = await super().complete(*args, **kw)
            if failure == "uncertain" and value.id == original.id:
                raise JobLoomError("outcome_unknown")
            return value

        async def cache_set(self, *args):
            if failure == "cache" and args[1] == "early":
                raise JobLoomError("backend_unavailable")
            await super().cache_set(*args)

    app = JobLoom(Store(), concurrency=2)
    started, finish = asyncio.Event(), asyncio.Event()
    original = (await app.enqueue("fetch", priority=10, cache_key="v1:x")).job
    other = (await app.enqueue("fetch", cache_key="v1:x")).job

    @app.task(cache=CachePolicy(True, 60, coalesce=True))
    async def fetch(job):
        if job.id != original.id:
            return "next"
        started.set()
        await finish.wait()
        return ExecutionResult.failed("no") if failure == "dead" else "early"

    first = asyncio.create_task(app.run_once())
    await asyncio.wait_for(started.wait(), 1)
    second = asyncio.create_task(app.run_once())
    await asyncio.sleep(0)
    if failure == "fenced":
        await app.backend.cancel_job(original.id)
    if failure == "cancel":
        first.cancel()
    finish.set()
    values = await asyncio.wait_for(
        asyncio.gather(first, second, return_exceptions=True), 2
    )
    assert values[1] == 1
    assert (await app.backend.get_job(other.id)).result_json == "next"
    assert (await app.backend.cache_get("v1:x")).value_json == "next"
    assert not app._executor._fills


async def test_authorities_and_unkeyed_work_do_not_share_a_fill():
    class Store(MemoryBackend):
        targets = {}

        def job_cache(self, identifier):
            return self.targets.get(identifier)

    store = Store()
    app = JobLoom(store, concurrency=4)
    active = set()
    ready = asyncio.Event()

    @app.task(cache=CachePolicy(True, 10, coalesce=True))
    async def fetch(job):
        active.add(job.id)
        if len(active) == 4:
            ready.set()
        await ready.wait()
        return job.id

    for key, target in [
        ("v1:x", MemoryBackend()),
        ("v1:x", MemoryBackend()),
        ("v1:x", None),
        (None, store),
    ]:
        j = (await app.enqueue("fetch", cache_key=key)).job
        store.targets[j.id] = target
    assert (
        await asyncio.wait_for(asyncio.gather(*(app.run_once() for _ in range(4))), 2)
        == [1] * 4
    )
    assert not app._executor._fills
    with pytest.raises(ValueError):
        replace(CachePolicy(), coalesce=True)
