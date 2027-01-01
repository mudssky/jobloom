"""C70–C72. Probe real claims and local order, never wall-clock fairness."""

import asyncio
import json
from pathlib import Path

import pytest

from jobloom import EnqueueRequest, JobLoom, JobLoomError, QueuePolicy

from .support import Case

pytestmark = pytest.mark.asyncio
FIXTURE = json.loads(
    (Path(__file__).parents[2] / "spec/v1/conformance/queue-policies.json").read_text()
)


def policy(sample):
    return QueuePolicy(sample["strategy"], FIXTURE["queues"], sample.get("weights"))


async def test_C70_queue_priority_and_distribution(case: Case, monkeypatch):
    claims = []
    original = case.store.claim

    async def record(*args, **kwargs):
        claims.append(kwargs["queue"])
        return await original(*args, **kwargs)

    monkeypatch.setattr(case.store, "claim", record)
    for raw in [
        *FIXTURE["invalid"],
        {"strategy": "strict", "queues": list(map(str, range(65)))},
    ]:
        with pytest.raises(JobLoomError, match="invalid_argument"):
            JobLoom(case.store, queue_policy=QueuePolicy(**raw))
    large = QueuePolicy("weighted", list(map(str, range(64))), [1, 64] * 32)
    assert len(JobLoom(case.store, queue_policy=large)._worker_queues()) == 64
    for legacy in ({"queues": ["a"]}, {"queue": "default"}):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            JobLoom(case.store, queue_policy=large, **legacy)
    assert not claims

    for sample in FIXTURE["backlog"]:
        app, seen = JobLoom(case.store, queue_policy=policy(sample)), []
        kind, turns = sample["strategy"], FIXTURE["turns"]
        app.register_job(kind, lambda j, out=seen: out.append((j.queue, j.priority)))
        await app.enqueue_batch(
            [
                EnqueueRequest(kind, queue=q, priority=i)
                for q in FIXTURE["queues"]
                for i in range(turns)
            ]
        )
        claims.clear()
        assert await app.run_once(limit=turns) == turns
        cycle = sample["cycle"]
        assert claims == (cycle * turns)[:turns] == [q for q, _ in seen]
        for queue in FIXTURE["queues"]:
            priorities = [p for q, p in seen if q == queue]
            assert priorities == list(reversed(range(turns)))[: len(priorities)]
        assert app._worker_queues() == FIXTURE["queues"]
        assert (await app.enqueue(kind)).job.queue == "default"
        print("backlog", case.store.mode.value, kind, claims)

    legacy = JobLoom(case.store, queues=["l", "r"])
    legacy.register_job("old", lambda _: None)
    for queue in ("l", "r", "l"):
        await legacy.enqueue("old", queue=queue)
    claims.clear()
    assert await legacy.run_once(limit=3) == 3 and claims == ["l", "r", "l"]


async def _block_a(case: Case, app: JobLoom, kind: str, hole: str):
    if hole == "empty":
        return None
    if hole == "unsupported_type":
        return (await app.enqueue("unsupported", queue="a")).job
    if hole == "run_paused":
        run = await app.submit_run(kind, [{}], queue="a")
        await case.peer.pause_run(run.id)
        return (await case.peer.list_jobs(run_id=run.id))[0]
    if hole == "queue_paused":
        await app.pause_queue("a")
    if hole == "type_paused":
        await app.pause_job_type("a", kind)
    if hole == "expired":
        until = await case.store.now() + 120
        job = (await app.enqueue(kind, queue="a", expires_at=until)).job
        await case.until(until)
        return job
    key = kind if hole in ("cooldown", "saturated") else None
    if key:
        await case.store.set_resource_limit(key, max_concurrency=1)
        if hole == "cooldown":
            await case.store.cooldown_resource(key, 30000)
        else:
            await app.enqueue(kind, queue="held", concurrency_key=key)
            assert (
                len(
                    await case.peer.claim(
                        "hold", queue="held", limit=1, accepted_job_types=[kind]
                    )
                )
                == 1
            )
    return (await app.enqueue(kind, queue="a", concurrency_key=key)).job


async def test_C71_queue_holes_and_faults(case: Case, monkeypatch):
    store = case.store
    original, probes = store.claim, []
    fault = None

    async def record(*args, **kwargs):
        q = kwargs["queue"]
        probes.append(q)
        assert kwargs["limit"] == 1
        if q == "b" and fault in ("backend_unavailable", "outcome_unknown"):
            raise JobLoomError(fault)
        rows = await original(*args, **kwargs)
        if q == "a" and fault == "drain":
            app._draining = True
        if q == "a" and fault == "stop":
            app._stop.set()
        return rows

    monkeypatch.setattr(store, "claim", record)
    holes = [
        "empty",
        "queue_paused",
        "type_paused",
        "unsupported_type",
        "run_paused",
        "saturated",
        "cooldown",
        "expired",
    ]
    for sample in FIXTURE["holes"]:
        # Each handler admits only that subcase's fresh backlog.
        fault = None
        for hole in holes:
            app = JobLoom(store, queue_policy=policy(sample))
            kind = sample["strategy"] + "_" + hole
            seen = []
            app.register_job(kind, lambda job, out=seen: out.append(job.queue))
            blocked = await _block_a(case, app, kind, hole)
            await app.enqueue_batch(
                [EnqueueRequest(kind, queue=q) for q in "bc" for _ in range(3)]
            )
            for expected in sample["probes"]:
                probes.clear()
                assert (
                    await app.run_once() == 1
                    and probes == expected
                    and seen[-1] == expected[-1]
                )
            if blocked:
                assert (await case.peer.get_job(blocked.id)).attempts == 0
            if hole == "queue_paused":
                await app.resume_queue("a")
            if hole == "type_paused":
                await app.resume_job_type("a", kind)
        for fault in (None, "backend_unavailable", "outcome_unknown", "drain", "stop"):
            app = JobLoom(store, queue_policy=policy(sample))
            app.register_job("absent", lambda _: None)
            app._stop = asyncio.Event()
            probes.clear()
            if fault in ("backend_unavailable", "outcome_unknown"):
                with pytest.raises(JobLoomError, match=fault):
                    await app.run_once()
                assert probes == ["a", "b"]
            else:
                assert await app.run_once() == 0
                assert probes == (["a"] if fault else ["a", "b", "c"])
            assert app._in_flight == 0
            print("holes", store.mode.value, sample["strategy"], fault, probes)


async def test_C72_shared_queue_tickets(case: Case, monkeypatch):
    app = JobLoom(
        case.store,
        concurrency=2,
        queue_policy=QueuePolicy("weighted", ["a", "b", "c"], [1, 1, 1]),
    )
    app.register_job("fetch", lambda _: None)
    await app.enqueue_batch([EnqueueRequest("fetch", queue=q) for q in "bcccc"])
    original = case.store.claim
    held, reserved, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    probes = []

    async def record(*args, **kwargs):
        queue = kwargs["queue"]
        probes.append(queue)
        rows = await original(*args, **kwargs)
        if queue == "a":
            assert not rows
            held.set()
            await reserved.wait()
        elif queue == "b" and rows:
            reserved.set()
            await release.wait()
        elif queue == "c" and not release.is_set():
            assert (
                app._in_flight == 2
                and len(await case.peer.list_jobs(status="running")) == 2
            )
            release.set()
        return rows

    monkeypatch.setattr(case.store, "claim", record)
    first = asyncio.create_task(app.run_once())
    try:
        await asyncio.wait_for(held.wait(), 3)
        counts = await asyncio.wait_for(asyncio.gather(first, app.run_once()), 5)
        assert counts == [1, 1] and probes == ["a", "b", "b", "c"]
        probes.clear()
        assert await app.run_once("c") == await app.run_once() == 1
        assert probes == ["c", "c"] and app._in_flight == 0
    finally:
        reserved.set()
        release.set()
        await asyncio.gather(first, return_exceptions=True)


async def test_foreground_sweep_does_not_probe_another_queue_after_shutdown():
    from jobloom import MemoryBackend

    entered, release = asyncio.Event(), asyncio.Event()
    probes = []

    class Delayed(MemoryBackend):
        async def claim(self, worker_id, **kwargs):
            probes.append(kwargs["queue"])
            entered.set()
            await release.wait()
            return await super().claim(worker_id, **kwargs)

    app = JobLoom(Delayed(), queue_policy=QueuePolicy("round_robin", ["a", "b"]))
    app.register_job("fetch", lambda _: None)
    await app.enqueue("fetch", queue="b")
    running = asyncio.create_task(app.run_once())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await app.shutdown()
    finally:
        release.set()
    assert await running == 0 and probes == ["a"]
