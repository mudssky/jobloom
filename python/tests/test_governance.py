"""C40–C52 on actual authorities, including two independent durable handles."""

import asyncio
import json
from pathlib import Path

import pytest

from jobloom import (
    CachePolicy,
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    ReplayTarget,
    RetentionPolicy,
    current_context,
)
from jobloom.calendar import stamp

from .support import Case, error, http, seed_token

pytestmark = pytest.mark.asyncio
WINDOWS = json.loads(
    (
        Path(__file__).resolve().parents[2] / "spec/v1/conformance/claim-windows.json"
    ).read_text()
)


async def test_C40_queue_and_type_intersection(case: Case):
    app, peer = JobLoom(case.store), case.peer
    await app.pause_queue("bulk")
    await app.pause_job_type("bulk", "fetch")
    pauses = await peer.list_queue_pauses(queue="bulk")
    assert {p.job_type for p in pauses} == {None, "fetch"}
    await app.pause_queue("bulk")
    assert await app.list_queue_pauses() == pauses
    assert (
        await peer.list_queue_pauses(before=(pauses[0].paused_at, pauses[0].id))
        == pauses[1:]
    )
    j = await case.enqueue(queue="bulk")
    k = await case.enqueue("index", queue="bulk")
    other = await case.enqueue(queue="live")
    run = await case.batch([{"item_key": "m"}], queue="bulk")
    await case.store.pause_run(run.id)
    assert await peer.claim("w", queue="bulk") == []
    assert (await peer.claim("w", queue="live"))[0].job.id == other.id
    for _ in range(2):
        assert not (await app.resume_queue("bulk")).paused
    assert await peer.claim("w", queue="bulk", accepted_job_types=["fetch"]) == []
    (only,) = await peer.claim("w", queue="bulk", limit=3)
    assert only.job.id == k.id
    await app.resume_job_type("bulk", "fetch")
    (active,) = await peer.claim("w", queue="bulk", limit=2)
    assert active.job.id == j.id
    await app.pause_queue("bulk")
    await peer.heartbeat(*active.owner)
    assert (await peer.complete(*active.owner)).attempts == 1
    await app.resume_queue("bulk")
    assert await peer.list_queue_pauses() == []
    assert (await peer.get_run(run.id)).control_status == "paused"
    assert (await case.members(run.id))["m"].attempts == 0


async def test_C41_first_pause_claim_serialization(case: Case):
    j, k = await case.enqueue(priority=10), await case.enqueue()
    claims, pause = await asyncio.gather(case.claim(), case.peer.pause_queue("default"))
    assert pause.paused and await case.claim("b") == []
    assert [c.job.id for c in claims] in ([], [j.id])
    assert (await case.store.get_job(j.id)).attempts == len(claims)
    assert (await case.store.get_job(k.id)).attempts == 0
    assert len(await case.store.list_attempts(j.id)) == len(claims)


async def test_C42_bounded_key_progress(case: Case, monkeypatch):
    store, peer = case.store, case.peer
    inspected = 0
    if case.clock:

        class Observed(dict):
            def __getitem__(self, key):
                nonlocal inspected
                inspected += 1
                return super().__getitem__(key)

        store._jobs = Observed(store._jobs)
    elif hasattr(case.database, "pg"):
        from jobloom._sql import jobs

        discover = jobs._candidates

        async def counted(*args, **kwargs):
            nonlocal inspected
            rows = await discover(*args, **kwargs)
            inspected += len(rows)
            return rows

        monkeypatch.setattr(jobs, "_candidates", counted)
    for shape in WINDOWS["shapes"]:
        for window in [*WINDOWS["windows"], {"blocked_count": 1023, "max_calls": 16}]:
            n = window["blocked_count"]
            queue = f"{shape}-{n}"
            await store.set_resource_limit(queue, max_concurrency=1)
            await case.enqueue(queue="holder", concurrency_key=queue)
            (held,) = await store.claim("holder", queue="holder", lease_ms=60000)
            items = [{**WINDOWS["blocked"], "concurrency_key": queue}] * n + [
                WINDOWS["winner"]
            ]
            if shape == "run":
                await case.batch(items, queue=queue)
            else:
                await store.enqueue_batch(
                    [EnqueueRequest("fetch", **item, queue=queue) for item in items]
                )
            for _ in range(window["max_calls"]):
                inspected = 0
                claims = await peer.claim(
                    "w",
                    queue=queue,
                    limit=WINDOWS["limit"],
                    accepted_job_types=["fetch"],
                )
                assert inspected <= WINDOWS["candidate_budget"]
                if claims:
                    break
            (winner,) = claims
            assert winner.job.concurrency_key == "B"
            await peer.complete(*winner.owner)
            await store.complete(*held.owner)
            (high,) = await peer.claim("w", queue=queue)
            assert (high.job.concurrency_key, high.job.attempts) == (queue, 1)
            await peer.complete(*high.owner)


async def test_C43_replacing_pacing_is_not_a_patch(case: Case):
    store = case.store
    for priority in (4, 3, 2, 1):
        await case.enqueue(concurrency_key="A", priority=priority)
    for priority, replacement in [
        (4, {"max_concurrency": 2}),
        (2, {"min_interval_ms": 0}),
    ]:
        await store.set_resource_limit("A", min_interval_ms=60000)
        (first,) = await case.claim("b", limit=4)
        assert first.job.priority == priority
        await case.peer.complete(*first.owner)
        kept = await store.set_resource_limit("A", min_interval_ms=1)
        assert kept.next_allowed_at == first.attempt.started_at + 60000
        assert await case.claim("b") == []
        assert (
            await store.set_resource_limit("A", **replacement)
        ).next_allowed_at is None
        (other,) = await case.claim("b")
        assert other.job.priority == priority - 1
        await case.peer.complete(*other.owner)
        assert (await store.get_resource_limit("A")).next_allowed_at is None


async def test_many_distinct_resources_cannot_hide_ordered_tail(case: Case):
    store = case.store
    await store.set_resource_limit("A", max_concurrency=1)
    await case.enqueue(queue="holder", concurrency_key="A")
    (held,) = await store.claim("holder", queue="holder", lease_ms=60000)
    await store.enqueue_batch(
        [
            *[
                EnqueueRequest("t", priority=10, concurrency_key="A")
                for _ in range(513)
            ],
            EnqueueRequest("t", priority=9, concurrency_key="B"),
            *[EnqueueRequest("t", concurrency_key=f"other{i}") for i in range(200)],
        ]
    )
    for _ in range(9):
        if rows := await case.claim("b"):
            break
    assert [j.job.concurrency_key for j in rows] == ["B"]
    await case.peer.complete(*rows[0].owner)
    await store.complete(*held.owner)
    assert (await case.claim("b"))[0].job.concurrency_key == "A"


async def test_C44_explicit_cooldown_survives_replacement(case: Case):
    store, peer = case.store, case.peer
    with pytest.raises(JobLoomError, match="not_found"):
        await store.cooldown_resource("A", 500)
    await store.set_resource_limit("A", max_concurrency=2)
    for delay in (0, 86_400_001, True, 0.5):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await store.cooldown_resource("A", delay)
    assert (await peer.get_resource_limit("A")).cooldown_until is None
    await store.enqueue_batch(
        [
            EnqueueRequest("fetch", concurrency_key="A", priority=i)
            for i in range(1, 514)
        ]
    )
    winner = await case.enqueue(concurrency_key="B")
    first = await JobLoom(store).cooldown_resource("A", 500)
    assert await peer.cooldown_resource("A", 10) == first
    end = await peer.cooldown_resource("A", 700)
    assert end > first
    assert (
        await store.set_resource_limit("A", min_interval_ms=0)
    ).cooldown_until == end
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await store.delete_resource_limit("A")
    for _ in range(9):
        if rows := await case.claim("b"):
            break
    assert rows[0].job.id == winner.id and await case.claim("b") == []
    await case.until(end)
    await store.set_resource_limit("A", min_interval_ms=60000)
    (high,) = await case.claim()
    assert high.job.priority == 513
    await store.fail_or_retry(*high.owner, retry_at=end + 30000, error_message="429")
    assert (await peer.get_resource_limit("A")).cooldown_until == end
    await case.until(await peer.cooldown_resource("A", 20))
    assert await case.claim() == []
    await peer.delete_resource_limit("A")
    await peer.set_resource_limit("A", max_concurrency=1)
    assert (await case.claim())[0].job.priority == 512


async def test_C45_attempt_deadline_and_rescue_race(case: Case):
    store, peer = case.store, case.peer
    for i, budget in [(3, 2), (2, 1), (1, 1)]:
        await case.enqueue(
            priority=i, execution_timeout_ms=500, max_attempts=budget, cache_key="v1"
        )
    (first,) = await case.claim(lease_ms=300)
    (tie,) = await case.claim(lease_ms=500)
    (short,) = await case.claim(lease_ms=200)
    await peer.heartbeat(*first.owner, lease_ms=30000)
    assert (
        await store.get_job(first.job.id)
    ).locked_until == first.attempt.started_at + 500
    await case.until(short.attempt.execution_deadline)
    results = await asyncio.gather(
        store.heartbeat(*first.owner),
        peer.complete(*first.owner, {"late": True}),
        store.fail_or_retry(*first.owner),
        peer.fail_or_retry(*first.owner, retry_at=case.base + 1000),
        store.rescue_expired_leases(),
        peer.rescue_expired_leases(),
        return_exceptions=True,
    )
    assert all(error(result, "fencing_mismatch") for result in results[:4])
    assert sorted(results[4] + results[5]) == sorted(
        c.job.id for c in (first, tie, short)
    )
    assert await store.rescue_expired_leases() == []
    for claim in (first, tie, short):
        (a,) = await store.list_attempts(claim.job.id)
        assert a.status == "lost"
        assert a.error_code == (
            "lease_expired" if claim is short else "execution_timeout"
        )
        assert (await peer.get_job(claim.job.id)).result_json is None
    assert await case.dlq() == {tie.job.id, short.job.id}
    assert await store.cache_get("v1") is None
    (next_claim,) = await case.claim("b")
    assert (next_claim.job.attempts, next_claim.job.fencing_token) == (2, 2)
    assert next_claim.job.locked_until == next_claim.attempt.started_at + 500


async def test_C46_expiry_without_consumers(case: Case):
    store, peer = case.store, case.peer
    await store.pause_queue("default")
    end = await store.now() + 400
    original = EnqueueRequest(
        "fetch",
        expires_at=end,
        run_at=end - 50,
        submission_id="rec",
        dedup_key="shared",
    )
    j = (await store.enqueue(original)).job
    run = await case.batch([{"item_key": "m", "expires_at": end + 10}])
    await store.pause_run(run.id)
    assert await peer.expire_jobs() == 0
    await case.until(end + 10)
    assert await peer.expire_jobs(1) == 1
    assert (await store.get_job(j.id)).last_error_code == "job_expired"
    assert sum(await asyncio.gather(peer.expire_jobs(1), store.expire_jobs(1))) == 1
    assert await store.expire_jobs() == 0
    assert (await store.enqueue(original)).job.id == j.id
    assert (await case.enqueue(dedup_key="shared")).id != j.id
    member = (await case.members(run.id))["m"]
    assert (member.status, member.attempts, member.last_error_code) == (
        "cancelled",
        0,
        "job_expired",
    )
    ended = await peer.get_run(run.id)
    assert (ended.status, ended.cancelled_items, ended.failed_items) == ("failed", 1, 0)
    assert await store.list_attempts(j.id) == [] and await case.dlq() == set()
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await peer.clone_run(run.id)


async def test_C47_start_expiry_does_not_fence_running_attempts(case: Case):
    store = case.store
    end = await store.now() + 400
    for i in range(5):
        await case.enqueue(
            priority=5 - i,
            expires_at=end,
            execution_timeout_ms=400 if i == 2 else None,
            max_attempts=1 if i == 3 else 2,
        )
    finish, retry, lost, exhausted = await case.claim(limit=4, lease_ms=60000)
    await case.until(lost.attempt.execution_deadline)
    assert await case.claim("b") == []
    await store.heartbeat(*finish.owner)
    failed = await store.fail_or_retry(
        *retry.owner, retry_at=end + 2000, error_code="busy", error_message="busy"
    )
    assert (failed.status, failed.last_error_code) == ("cancelled", "job_expired")
    dead = await store.fail_or_retry(*exhausted.owner, retry_at=end + 2000)
    assert dead.status == "dead"
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await store.retry_dead_job(dead.id)
    assert await store.rescue_expired_leases() == [lost.job.id]
    assert (await store.complete(*finish.owner)).status == "completed"
    assert await store.expire_jobs() == 1
    for claim, state, code in [
        (retry, "failed", "busy"),
        (lost, "lost", "execution_timeout"),
    ]:
        (attempt,) = await store.list_attempts(claim.job.id)
        assert (attempt.status, attempt.error_code) == (state, code)
        assert (await store.get_job(claim.job.id)).status == "cancelled"


async def test_C48_conditional_key_cancel(case: Case):
    app, peer = JobLoom(case.store), case.peer
    binding = ("default", "shared")
    old = await case.enqueue(dedup_key="shared")
    assert await app.get_job_by_dedup_key(*binding) == old
    (claim,) = await case.claim("b")
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await app.cancel_by_dedup_key(*binding, old.id, old.fencing_token)
    await peer.complete(*claim.owner)
    assert await app.get_job_by_dedup_key(*binding) is None
    with pytest.raises(JobLoomError, match="not_found"):
        await app.cancel_by_dedup_key(*binding, old.id, 1)
    fresh = await case.enqueue(dedup_key="shared")
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await app.cancel_by_dedup_key(*binding, old.id, 0)
    assert await app.get_job_by_dedup_key(*binding) == fresh
    cancelled = await app.cancel_by_dedup_key(*binding, fresh.id, 0)
    assert cancelled.status == "cancelled" and cancelled.attempts == 0


async def _die(case: Case, code: str = "remote_busy", *, wide: bool = False, **options):
    job = await case.enqueue(**options)
    if wide:
        await seed_token(case, job.id, 2**53)
    (claim,) = await case.store.claim("actor", queue=job.queue)
    assert claim.job.id == job.id
    return await case.store.fail_or_retry(
        *claim.owner, error_code=code, error_message="PRIVATE"
    )


async def _http(
    app: JobLoom, grant: str, path: str, body=None, status: int = 200, *, writable=True
):
    api = app.asgi(
        writes=writable,
        authorize=lambda _, permission: grant == permission,
        public_labels=["remote_busy"],
    )
    raw = (
        body
        if isinstance(body, bytes)
        else json.dumps(body).encode()
        if body is not None
        else b""
    )
    code, result, _ = await http(
        api, "/api/v1/" + path, method="POST" if body is not None else "GET", body=raw
    )
    assert code == status, (path, result)
    assert "PRIVATE" not in json.dumps(result)
    return result


async def test_C49_dead_preview_filters_before_paging(case: Case):
    app = JobLoom(case.peer)
    row = await _die(case, dedup_key="PRIVATE", payload_json={"PRIVATE": True})
    wide = await _die(case, wide=True)
    await _die(case, code="private_code")
    await _die(case, queue="other")
    await _die(case, job_type="index")
    await case.batch([{"dedup_key": "m"}])
    (member,) = await case.claim()
    await case.store.fail_or_retry(
        *member.owner, error_code="remote_busy", error_message="PRIVATE"
    )
    await case.until(await case.store.now() + 5)
    upper = await _die(case)
    query = (
        "jobs/dead?queue=default&job_type=fetch&error_code=remote_busy&limit=1"
        f"&finished_from={stamp(row.finished_at)}&finished_before={stamp(upper.finished_at)}"
    )
    first = await _http(app, "ops:read", query, writable=False)
    last = await _http(
        app, "ops:read", query + "&cursor=" + first["next_cursor"], writable=False
    )
    assert "next_cursor" not in last
    selected = [*first["jobs"], *last["jobs"]]
    assert [j["id"] for j in selected] == [
        j.id
        for j in sorted((row, wide), key=lambda j: (j.finished_at, j.id), reverse=True)
    ]
    assert all(
        set(j)
        == {
            "id",
            "queue",
            "job_type",
            "finished_at",
            "last_error_code",
            "fencing_token",
        }
        for j in selected
    )
    assert {j["fencing_token"] for j in selected} == {"1", "9007199254740993"}
    all_rows = await _http(app, "ops:read", "jobs/dead")
    assert len(all_rows["jobs"]) == 6
    assert "private_code" not in str(all_rows) and member.job.id not in str(all_rows)
    for bad in (
        "error_code=private_code",
        "limit=101",
        "finished_from=invalid",
        "queue=q&queue=r",
        f"finished_from={stamp(row.finished_at)}&finished_before={stamp(row.finished_at)}",
    ):
        await _http(app, "ops:read", "jobs/dead?" + bad, status=400)


async def test_C50_confirmed_replay_rechecks_each_death(case: Case, monkeypatch):
    store, app = case.store, JobLoom(case.peer)
    gone = await _die(case)
    await case.until(gone.finished_at + 15)
    changed = await _die(case)
    good = await _die(case, wide=True)
    taken = await _die(case, dedup_key="shared")
    ids = [changed.id, good.id, taken.id, gone.id]
    page = await _http(app, "ops:read", "jobs/dead")
    proofs = {j["id"]: j["fencing_token"] for j in page["jobs"]}
    await store.retry_dead_job(changed.id)
    (again,) = await case.claim()
    await store.fail_or_retry(*again.owner, error_message="again")
    fresh = await case.enqueue(dedup_key="shared")
    age = await store.now() - gone.finished_at
    assert (await store.cleanup(RetentionPolicy(dead_ms=age))).jobs == 1
    starts = []
    guarded = case.peer.retry_dead_job

    async def record(job_id, *, expected_fencing_token):
        starts.append(asyncio.get_running_loop().time())
        return await guarded(job_id, expected_fencing_token=expected_fencing_token)

    monkeypatch.setattr(case.peer, "retry_dead_job", record)
    targets = [{"id": key, "fencing_token": proofs[key]} for key in ids]
    reply = await _http(
        app, "ops:replay", "jobs/replay", {"targets": targets, "max_per_second": 10}
    )
    assert [item["id"] for item in reply["results"]] == ids
    assert [
        item["error"]["code"] if not item["ok"] else "requeued"
        for item in reply["results"]
    ] == [
        "invalid_state_transition",
        "requeued",
        "already_exists",
        "not_found",
    ]
    assert len(starts) == 4 and all(
        b - a >= 0.099 for a, b in zip(starts, starts[1:], strict=False)
    )
    assert (await store.get_job(changed.id)).fencing_token == 2
    pending = await store.get_job(good.id)
    assert (pending.status, pending.attempts, pending.fencing_token) == (
        "pending",
        0,
        2**53 + 1,
    )
    assert (await store.get_job(taken.id)).status == "dead"
    assert (await store.get_job(fresh.id)).status == "pending"


async def test_C51_independent_grants_and_atomic_validation(case: Case):
    app = JobLoom(case.store)
    row = await _die(case)
    actions = {
        "queues/pause": "ops:control",
        "queues/resume": "ops:control",
        "jobs/replay": "ops:replay",
        "maintenance/expire": "ops:maintenance",
    }
    for grant in {"ops:read", *actions.values()}:
        for path, required in actions.items():
            if grant != required:
                await _http(app, grant, path, b"not-json", 403)
        if grant != "ops:read":
            await _http(app, grant, "jobs/dead", status=403)
    body = {"queue": "bulk", "job_type": "fetch"}
    await _http(app, "ops:control", "queues/pause", body, 403, writable=False)
    assert await _http(app, "ops:control", "queues/pause", body) == {
        **body,
        "paused": True,
    }
    assert (
        len((await _http(app, "ops:read", "queues/pauses?queue=bulk"))["pauses"]) == 1
    )
    assert await _http(app, "ops:control", "queues/resume", body) == {
        **body,
        "paused": False,
    }
    for invalid in (
        {"queue": "q", "job_type": None},
        b'{"queue":"q","queue":"dup"}',
        {"queue": "q", "type": "t"},
    ):
        await _http(app, "ops:control", "queues/pause", invalid, 400)
    await _http(app, "ops:control", "queues/pause?bad=1", body, 400)
    await _http(app, "ops:maintenance", "maintenance/expire", {"limit": 65}, 400)
    assert await _http(app, "ops:maintenance", "maintenance/expire", {}) == {
        "expired": 0
    }
    valid = {"id": row.id, "fencing_token": "1"}
    for invalid in (
        {"queue": "bulk"},
        {"targets": [valid], "max_per_second": 0},
        {"targets": [valid, {**valid, "fencing_token": "2"}]},
        {"targets": [valid], "unknown": None},
        *(
            {"targets": [valid, {"id": "other", "fencing_token": token}]}
            for token in (1, "01", None, "9223372036854775808")
        ),
    ):
        await _http(app, "ops:replay", "jobs/replay", invalid, 400)
    assert (
        await case.peer.get_job(row.id)
    ).status == "dead" and await app.list_queue_pauses() == []


async def test_C52_maintenance_term_and_worker_retention(case: Case):
    a, b = case.store, case.peer
    sched = await a.try_acquire("scheduler", "scheduler", 10000)
    old = await a.try_acquire("maintenance", "a", 500)
    graceful = await a.upsert_worker("graceful", ttl_ms=10000)
    vanished = await a.upsert_worker("vanished", ttl_ms=100)
    replaced = await a.upsert_worker("replaced", ttl_ms=50)
    await a.deregister_worker(graceful.worker_id)
    await case.until(vanished.expires_at + 1)
    assert (await a.cleanup(guard=old)).workers == 0
    assert (await a.cleanup(RetentionPolicy(workers_ms=10000), guard=old)).workers == 0
    await case.until(old.expires_at)
    current = await b.try_acquire("maintenance", "b", 10000)
    assert current.generation > old.generation
    restart = await b.upsert_worker(
        "replaced",
        queues=["bulk"],
        job_types=["fetch"],
        concurrency=2,
        metadata_json={"lang": "en"},
    )
    assert restart.started_at == replaced.started_at
    policy = RetentionPolicy(workers_ms=20, limit=1)
    for proof in (None, old, sched):
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await a.cleanup(policy, guard=proof)
    assert [(await b.cleanup(policy, guard=current)).workers for _ in range(3)] == [
        1,
        1,
        0,
    ]
    with pytest.raises(JobLoomError, match="not_found"):
        await a.heartbeat_worker("vanished")
    same = await b.heartbeat_worker("replaced")
    assert (same.queues, same.job_types, same.concurrency, same.metadata_json) == (
        ["bulk"],
        ["fetch"],
        2,
        {"lang": "en"},
    )
    clear = await b.heartbeat_worker(
        "replaced", queues=[], job_types=[], metadata_json=None
    )
    assert (clear.queues, clear.job_types, clear.metadata_json) == ([], [], None)
    race = await a.upsert_worker("race", ttl_ms=1)
    await case.until(race.expires_at + 20)
    result, refreshed = await asyncio.gather(
        b.cleanup(policy, guard=current), a.upsert_worker("race", ttl_ms=60000)
    )
    assert result.workers in (0, 1)
    assert (await b.cleanup(policy, guard=current)).workers == 0
    assert await a.list_workers(status="online") == [refreshed, clear]
    assert await b.release(current) and await a.release(sched)


async def test_atomic_admission_expired_retry_and_clone_bounds(case: Case):
    store = case.store
    valid = EnqueueRequest("t", execution_timeout_ms=10)
    for bad in (
        {"execution_timeout_ms": 0},
        {"execution_timeout_ms": True},
        {"execution_timeout_ms": 1.5},
        {"execution_timeout_ms": 86400001},
        {"expires_at": case.base},
        {"run_at": case.base + 5000, "expires_at": case.base + 5000},
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await store.enqueue_batch([valid, EnqueueRequest("t", **bad)])
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await case.batch([{}, {"expires_at": case.base}])
    assert await store.list_jobs() == [] and await store.list_runs() == []
    end = await store.now() + 400
    run = await case.batch([{"execution_timeout_ms": 10000, "expires_at": end}])
    clone = await store.clone_run(run.id)
    (cloned,) = await store.list_jobs(run_id=clone.id)
    assert (cloned.execution_timeout_ms, cloned.expires_at) == (10000, end)
    await store.cancel_run(clone.id)
    (member,) = await case.claim()
    await store.fail_or_retry(*member.owner, error_message="error")
    await case.enqueue(execution_timeout_ms=3000, expires_at=end, dedup_key="key")
    promoted = await store.enqueue(
        EnqueueRequest("fetch", priority=2, execution_timeout_ms=1, dedup_key="key")
    )
    assert promoted.priority_bumped and promoted.job.execution_timeout_ms == 3000
    assert promoted.job.expires_at == end
    (pending,) = await case.claim()
    await store.fail_or_retry(*pending.owner, retry_at=end + 1000)
    await case.until(end)
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await store.rerun_failed(run.id)
    assert await store.expire_jobs() == 1
    assert (await store.get_job(pending.job.id)).last_error_code == "job_expired"


async def test_timeout_signals_slow_handler_and_never_publishes_late_results():
    store = MemoryBackend()
    app = JobLoom(store, lease_ms=30000)
    observed = asyncio.Event()
    release = asyncio.Event()

    @app.task(cache=CachePolicy(enabled=True, ttl_seconds=60, coalesce=True))
    async def slow(job):
        ctx = current_context()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            assert ctx.cancelled.is_set() and ctx.cancel_event.is_set()
            observed.set()
            await release.wait()
            return {"too_late": True}

    row = await app.enqueue(
        "slow", execution_timeout_ms=60, max_attempts=1, cache_key="v1"
    )
    try:
        with pytest.raises(JobLoomError, match="fencing_mismatch"):
            await asyncio.wait_for(app.run_once(), 1)
        await asyncio.wait_for(observed.wait(), 1)
        assert await store.rescue_expired_leases() == [row.job.id]
        assert await store.rescue_expired_leases() == []
    finally:
        release.set()
        await app.shutdown()
    assert not app._executor._cancelled and not app._executor._fills
    assert await store.cache_get("v1") is None
    job = await store.get_job(row.job.id)
    assert (job.status, job.attempts, job.last_error_code) == (
        "dead",
        1,
        "execution_timeout",
    )


async def test_memory_renewal_reindexes_without_starving_rescue():
    now = 100
    store = MemoryBackend(clock=lambda: now)
    await store.enqueue_batch([EnqueueRequest("t") for _ in range(258)])
    claims = await store.claim("w", limit=258, lease_ms=10)
    await store.heartbeat(*claims[0].owner, lease_ms=1000)
    now += 10
    assert len(await store.rescue_expired_leases()) == 256
    assert len(await store.rescue_expired_leases()) == 1
    assert not await store.rescue_expired_leases()
    assert (await store.complete(*claims[0].owner)).status == "completed"


async def test_maintenance_stays_opt_in_on_all_stores(case: Case):
    policy = RetentionPolicy(workers_ms=1)
    w = await case.store.upsert_worker("w", ttl_ms=1)
    await case.until(w.expires_at + 2)
    app = JobLoom(case.store, scheduler_only=True)
    await app._reconcile()
    assert len(await case.store.list_workers(status="offline")) == 1
    if case.database is not None:
        async with await case.database.open(read_only=True) as reader:
            with pytest.raises(JobLoomError, match="forbidden"):
                JobLoom(reader, maintenance_policy=policy, maintenance_interval_ms=1)
            with pytest.raises(JobLoomError, match="forbidden"):
                await JobLoom(reader).start()
            assert not await reader.list_queue_pauses()
            assert not await reader.preview_dead_jobs()
    maintenance = JobLoom(
        case.store,
        scheduler_only=True,
        maintenance_policy=policy,
        maintenance_interval_ms=50,
    )
    task = asyncio.create_task(maintenance.start())

    async def removed():
        while await case.peer.list_workers():
            await asyncio.sleep(0.01)

    try:
        await asyncio.wait_for(removed(), 4)
    finally:
        await maintenance.shutdown()
        await task
    assert not maintenance._background
    new = await case.peer.try_acquire("maintenance", "next", 1000)
    assert new is not None and await case.peer.release(new)


async def test_automatic_expiry_without_registry_and_maintenance_loss():
    class Maintenance(MemoryBackend):
        def __init__(self):
            super().__init__()
            self.terms = []
            self.replaced = asyncio.Event()

        async def cleanup(self, policy, *, guard):
            assert guard.lock_name == "maintenance" and not self.terms
            self.terms.append(guard)
            assert await self.release(guard)
            self.other = await self.try_acquire("maintenance", "other", 10000)
            self.replaced.set()
            return await super().cleanup(policy, guard=guard)

    store = Maintenance()
    policy = RetentionPolicy(workers_ms=1)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        JobLoom(store, maintenance_policy=policy)
    await store.pause_queue("default")
    row = await store.enqueue(
        EnqueueRequest("missing", expires_at=await store.now() + 100)
    )
    await store.upsert_worker("vanished", ttl_ms=1)
    app = JobLoom(
        store,
        scheduler_only=True,
        maintenance_policy=policy,
        maintenance_interval_ms=20,
        rescue_interval_ms=20,
    )
    task = asyncio.create_task(app.start())

    async def recovered():
        await store.replaced.wait()
        while (await store.get_job(row.job.id)).status != "cancelled":
            await asyncio.sleep(0.01)

    try:
        await asyncio.wait_for(recovered(), 2)
    finally:
        await app.shutdown()
        await task
    assert (
        not app._background and not store.other.lost.is_set() and len(store.terms) == 1
    )
    assert (await store.list_workers())[0].worker_id == "vanished"
    assert (await MemoryBackend.cleanup(store, policy, guard=store.other)).workers == 1
    assert await store.release(store.other)
    assert await store.list_attempts(row.job.id) == []


async def test_guarded_replay_stops_on_cancellation_and_rejects_duplicate_ids():
    store = MemoryBackend()
    targets = [ReplayTarget(str(i), 1) for i in range(3)]
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await store.replay_dead_jobs([targets[0], ReplayTarget("0", 2)])
    started = []
    first = asyncio.Event()

    async def start(job_id, *, expected_fencing_token):
        started.append(job_id)
        first.set()
        raise JobLoomError("outcome_unknown")

    store.retry_dead_job = start
    task = asyncio.create_task(store.replay_dead_jobs(targets, max_per_second=1))
    await asyncio.wait_for(first.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert started == ["0"]


async def test_mixed_closed_gates_and_fresh_priority(case: Case):
    store, peer = case.store, case.peer
    mixed = WINDOWS["mixed"]
    for key in mixed["keys"]:
        await store.set_resource_limit(key, max_concurrency=1)
        await store.cooldown_resource(key, 60000)
    for n in mixed["per_key"]:
        for shape in WINDOWS["shapes"]:
            queue = f"{shape}-{n}"
            items = [
                {
                    "concurrency_key": key,
                    "priority": (n - i) * 2 - index if shape == "run" else 40 - index,
                }
                for i in range(n)
                for index, key in enumerate(mixed["keys"])
            ]
            items += [{"concurrency_key": mixed["winner"], "priority": 0}]
            if shape == "run":
                await case.batch(items, queue=queue)
            else:
                await store.enqueue_batch(
                    [EnqueueRequest("fetch", queue=queue, **v) for v in items]
                )
            for _ in range(mixed["max_calls"]):
                if winners := await peer.claim("w", queue=queue):
                    break
            assert [c.job.concurrency_key for c in winners] == [mixed["winner"]]
            await peer.complete(*winners[0].owner)

    # A previously paused job becomes eligible behind the same first 128
    # rows. A cached priority cursor must never skip it on the next pass.
    spec = WINDOWS["reopen"]
    head, urgent, tail, low = spec["priorities"]
    await store.pause_job_type("default", "urgent")
    await store.enqueue_batch(
        [
            *[
                EnqueueRequest("fetch", priority=head, concurrency_key="A")
                for _ in range(spec["head"])
            ],
            *[
                EnqueueRequest("fetch", priority=tail, concurrency_key="A")
                for _ in range(spec["tail"])
            ],
            EnqueueRequest("urgent", priority=urgent, concurrency_key="X"),
            EnqueueRequest("fetch", priority=low),
            *[
                EnqueueRequest("fetch", concurrency_key=f"other{i}")
                for i in range(spec["other_keys"])
            ],
        ]
    )
    if before := await peer.claim("w"):
        assert before[0].job.priority == low
        await peer.complete(*before[0].owner)
        await case.enqueue(priority=low)
    await store.resume_job_type("default", "urgent")
    for _ in range(mixed["max_calls"]):
        if claims := await peer.claim("w"):
            break
    assert [c.job.priority for c in claims] == [urgent]


async def test_asgi_disconnect_stops_replay_between_writes(case: Case, monkeypatch):
    rows = [await _die(case) for _ in range(3)]
    app = JobLoom(case.peer).asgi(
        writes=True, authorize=lambda _, grant: grant == "ops:replay"
    )
    body = json.dumps(
        {
            "targets": [
                {"id": row.id, "fencing_token": str(row.fencing_token)} for row in rows
            ],
            "max_per_second": 1,
        }
    ).encode()
    incoming = asyncio.Queue()
    incoming.put_nowait({"type": "http.request", "body": body})
    retry = case.peer.retry_dead_job

    async def in_flight(job_id, *, expected_fencing_token):
        assert job_id == rows[0].id
        incoming.put_nowait({"type": "http.disconnect"})
        await asyncio.sleep(0)
        return await retry(job_id, expected_fencing_token=expected_fencing_token)

    monkeypatch.setattr(case.peer, "retry_dead_job", in_flight)
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/api/v1/jobs/replay",
        "headers": [],
    }
    sent = asyncio.Queue()
    await asyncio.wait_for(app(scope, incoming.get, sent.put), 2)
    assert incoming.empty() and sent.empty()
    assert [(await case.store.get_job(row.id)).status for row in rows] == [
        "pending",
        "dead",
        "dead",
    ]
