"""C77–C86: actual handler invocations and two actors on each authority."""

import asyncio
import json
import secrets
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pytest

from jobloom import (
    ASGIApp,
    JobLoom,
    JobLoomError,
    JobStep,
    JobSteps,
    RetentionPolicy,
    RetryAfterError,
    bearer_auth,
    current_context,
)
from jobloom.calendar import stamp

from .redis_support import RedisDatabase
from .sql_support import scalar
from .support import Case, error, http, seed_token

pytestmark = pytest.mark.asyncio
FIXTURE = json.loads(
    (Path(__file__).parents[2] / "spec/v1/conformance/steps.json").read_text()
)
INVALID = "invalid_state_transition"
STALE = "fencing_mismatch"
KEY = "parse@v1"


def unexpected():
    pytest.fail("a committed, fenced or invalid step must not run the callback")


async def test_C77_handler_retry_null_and_version(case: Case):
    effects = []
    actor = threading.get_ident()

    async def handle(job):
        ctx = current_context()
        number = ctx.attempt.attempt_no
        # Neither public snapshot controls the bound storage proof.
        job.id = ctx.job.id = "different"
        ctx.attempt.id = "wrong"
        ctx.attempt.fencing_token = 123

        def work():
            assert threading.get_ident() != actor and current_context() is ctx
            effects.append(number)

        assert await ctx.step(KEY, work, label="parse") is None
        assert await ctx.step(KEY, unexpected, label="different") is None
        if number == 1:
            raise RetryAfterError(0)
        first = (await case.peer.list_job_steps(original.id)).steps[0]
        await case.until(await case.store.now() + 2)
        assert await ctx.step(KEY, unexpected) is None
        assert (await case.store.list_job_steps(original.id)).steps[0] == first
        result = await ctx.step("parse@v2", lambda: FIXTURE["handoff"]["value"].copy())
        result["items"].clear()
        return await ctx.step("parse@v2", unexpected)

    original = await case.enqueue(max_attempts=2)
    for index, backend in enumerate((case.store, case.peer)):
        app = JobLoom(backend)
        app.register_job("fetch", handle)
        assert await app.run_once() == 1
        job = await backend.get_job(original.id)
        assert job.status == ("retry_wait", "completed")[index]
    assert effects == [1] and job.result_json == FIXTURE["handoff"]["value"]
    one, two = (await app.list_job_steps(original.id)).steps
    assert (
        one.ordinal,
        one.size_bytes,
        one.label,
        one.committed_attempt,
        one.reused_attempt,
    ) == (1, 4, "parse", 1, 2)
    assert one.reused_at is not None
    assert (two.ordinal, two.committed_attempt, two.reused_at) == (2, 2, None)


async def corrupt(case, job, key):
    """An otherwise valid stored record with a non-portable JSON number."""
    db = case.database
    if db is None:
        _, metadata = case.store._steps[job][key]
        case.store._steps[job][key] = "1e2", metadata
    elif isinstance(db, RedisDatabase):
        async with db.native() as client:
            table = db.prefix + ":v1/steps:" + job
            row = json.loads(await client.hget(table, key))
            row["result_json"] = "1e2"
            assert await client.hset(table, key, json.dumps(row)) == 0
    else:
        async with db.native() as conn:
            sql = f"UPDATE {db.table('job_steps')} SET result_json='1e2' WHERE job_id=? AND step_key=?"
            cur = await conn.execute(
                sql.replace("?", "%s") if db.pg else sql, (job, key)
            )
            assert cur.rowcount == 1
            await cur.close()


async def test_C78_portable_values_and_corrupt_hit(case: Case):
    app = JobLoom(case.store)
    fixture = FIXTURE

    @app.task("fetch")
    async def handle(job):
        ctx = current_context()
        proof = job.id, ctx.attempt.id, job.fencing_token
        for key in fixture["invalid_keys"]:
            with pytest.raises(JobLoomError, match="invalid_argument"):
                await ctx.step(key, unexpected)
        for label in (
            "",
            KEY,
            "a" * 65,
            " leading",
            "trailing\u00a0",
            "\x00",
            "\ud800",
        ):
            with pytest.raises(JobLoomError, match="invalid_argument"):
                await ctx.step(KEY, unexpected, label=label)
        for text in [*fixture["invalid_json"], '\ufeff"bom"', '{"\udfff":0}']:
            with pytest.raises(JobLoomError, match="invalid_argument"):
                await case.peer.commit_step(*proof, KEY, text)
        cycle = []
        cycle.append(cycle)
        limit = "界" * 1364 + "aa"
        for value in (
            cycle,
            1.5,
            float("nan"),
            2**53,
            (1,),
            {1: 2},
            object(),
            lambda: 1,
            "\ud800",
            limit + "X",
            json.loads("[" * 17 + "1" + "]" * 17),
        ):
            with pytest.raises(JobLoomError, match="invalid_argument"):
                await ctx.step(KEY, lambda v=value: v)
        assert await case.peer.load_step(*proof, KEY) is None
        assert not (await app.list_job_steps(job.id)).steps
        for key in fixture["valid_keys"]:
            assert await ctx.step(key, lambda: 123) == 123
        for index, raw in enumerate(fixture["valid_json"]):
            key = f"value{index}@v1"
            await case.peer.commit_step(*proof, key, raw)
            assert await case.store.load_step(*proof, key) == raw
            assert await ctx.step(key, unexpected) == json.loads(raw)
        assert await ctx.step("limit@v1", lambda: limit, label="🌱" * 64) == limit
        assert (await app.list_job_steps(job.id)).steps[-1].size_bytes == 4096
        nested = json.loads("[" * 16 + "1" + "]" * 16)
        assert await ctx.step("nested@v1", lambda: nested) == nested
        await corrupt(case, job.id, fixture["valid_keys"][0])
        with pytest.raises(JobLoomError, match=INVALID):
            await ctx.step(fixture["valid_keys"][0], unexpected)
        return "ok"

    job = await case.enqueue()
    assert await app.run_once() == 1
    assert (await case.peer.get_job(job.id)).result_json == "ok"


async def test_C79_takeover_no_late_writes(case: Case):
    store, peer = case.store, case.peer
    job = await case.enqueue(max_attempts=3)
    (old,) = await case.claim(lease_ms=120)
    await store.commit_step(*old.owner, KEY, "1")
    for wrong in ((job.id, "wrong", 1), (job.id, old.attempt.id, 2)):
        with pytest.raises(JobLoomError, match=STALE):
            await peer.load_step(*wrong, KEY)
    await case.until(old.job.locked_until)
    with pytest.raises(JobLoomError, match=STALE):
        await peer.load_step(*old.owner, KEY)
    with pytest.raises(JobLoomError, match=STALE):
        await store.commit_step(*old.owner, KEY, "1")
    assert await peer.rescue_expired_leases() == [job.id]
    (fresh,) = await case.claim("b")
    with pytest.raises(JobLoomError, match=STALE):
        await store.commit_step(*old.owner, "late@v1", "2")
    assert await peer.load_step(*fresh.owner, KEY) == "1"
    assert await store.get_job(job.id) == fresh.job
    (only,) = (await store.list_job_steps(job.id)).steps
    assert only.reused_attempt == 2
    await peer.complete(*fresh.owner)


async def race(case, claim, first, second):
    replies = await asyncio.gather(
        case.store.commit_step(*claim.owner, first, "1"),
        case.peer.commit_step(*claim.owner, second, "2"),
        return_exceptions=True,
    )
    assert replies.count(None) == 1 and sum(error(e, INVALID) for e in replies) == 1
    return str(replies.index(None) + 1)


async def test_C80_last_count_slot_and_last_byte(case: Case):
    for values in (
        ["1"] * 31,
        ['"' + "界" * 1364 + 'aa"'] * 3 + ['"' + "b" * 4093 + '"'],
    ):
        job = await case.enqueue()
        (claim,) = await case.claim(lease_ms=30000)
        for i, text in enumerate(values):
            await case.store.commit_step(*claim.owner, f"s{i}@v1", text)
        winner = await race(case, claim, "left@v1", "right@v1")
        for i, key in enumerate(("left@v1", "right@v1"), 1):
            assert await case.peer.load_step(*claim.owner, key) == (
                winner if str(i) == winner else None
            )
        history = await case.peer.list_job_steps(job.id)
        assert [row.ordinal for row in history.steps] == list(range(1, len(values) + 2))
        assert [row.size_bytes for row in history.steps] == [
            len(raw.encode()) for raw in values
        ] + [1]
        await case.peer.commit_step(*claim.owner, "s0@v1", values[0])
        assert await case.store.get_job(job.id) == claim.job
        await case.peer.complete(*claim.owner)


async def test_C80_propagated_commit_rejection_is_permanent(case: Case):
    app = JobLoom(case.store)
    calls = []

    @app.task("fetch")
    async def handle(job):
        ctx = current_context()
        count = job.payload_json

        async def work():
            calls.append(job.id)
            if not count:
                raise JobLoomError(INVALID)  # same code, business failure
            return "x" * 4094 if count == 4 else 1

        for i in range(count + 1):
            await ctx.step(f"s{i}@v1", work)

    for count in (32, 4, 0):
        job = await case.enqueue(max_attempts=3, payload_json=count)
        assert await app.run_once() == 1
        settled = await case.peer.get_job(job.id)
        assert settled.attempts == 1 and calls.count(job.id) == count + 1
        assert len((await case.peer.list_job_steps(job.id)).steps) == count
        if count:
            assert settled.status == "dead" and settled.last_error_code == INVALID
        else:
            assert settled.status == "retry_wait"


async def test_C81_key_guard_cancellation_and_conflicts(case: Case):
    job = await case.enqueue()
    (claim,) = await case.claim(lease_ms=30000)
    winner = await race(case, claim, KEY, KEY)
    await case.store.commit_step(*claim.owner, KEY, winner)
    for text, label in ((winner, "other"), (winner + " ", None)):
        with pytest.raises(JobLoomError, match=INVALID):
            await case.peer.commit_step(*claim.owner, KEY, text, label=label)
    assert len((await case.store.list_job_steps(job.id)).steps) == 1
    await case.peer.complete(*claim.owner)
    app = JobLoom(case.store)

    @app.task("fetch")
    async def handle(_):
        ctx = current_context()
        started = asyncio.Event()

        async def wait():
            started.set()
            await asyncio.Event().wait()

        blocked = asyncio.create_task(ctx.step(KEY, wait))
        await started.wait()
        try:
            with pytest.raises(JobLoomError, match=INVALID):
                await ctx.step(KEY, unexpected)
            assert await ctx.step("independent@v1", lambda: True) is True
        finally:
            blocked.cancel()
            with pytest.raises(asyncio.CancelledError):
                await blocked

        async def recurse():
            return await ctx.step(KEY, unexpected)

        with pytest.raises(JobLoomError, match=INVALID):
            await ctx.step(KEY, recurse)
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await ctx.step(KEY, recurse())
        return await ctx.step(KEY, lambda: 7)

    target = await case.enqueue()
    assert await asyncio.wait_for(app.run_once(), 5) == 1
    assert (await case.peer.get_job(target.id)).result_json == 7
    assert len((await app.list_job_steps(target.id)).steps) == 2


async def test_C82_replay_preserves_clone_and_rerun_isolate(case: Case):
    run = await case.batch([{"item_key": "x"}], max_attempts=1)
    (old,) = await case.claim()
    await case.store.commit_step(*old.owner, KEY, "true")
    await case.peer.fail_or_retry(*old.owner, error_message="failed")
    assert (await case.store.get_run(run.id)).status == "failed"
    for copy in (
        await case.peer.clone_run(run.id),
        await case.store.rerun_failed(run.id),
    ):
        (member,) = await case.store.list_jobs(run_id=copy.id)
        assert member.id != old.job.id
        assert await case.peer.list_job_steps(member.id) == JobSteps(
            member.id, True, []
        )
        await case.store.cancel_run(copy.id)
    await case.store.retry_dead_job(old.job.id)
    app = JobLoom(case.peer)

    @app.task("fetch")
    async def resume(job):
        assert job.id == old.job.id and job.attempts == 1
        return await current_context().step(KEY, unexpected)

    assert await app.run_once() == 1
    assert (await case.store.get_job(old.job.id)).result_json is True
    (step,) = (await app.list_job_steps(old.job.id)).steps
    assert step.committed_attempt == 1 and step.reused_attempt == 2


async def assert_no_orphans(case, jobs):
    for job_id in jobs:
        assert await case.peer.list_job_steps(job_id) == JobSteps(job_id, False, [])
    db = case.database
    if db is None:
        assert not case.store._steps
    elif isinstance(db, RedisDatabase):
        async with db.native() as client:
            assert (
                await client.exists(*(db.prefix + ":v1/steps:" + key for key in jobs))
                == 0
            )
    else:
        async with db.native() as conn:
            assert (
                await scalar(conn, f"SELECT count(*) FROM {db.table('job_steps')}") == 0
            )


async def test_C83_cleanup_races_replay_without_orphans(case: Case):
    policy = RetentionPolicy(jobs_ms=1, dead_ms=1)
    store, peer = case.store, case.peer
    job = await case.enqueue()
    (old,) = await case.claim()
    await store.commit_step(*old.owner, KEY, "null")
    await store.fail_or_retry(*old.owner, error_message="failed")
    await case.until(await store.now() + 2)
    cleanup, replay = await asyncio.gather(
        store.cleanup(policy),
        peer.retry_dead_job(job.id),
        return_exceptions=True,
    )
    if cleanup.jobs:
        assert error(replay, "not_found")
    else:
        assert (
            replay.id == job.id and len((await peer.list_job_steps(job.id)).steps) == 1
        )
        await store.cancel_job(job.id)
        await case.until(await store.now() + 2)
        assert (await store.cleanup(policy)).jobs == 1
    await assert_no_orphans(case, [job.id])
    with pytest.raises(JobLoomError, match="not_found"):
        await peer.commit_step(*old.owner, KEY, "null")

    await case.batch([{"item_key": "first"}, {"item_key": "second"}], run_concurrency=2)
    first, second = await case.claim(limit=2, lease_ms=30000)
    for item in (first, second):
        await store.commit_step(*item.owner, KEY, "1")
    await store.complete(*first.owner)
    await case.until(await store.now() + 2)
    assert not (await peer.cleanup(policy)).jobs
    assert (await store.list_job_steps(first.job.id)).steps
    await peer.complete(*second.owner)
    await case.until(await store.now() + 2)
    cleaned = await store.cleanup(policy)
    assert (cleaned.jobs, cleaned.runs) == (2, 1)
    await assert_no_orphans(case, [first.job.id, second.job.id])


async def test_C84_read_only_timeline_permissions_and_privacy(case: Case):
    store = case.store
    job = await case.enqueue(payload_json={"PRIVATE_INPUT": 1})
    path = "/api/v1/jobs/" + job.id + "/steps"
    secret = secrets.token_urlsafe()

    def service(reader, grant="read"):
        return ASGIApp(
            reader,
            authorize=bearer_auth(secret, ["ops:" + grant]),
            public_labels=["parse"],
        )

    async def read(reader, route=path):
        status, body, _ = await http(service(reader), route, token=secret)
        assert status == 200 and "PRIVATE" not in json.dumps(body)
        return body

    assert (await http(service(store), path))[0] == 401
    assert (await http(service(store, "control"), path + "?limit=1", token=secret))[
        0
    ] == 403
    assert (await http(service(store), path + "?limit=1", token=secret))[0] == 400
    assert (await http(service(store), path, method="POST", token=secret))[0] == 404
    assert (await http(service(object()), path, token=secret))[0] == 404
    assert await read(store) == {"job_id": job.id, "present": True, "steps": []}
    assert await read(store, "/api/v1/jobs/gone/steps") == {
        "job_id": "gone",
        "present": False,
        "steps": [],
    }
    await seed_token(case, job.id, 2**53)
    (a,) = await case.claim(lease_ms=30000)
    await store.commit_step(*a.owner, "PRIVATE@v1", '"PRIVATE_OUTPUT"', label="parse")
    await store.commit_step(*a.owner, "PRIVATE@v2", "0", label="PRIVATE_LABEL")
    await store.fail_or_retry(
        *a.owner, error_message="PRIVATE", retry_at=await store.now()
    )
    (b,) = await case.claim("b", lease_ms=30000)
    assert await case.peer.load_step(*b.owner, "PRIVATE@v1") == '"PRIVATE_OUTPUT"'
    await case.peer.complete(*b.owner)
    one, two = (await store.list_job_steps(job.id)).steps
    expected = {
        "job_id": job.id,
        "present": True,
        "steps": [
            dict(
                ordinal=1,
                label="parse",
                size_bytes=16,
                committed_attempt="9007199254740993",
                committed_at=stamp(one.committed_at),
                reused_attempt="9007199254740994",
                reused_at=stamp(one.reused_at),
            ),
            dict(
                ordinal=2,
                label=None,
                size_bytes=1,
                committed_attempt="9007199254740993",
                committed_at=stamp(two.committed_at),
                reused_attempt=None,
                reused_at=None,
            ),
        ],
    }
    assert await read(case.peer) == expected
    if case.database:
        async with await case.database.open(read_only=True) as reader:
            assert await read(reader) == expected
            for op in (
                reader.load_step(*b.owner, KEY),
                reader.commit_step(*b.owner, KEY, "0"),
            ):
                with pytest.raises(JobLoomError, match="forbidden"):
                    await op


async def test_projection_rejects_cross_job_and_inconsistent_snapshots():
    row = JobStep(1, 1, 1, 0)

    class BadReader:
        async def list_job_steps(self, _):
            return self.data

    reader = BadReader()
    for history in (
        JobSteps("wrong", True, []),
        JobSteps("j", False, [row]),
        JobSteps("j", True, [replace(row, reused_at=0)]),
        JobSteps("j", True, [replace(row, reused_at=0, reused_attempt=1)]),
        JobSteps("j", True, [replace(row, ordinal=2)]),
        JobSteps(
            "j", True, [replace(row, ordinal=i, size_bytes=4096) for i in range(1, 6)]
        ),
    ):
        reader.data = history
        status, body, _ = await http(ASGIApp(reader), "/api/v1/jobs/j/steps")
        assert status >= 400 and "steps" not in body


async def test_C85_plain_no_step_io_missing_capability_fails_closed(
    case: Case, monkeypatch
):
    store = case.store
    calls = []

    async def unavailable(*args, **kwargs):
        calls.append(args)
        raise JobLoomError("backend_unavailable")

    monkeypatch.setattr(store, "load_step", unavailable)
    monkeypatch.setattr(store, "commit_step", unavailable)
    monkeypatch.setattr(store, "list_job_steps", unavailable)
    app = JobLoom(store)
    app.register_job("plain", lambda _: "plain")
    job = await case.enqueue("plain")
    assert await app.run_once() == 1
    assert (await store.get_job(job.id)).status == "completed" and not calls
    if case.clock:
        assert job.id not in store._steps

    @app.task("fetch")
    async def handle(_):
        with pytest.raises(JobLoomError, match="backend_unavailable"):
            await current_context().step(KEY, unexpected)
        return "unavailable"

    for missing in ("commit_step", "load_step", None):
        with monkeypatch.context() as patch:
            if missing:
                patch.setattr(store, missing, None)
            target = await case.enqueue()
            assert await app.run_once() == 1
            assert (await store.get_job(target.id)).result_json == "unavailable"
            assert len(calls) == (0 if missing else 1)


async def test_C78_propagated_lookup_failure_is_not_a_commit_refusal(
    case: Case, monkeypatch
):
    app = JobLoom(case.store)

    async def incompatible(*args):
        raise JobLoomError(INVALID)

    monkeypatch.setattr(case.store, "load_step", incompatible)

    @app.task("fetch")
    async def handle(_):
        return await current_context().step(KEY, unexpected)

    job = await case.enqueue(max_attempts=3)
    with pytest.raises(JobLoomError, match=INVALID):
        await app.run_once()
    assert (await case.peer.get_job(job.id)).status == "running"
    assert not (await case.peer.list_job_steps(job.id)).steps


async def test_C86_cutoff_cancellation_and_detached_calls(case: Case):
    store, peer = case.store, case.peer
    job = await case.enqueue(execution_timeout_ms=200)
    (old,) = await case.claim()
    await peer.heartbeat(*old.owner, lease_ms=10000)
    await case.until(old.attempt.execution_deadline)
    for op in (
        store.load_step(*old.owner, KEY),
        store.commit_step(*old.owner, KEY, "0"),
    ):
        with pytest.raises(JobLoomError, match=STALE):
            await op
    assert not (await store.list_job_steps(job.id)).steps
    await peer.cancel_job(job.id)
    target = await case.enqueue()
    (active,) = await case.claim()
    await peer.cancel_job(target.id)
    with pytest.raises(JobLoomError, match=STALE):
        await store.commit_step(*active.owner, KEY, "0")
    assert not (await peer.list_job_steps(target.id)).steps

    app = JobLoom(store)
    started, stopped = asyncio.Event(), asyncio.Event()
    detached = []

    async def delay():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    @app.task("fetch")
    async def handle(_):
        ctx = current_context()
        detached.append(asyncio.create_task(ctx.step(KEY, delay)))
        await started.wait()
        return "done"

    row = await case.enqueue()
    assert await asyncio.wait_for(app.run_once(), 5) == 1
    with pytest.raises(JobLoomError, match=STALE):
        await asyncio.wait_for(detached[0], 5)
    await asyncio.wait_for(stopped.wait(), 5)
    assert not (await peer.list_job_steps(row.id)).steps


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("detach", [False, True])
async def test_queued_step_never_starts_after_cancel_or_handler_exit(threaded, detach):
    app = JobLoom()
    loop = asyncio.get_running_loop()
    queued = asyncio.Event()
    release = threading.Event()
    calls, tasks = [], []

    class Pool(ThreadPoolExecutor):
        def submit(self, *args, **kwargs):
            future = super().submit(*args, **kwargs)
            self.last = future
            queued.set()
            return future

    def effect():
        calls.append("stale")
        return 1

    async def work():
        return effect()

    async def fresh():
        calls.append("fresh")
        return 2

    @app.task("fetch")
    async def handle(_):
        ctx = current_context()
        pending = asyncio.create_task(ctx.step(KEY, effect if threaded else work))
        tasks.append(pending)
        if threaded:
            await queued.wait()
        else:
            await asyncio.sleep(0)  # step has queued work, not yet run it
        if detach:
            return 3
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        return await ctx.step(KEY, fresh)

    job = (await app.enqueue("fetch")).job
    if threaded:
        pool = Pool(max_workers=1)
        loop.set_default_executor(pool)
        pool.submit(release.wait, 10)
        queued.clear()
    try:
        assert await asyncio.wait_for(app.run_once(), 5) == 1
        if detach:
            with pytest.raises(JobLoomError, match=STALE):
                await tasks[0]
        assert (await app.backend.get_job(job.id)).result_json == (3 if detach else 2)
        if threaded:
            await asyncio.sleep(0)  # propagate cancellation to the executor
            assert pool.last.cancelled()
    finally:
        release.set()
    if threaded:
        await asyncio.to_thread(lambda: None)  # drain the previously blocked queue
    assert calls == ([] if detach else ["fresh"])
    assert len((await app.list_job_steps(job.id)).steps) == (0 if detach else 1)


async def test_cancellation_cannot_be_swallowed_by_step_work():
    app = JobLoom()
    started, escaped = asyncio.Event(), asyncio.Event()

    async def stubborn():
        try:
            started.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            escaped.set()
            return 1

    @app.task("fetch")
    async def handle(_):
        ctx = current_context()
        pending = asyncio.create_task(ctx.step(KEY, stubborn))
        await started.wait()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        await escaped.wait()
        return await ctx.step(KEY, lambda: 2)

    job = (await app.enqueue("fetch")).job
    assert await asyncio.wait_for(app.run_once(), 5) == 1
    assert (await app.backend.get_job(job.id)).result_json == 2


async def test_cancelled_thread_factory_closes_its_unstarted_coroutine():
    app = JobLoom()
    started, returned = asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()
    release = threading.Event()
    coroutines = []

    async def should_not_start():
        unexpected()

    def factory():
        loop.call_soon_threadsafe(started.set)
        release.wait(3)
        result = should_not_start()
        coroutines.append(result)
        loop.call_soon_threadsafe(returned.set)
        return result

    @app.task("fetch")
    async def handle(_):
        ctx = current_context()
        pending = asyncio.create_task(ctx.step(KEY, factory))
        await started.wait()
        try:
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        finally:
            release.set()
        await returned.wait()
        while coroutines[0].cr_frame is not None:
            await asyncio.sleep(0)
        return "ok"

    job = (await app.enqueue("fetch")).job
    assert await asyncio.wait_for(app.run_once(), 5) == 1
    assert (await app.backend.get_job(job.id)).result_json == "ok"
    assert not (await app.list_job_steps(job.id)).steps
