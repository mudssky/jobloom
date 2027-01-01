"""C30 and M8–M10 Python driver. Only the external C30 seed may edit a token."""

import asyncio
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

TOKEN = 9_007_199_254_740_993
TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
PAYLOAD = {"label": "音楽", "key": str(TOKEN), "tags": [None, True, 2]}
RESULT = {"accepted": True}
MOUNT = "/_jobloom"
PRIVATE = {
    "payload_json", "result_json", "trace_parent", "submission_id", "dedup_key",
    "cache_key", "item_key", "worker_id", "active_attempt_id", "locked_by",
    "locked_until", "last_error_message", "error_message", "phase",
}


def check(condition):
    """Do not let Python optimization flags turn off fixture validation."""
    if not condition:
        raise ValueError("interop assertion")


async def reject(operation, code):
    from jobloom import JobLoomError

    try:
        await operation
    except JobLoomError as exc:
        check(exc.code == code)
        return
    raise ValueError("unexpectedly accepted an invalid proof")


async def open_store(namespace, migrate):
    from jobloom import DatabaseNamingConfig

    mode = os.environ["JOBLOOM_C30_BACKEND"]
    names = DatabaseNamingConfig(schema=namespace, table_prefix="wire_")
    if mode == "sqlite":
        from jobloom.sqlite import SQLiteBackend

        path = Path(os.environ["JOBLOOM_C30_FILE"])
        check(path.is_absolute() and path.name == namespace + ".db")
        return await SQLiteBackend.open(path, naming=names, auto_migrate=migrate)
    if mode == "postgres":
        from jobloom.postgres import PostgresBackend

        return await PostgresBackend.open(
            os.environ["JOBLOOM_TEST_PG_DSN"], naming=names, auto_migrate=migrate
        )
    if mode == "redis":
        from jobloom.redis import RedisBackend

        return await RedisBackend.open(
            os.environ["JOBLOOM_TEST_REDIS_URL"], key_prefix=namespace
        )
    raise ValueError("unknown fixture backend")


def request(at):
    from jobloom import EnqueueRequest

    return EnqueueRequest(
        "collect",
        payload_json=PAYLOAD,
        dedup_key="",
        submission_id="wire-1",
        trace_parent=TRACE,
        run_at=at,
    )


def verify(job, identity, at, status):
    check(job.id == identity and job.status == status)
    check(job.queue == "default" and job.job_type == "collect")
    check(job.run_id is None and job.dedup_key is None)
    check(job.submission_id == "wire-1" and job.trace_parent == TRACE)
    check(type(job.run_at) is int and job.run_at == at)
    # Comparing serialized JSON also distinguishes true from the number 1.
    check(json.dumps(job.payload_json, sort_keys=True) == json.dumps(PAYLOAD, sort_keys=True))
    check(type(job.fencing_token) is int)
    if status == "pending":
        check(job.attempts == 0 and job.fencing_token == 0)
    else:
        check(job.attempts == 1 and job.fencing_token == TOKEN)
    if status == "completed":
        check(job.phase == os.environ["JOBLOOM_C30_LABEL"])
        check(job.result_json == RESULT and job.result_json["accepted"] is True)
        check(job.active_attempt_id is None and job.locked_by is None and job.locked_until is None)


async def consume(store, identity, at):
    async def claim():
        return await store.claim("interop-worker", accepted_job_types=["collect"])

    check(await store.now() < at)
    check(await claim() == [])
    while await store.now() < at:
        await asyncio.sleep(0.025)
    (item,) = await claim()
    verify(item.job, identity, at, "running")
    check(item.attempt.job_id == identity and item.job.active_attempt_id == item.attempt.id)
    check(item.attempt.attempt_no == item.attempt.fencing_token == TOKEN)
    await store.heartbeat(*item.owner, lease_ms=30_000, phase=os.environ["JOBLOOM_C30_LABEL"])
    done = await store.complete(*item.owner, result_json=RESULT)
    verify(done, identity, at, "completed")


async def public_row(handler, suffix, collection):
    """Exercise the actual ASGI mount, not the underlying projection helper."""
    path = MOUNT + "/api/v1/" + suffix
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    await handler(
        {
            "type": "http",
            "asgi": {"version": "3.0"},
            "method": "GET",
            "root_path": MOUNT,
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [],
        },
        receive,
        send,
    )
    start, *chunks = sent
    check(start["type"] == "http.response.start" and start["status"] == 200)
    headers = dict(start["headers"])
    check(headers[b"content-type"].startswith(b"application/json"))
    check(headers[b"cache-control"] == b"no-store")
    check(chunks and not chunks[-1].get("more_body"))
    check(all(c["type"] == "http.response.body" for c in chunks))
    page = json.loads(b"".join(c["body"] for c in chunks))
    (row,) = page[collection]
    check(not page.get("next_cursor") and not PRIVATE.intersection(row))
    check(row["status"] == "completed" and row["fencing_token"] == str(TOKEN))
    return row


async def inspect(store, identity, at):
    from jobloom import JobLoom

    verify(await store.get_job(identity), identity, at, "completed")
    receipt = await store.enqueue(request(at))
    check(receipt.deduplicated and not receipt.priority_bumped)
    verify(receipt.job, identity, at, "completed")
    (attempt,) = await store.list_attempts(identity)
    check(attempt.attempt_no == attempt.fencing_token == TOKEN)
    check(attempt.job_id == identity and attempt.worker_id == "interop-worker")
    check(attempt.phase == os.environ["JOBLOOM_C30_LABEL"] and attempt.status == "completed")
    check(attempt.result_json == RESULT and attempt.result_json["accepted"] is True)

    handler = JobLoom(store).asgi()
    job = await public_row(handler, "jobs", "jobs")
    record = await public_row(handler, f"jobs/{identity}/attempts", "attempts")
    utc = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=at)
    check(job["run_at"] == utc.isoformat(timespec="milliseconds").replace("+00:00", "Z"))
    check(job["id"] == record["job_id"] == identity and job["attempts"] == 1)
    check(record["id"] == attempt.id and record["attempt_no"] == str(TOKEN))


# Set up the same data once per direction. Only the named controller and
# claimant change gates or reserve the governed work; the coordinator checks
# durable state again from a separate process at the end of the exchange.
async def prepare(store, q):
    from jobloom import EnqueueRequest, JobLoom

    if q == "east" and os.environ["JOBLOOM_C30_BACKEND"] == "postgres":
        keys = ("race-A", "race-B")
        for key in keys:
            await store.set_resource_limit(key, max_concurrency=1)
        for queue, order in (("east", keys), ("west", reversed(keys))):
            await store.enqueue_batch([
                EnqueueRequest("fetch", queue=queue + "-race", concurrency_key=key, priority=10 - i * 10)
                for i, key in enumerate(order)
            ])
    for kind in ("changed", "taken"):
        await store.enqueue(EnqueueRequest(kind, queue=q, dedup_key="shared" if kind == "taken" else None))
        (old,) = await store.claim("fixture", queue=q)
        await store.fail_or_retry(*old.owner, error_code="busy", error_message="busy")
    fixture = Path(__file__).resolve().parents[1] / "spec/v1/conformance/claim-windows.json"
    windows = json.loads(fixture.read_text(encoding="utf-8"))
    count = windows["candidate_budget"] + 1
    blocked = {**windows["blocked"], "concurrency_key": q + "-A"}
    work = [blocked] * count + [windows["winner"]]
    await store.enqueue_batch([EnqueueRequest("fetch", queue=q, **item) for item in work])
    await JobLoom(store).submit_run("fetch", work, queue=q + "-run")
    await store.enqueue(EnqueueRequest("fetch", queue=q + "-429", concurrency_key=q + "-A", max_attempts=2))
    await store.enqueue(EnqueueRequest("fetch", queue=q + "-timeout", execution_timeout_ms=100, max_attempts=1))
    for gate in ("omit", "zero", "drop"):
        key = q + "-" + gate
        await store.enqueue_batch([EnqueueRequest("fetch", queue=key, concurrency_key=key) for _ in range(2)])
    return {"blocked": count}


async def shift(store, q):
    """Invalidate two preview entries and let the unrenewed Attempt reach its own deadline."""
    from jobloom import EnqueueRequest, JobLoom

    changed, _, taken = json.loads(os.environ["JOBLOOM_M8_TARGETS"])
    await store.retry_dead_job(changed["id"])
    (again,) = await store.claim("changed", queue=q, accepted_job_types=["changed"])
    check(again.job.id == changed["id"] and again.job.fencing_token == 2)
    await store.fail_or_retry(*again.owner)
    replacement = await store.enqueue(EnqueueRequest("replacement", queue=q, dedup_key="shared"))
    check(not replacement.deduplicated)
    await reject(store.cancel_by_dedup_key(q, "shared", taken["id"], int(taken["fencing_token"])),
                 "invalid_state_transition")

    # The old term must be expired before either contender starts. A
    # separate, live scheduler must not authorize or block maintenance.
    if q == "east":
        check(await store.try_acquire("scheduler", "scheduler", 120000))
    old = await store.try_acquire("maintenance", "prior", 50)
    check(old)
    await store.upsert_worker("graceful", ttl_ms=60000)
    await store.deregister_worker("graceful")
    await store.upsert_worker("vanished", ttl_ms=10)
    await store.upsert_worker(q, ttl_ms=10)
    idle = q + "-idle"
    check(len(await store.list_queue_pauses(queue=idle)) == 1)
    expiry = await store.now() + 250
    await store.enqueue(EnqueueRequest("fetch", queue=idle, expires_at=expiry, dedup_key="expiring"))
    run = await JobLoom(store).submit_run("fetch", [{"expires_at": expiry}], queue=idle)
    await store.pause_run(run.id)
    (timed,) = await store.list_jobs(queue=q + "-timeout")
    (attempt,) = await store.list_attempts(timed.id)
    check(timed.locked_until == attempt.execution_deadline == attempt.started_at + 100)
    while await store.now() < max(expiry, timed.locked_until):
        await asyncio.sleep(0.01)
    # A timed-out proof is invalid even before another language rescues it.
    owner = (timed.id, attempt.id, attempt.fencing_token)
    for write in (store.heartbeat, store.complete, store.fail_or_retry):
        await reject(write(*owner), "fencing_mismatch")
    return {"generation": str(old.generation), "expires": old.expires_at}


async def audit(store, q):
    """Validate actual budgets, terminal counts and key ownership, not driver testimony."""
    from jobloom import LeaderGuard, RetentionPolicy

    check(await store.try_acquire("scheduler", "other", 60000) is None)
    old = LeaderGuard("maintenance", "prior", int(os.environ["JOBLOOM_M8_OLD"]), int(os.environ["JOBLOOM_M8_END"]))
    policy = RetentionPolicy(workers_ms=1)
    await store.upsert_worker("stale-proof", status="offline")
    await asyncio.sleep(0.01)
    await reject(store.cleanup(policy, guard=old), "fencing_mismatch")
    current = await store.try_acquire("maintenance", "audit", 30000)
    check(current and current.generation == old.generation + 2)
    await reject(store.cleanup(policy), "fencing_mismatch")
    check((await store.cleanup(policy, guard=current)).workers == 1)
    check(await store.release(current))
    check(not await store.list_workers(status="offline"))
    fresh, = [row for row in await store.list_workers(status="online") if row.worker_id == q]
    check(fresh.concurrency == 2 and fresh.queues == [q])
    changed, good, taken = json.loads(os.environ["JOBLOOM_M8_TARGETS"])
    count = int(os.environ["JOBLOOM_M8_BLOCKED"])
    check(not await store.list_queue_pauses(queue=q))
    pressure, = await store.list_jobs(queue=q + "-429")
    check(pressure.status == "retry_wait" and pressure.last_error_code == "upstream_429")
    resource = await store.get_resource_limit(q + "-A")
    check(resource.cooldown_until == int(os.environ["JOBLOOM_M8_UNTIL"]) > await store.now())
    for gate in ("omit", "zero", "drop"):
        key = q + "-" + gate
        jobs = await store.list_jobs(queue=key)
        check(len(jobs) == 2 and all(j.status == "completed" and j.attempts == 1 for j in jobs))
        check((await store.get_resource_limit(key)).next_allowed_at is None)
    for queue in (q, q + "-run"):
        # Walk bounded pages and prove none of A was reserved, even transiently.
        seen, before = 0, None
        while page := await store.list_jobs(queue=queue, status="pending", limit=100, before=before):
            for job in page:
                if job.concurrency_key == q + "-A":
                    check(job.attempts == job.fencing_token == 0)
                    seen += 1
            check(seen <= count)
            before = (page[-1].created_at, page[-1].id)
        check(seen == count)
    run, = [r for r in await store.list_runs() if r.queue == q + "-run"]
    check((run.total_items, run.completed_items, run.running_items) == (count + 1, 1, 0))
    for target, states in ((changed, ["failed", "failed"]), (good, ["failed", "completed"]), (taken, ["failed"])):
        history = sorted(await store.list_attempts(target["id"]), key=lambda a: a.attempt_no)
        check([a.status for a in history] == states)
    moved = await store.get_job_by_dedup_key(q, "shared")
    check(moved.job_type == "replacement" and moved.id != taken["id"] and moved.attempts == 0)
    check((await store.get_job(good["id"])).attempts == 1)
    check((await store.get_job(changed["id"])).status == (await store.get_job(taken["id"])).status == "dead")
    timed, = await store.list_jobs(queue=q + "-timeout")
    lost, = await store.list_attempts(timed.id)
    check((timed.status, timed.attempts, lost.status, lost.error_code) == ("dead", 1, "lost", "execution_timeout"))
    idle = q + "-idle"
    check(await store.get_job_by_dedup_key(idle, "expiring") is None)
    expired = await store.list_jobs(queue=idle)
    check(len(expired) == 2)
    for job in expired:
        check((job.status, job.attempts, job.last_error_code) == ("cancelled", 0, "job_expired"))
        check(not await store.list_attempts(job.id))
    ended, = [r for r in await store.list_runs() if r.queue == idle]
    check((ended.status, ended.cancelled_items, ended.failed_items, ended.running_items) == ("failed", 1, 0, 0))
    check(await store.expire_jobs() == 0 and await store.rescue_expired_leases() == [])
    return {"ok": True}


async def governance(store, q, phase):
    from jobloom import ReplayTarget, RetentionPolicy

    check(q in ("east", "west"))
    fixture = {"m8-prepare": prepare, "m8-shift": shift, "m8-audit": audit}.get(phase)
    if fixture:
        return await fixture(store, q)
    key = q + "-A"
    gates = [q + "-" + suffix for suffix in ("omit", "zero", "drop")]

    async def claim(queue):
        return await store.claim("python", queue=queue, accepted_job_types=["fetch"])

    if phase == "m8-race":
        rows = await store.claim("python", queue=q + "-race", limit=2, lease_ms=60000)
        return {"keys": [row.job.concurrency_key for row in rows]}
    if phase == "m8-register":
        await store.upsert_worker(q, queues=[q], concurrency=2, ttl_ms=60000)
        return {"ok": True}
    if phase == "m8-clean":
        guard = await store.try_acquire("maintenance", "python", 30000)
        check(guard)
        removed = await store.cleanup(RetentionPolicy(workers_ms=1), guard=guard)
        check(await store.release(guard))
        return {"generation": str(guard.generation), "removed": removed.workers}
    if phase == "m8-set":
        await store.pause_queue(q)
        await store.pause_job_type(q, "fetch")
        await store.pause_queue(q + "-idle")
        for gate in gates:
            await store.set_resource_limit(gate, min_interval_ms=60000)
        await store.set_resource_limit(key, max_concurrency=1)
        (pressure,) = await claim(q + "-429")
        until = await store.cooldown_resource(key, 60000)
        await store.fail_or_retry(*pressure.owner, error_code="upstream_429", error_message="429", retry_at=until + 60000)
        return {"until": until}
    if phase == "m8-reset":
        check(len(await store.rescue_expired_leases()) == 1 and await store.expire_jobs(2) == 2)
        await store.set_resource_limit(key, max_concurrency=2)
        await store.set_resource_limit(gates[0], max_concurrency=2)
        await store.set_resource_limit(gates[1], min_interval_ms=0)
        check(await store.delete_resource_limit(gates[2]))
        await store.set_resource_limit(gates[2], max_concurrency=2)
        targets = [ReplayTarget(t["id"], int(t["fencing_token"])) for t in json.loads(os.environ["JOBLOOM_M8_TARGETS"])]
        results = await store.replay_dead_jobs(targets, max_per_second=100)
        check([r.id for r in results] == [t.id for t in targets])
        check([r.error for r in results] == ["invalid_state_transition", None, "already_exists"])
        return {"ok": True}

    check(phase in ("m8-claim", "m8-finish"))
    finish = phase == "m8-finish"
    check(await store.cooldown_resource(key, 1) == int(os.environ["JOBLOOM_M8_UNTIL"]))
    for gate in gates:
        (first,) = await claim(gate)
        await store.complete(*first.owner)
        check(await claim(gate) == [])
    if not finish:
        check(await claim(q) == [])
        await store.resume_queue(q)
        check(await claim(q) == [])
        await store.resume_job_type(q, "fetch")
    calls = []
    for queue in ([q] if finish else [q, q + "-run"]):
        for step in range(1, int(os.environ["JOBLOOM_M8_BOUND"]) + 1):
            if rows := await claim(queue):
                calls.append(step)
                break
        (winner,) = rows
        check(winner.job.concurrency_key == "B" and winner.job.attempts == 1)
        if finish or queue != q:
            await store.complete(*winner.owner)
        else:
            await store.fail_or_retry(*winner.owner, error_code="busy", error_message="busy")
    if finish:
        return {"calls": calls}
    check(len(await claim(q + "-timeout")) == 1)
    dead = await store.preview_dead_jobs(queue=q)
    return {"calls": calls, "dead": {j.job_type: {"id": j.id, "fencing_token": str(j.fencing_token)} for j in dead}}


async def dispatch(store, phase):
    """Exercise automatic admission and two independent generations across processes."""
    from jobloom import (
        EnqueueTarget,
        ExecutionResult,
        FinishPolicy,
        JobLoom,
        ScheduleDef,
    )

    async def until(when):
        while (now := await store.now()) < when:
            await asyncio.sleep(min(when - now, 25) / 1000)

    if phase == "m9-produce":
        fetch = EnqueueTarget("bulk", "fetch", {"page": 1})
        finish = FinishPolicy("reports", "summarize", {"format": "brief"})
        app = JobLoom(store, dispatch_namespace="interop", dispatch_policy=lambda r: r.target in (fetch, finish))
        definition = await app.declare_schedule(ScheduleDef.every("digest", 1), fetch, expected_revision=0)
        run = await app.submit_run("fetch", [{"item_key": "x"}], on_finish=finish)
        due = definition.schedule.next_run_at
        await until(due)
        check(await app.tick() == 1)
        return {"run": run.id, "due": due}

    app = JobLoom(store)
    run_id = os.environ["JOBLOOM_M9_RUN"]
    (receipt,) = await app.list_schedule_deliveries("digest")
    if phase == "m9-consume":
        check(receipt.job_status == "pending")
        job = await store.get_job(receipt.job_id)
        check(not job.run_id and job.max_attempts == 3 and job.payload_json == {"page": 1})
        app.register_job("fetch", lambda _: ExecutionResult.retry("busy", retry_after_ms=1))
        for status in ("retry_wait", "retry_wait", "dead"):
            await until(job.run_at)
            check(await app.run_once("bulk") == 1)
            job = await store.get_job(job.id)
            check(job.status == status)
        (member,) = await store.claim("python", accepted_job_types=["fetch"])
        check(member.job.run_id == run_id)
        await store.fail_or_retry(*member.owner, error_message="busy")
        check((await store.get_run(run_id)).status == "failed")
        return {"member": member.job.id}
    if phase == "m9-reopen":
        member_id = os.environ["JOBLOOM_M9_MEMBER"]
        await store.retry_dead_job(member_id)
        check((await store.get_run(run_id)).status == "running")
        (retry,) = await store.claim("python", accepted_job_types=["fetch"])
        check(retry.job.id == member_id and retry.job.fencing_token == 2)
        await store.complete(*retry.owner)
    else:
        check(phase == "m9-observe")
    rows = (await app.list_run_finishes(run_id)).finishes
    check(receipt.job_status == "dead" and len(rows) == 2)
    for row, generation in zip(rows, (2, 1), strict=True):
        job = await store.get_job(row.job_id)
        check(not job.run_id and job.payload_json["input"] == {"format": "brief"})
        check(row.terminal_generation == generation and job.payload_json["run"]["terminal_generation"] == str(generation))
    return {"delivery": receipt.id, "job": receipt.job_id, "finishes": [row.job_id for row in rows]}


async def checkpoints(store, phase):
    """Exit inside the first real handler, before Job settlement or graceful shutdown."""
    from jobloom import JobLoom, current_context

    fixture = json.loads(os.environ["JOBLOOM_M10"])
    app = JobLoom(store, lease_ms=1000)
    calls = []

    @app.task("checkpoint")
    async def process(job):
        async def parse():
            calls.append(1)
            return fixture["value"]

        async def save():
            calls.append(2)
            return True

        ctx = current_context()
        check(await ctx.step(fixture["first_key"], parse, label="parse") == fixture["value"])
        if phase == "m10-save":
            print(json.dumps({"id": job.id, "calls": calls}), flush=True)
            os._exit(0)
        check(await ctx.step(fixture["second_key"], save, label="save") is True)

    key = os.environ.get("JOBLOOM_M10_ID")
    if phase == "m10-save":
        await app.enqueue("checkpoint")
    else:
        check(phase == "m10-resume" and key)
        old = await store.get_job(key)
        check(old.status == "running")
        while await store.now() < old.locked_until:
            await asyncio.sleep(0.025)
        check(await store.rescue_expired_leases() == [key])
    check(await app.run_once() == 1 and phase == "m10-resume")
    check((await store.get_job(key)).status == "completed")
    return {"id": key, "calls": calls}


async def run():
    check(os.environ.get("JOBLOOM_TEST_EPHEMERAL") == "1" and len(sys.argv) == 2)
    phase = sys.argv[1]
    check(phase in ("produce", "consume", "inspect") or phase.startswith(("m8-", "m9-", "m10-")))
    ns = os.environ["JOBLOOM_C30_NS"]
    check(re.fullmatch(r"c30_[a-f0-9]{16}", ns))
    store = await open_store(ns, phase in ("produce", "m8-prepare", "m9-produce", "m10-save"))
    try:
        if phase.startswith("m10-"):
            return await checkpoints(store, phase)
        if phase == "m9-probe":
            from interop_dispatch import exercise

            return await asyncio.wait_for(exercise(store), 80)
        if phase.startswith("m9-"):
            return await dispatch(store, phase)
        if phase.startswith("m8-"):
            return await governance(store, os.environ["JOBLOOM_M8_LANE"], phase)
        if phase == "produce":
            at = await store.now() + 2000
            out = await store.enqueue(request(at))
            check(not out.deduplicated and not out.priority_bumped)
            verify(out.job, out.job.id, at, "pending")
            return {"id": out.job.id, "at": at}
        identity = os.environ["JOBLOOM_C30_ID"]
        check(re.fullmatch(r"[a-zA-Z0-9_-]{1,255}", identity))
        at = int(os.environ["JOBLOOM_C30_AT"])
        check(0 <= at < 100_000_000_000_000)
        await (consume if phase == "consume" else inspect)(store, identity, at)
        return {"ok": True}
    finally:
        await store.close()


if __name__ == "__main__":
    try:
        print(json.dumps(asyncio.run(run())))
    except Exception:  # noqa: BLE001 - never forward driver diagnostics or credentials
        raise SystemExit("Python interop phase failed") from None
