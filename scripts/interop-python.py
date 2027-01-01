"""Python process driver for C30. Only the external Go seed may edit a token."""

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
        raise ValueError("C30 assertion")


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


async def run():
    check(os.environ.get("JOBLOOM_TEST_EPHEMERAL") == "1" and len(sys.argv) == 2)
    phase = sys.argv[1]
    check(phase in ("produce", "consume", "inspect"))
    ns = os.environ["JOBLOOM_C30_NS"]
    check(re.fullmatch(r"c30_[a-f0-9]{16}", ns))
    store = await open_store(ns, phase == "produce")
    try:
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
        raise SystemExit("C30 Python phase failed") from None
