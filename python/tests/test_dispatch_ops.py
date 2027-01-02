"""C73–74. Real ASGI request bodies, grants, receipt identity and redaction."""

import json
import secrets
from dataclasses import replace
from pathlib import Path

import pytest

from jobloom import (
    ASGIApp,
    JobLoom,
    JobLoomError,
    RetentionPolicy,
    ScheduleDef,
    bearer_auth,
)
from jobloom.calendar import EPOCH
from jobloom.dispatch import RunFinish, RunFinishHistory

from .dispatch_support import INTENT, TARGET, declare, dispatcher, manual, reopened
from .redis_support import RedisDatabase
from .support import Case, http

pytestmark = pytest.mark.asyncio
BASE = "/api/v1/"
INPUTS = json.loads(
    (Path(__file__).parents[2] / "spec/v1/conformance/dispatch-inputs.json").read_text()
)
REQUEST = {
    "id": "s",
    "expected_revision": 0,
    "interval_seconds": 5,
    "queue": "bulk",
    "job_type": "fetch",
    "input": INPUTS["valid"][0],
}


async def call(app, route, *, grant="read", body=None, status=200, writable=True):
    secret = secrets.token_urlsafe()
    service = app.asgi(writes=writable, authorize=bearer_auth(secret, ["ops:" + grant]))
    data = (
        json.dumps(body, ensure_ascii=False).encode()
        if isinstance(body, dict)
        else body
    )
    code, result, _ = await http(
        service,
        BASE + route,
        method="GET" if body is None else "POST",
        token=secret,
        body=data or b"",
        chunk=7 if data else 0,
    )
    assert code == status, (route, result)
    for text in (
        "PRIVATE",
        "payload_json",
        "result_json",
        "metadata_json",
        "dedup_key",
        "concurrency_key",
        '"input"',
    ):
        assert text not in json.dumps(result)
    return result


async def write(app, op, body, status=200, **kwargs):
    return await call(
        app, "schedules/" + op, grant="dispatch", body=body, status=status, **kwargs
    )


async def test_C73_dispatch_permissions_and_revisions(case: Case):
    decisions = []

    def authorize(req):
        assert req.namespace == "test" and req.service_name == "default"
        decisions.append((req.action, req.proposed))
        return (
            req.target.queue == "bulk"
            and req.target.job_type == "fetch"
            and req.target.payload_json == {"page": 1}
        )

    app = dispatcher(case.store, authorize)
    for grant in ("read", "control", "replay", "maintenance"):
        for op in ("declare", "dispatch", "set-paused", "unregister"):
            await call(app, "schedules/" + op, grant=grant, body=b"{", status=403)
            await write(app, op, b"!", 403, writable=False)
    await call(app, "schedules/definitions", grant="dispatch", status=403)
    assert not decisions
    missing = dict(REQUEST)
    del missing["expected_revision"]
    for bad in (
        missing,
        *(dict(REQUEST, input=value) for value in INPUTS["invalid"]),
        dict(REQUEST, name=" "),
        dict(REQUEST, timezone=None),
        dict(REQUEST, cron_expr="* * * * *"),
        dict(REQUEST, expected_revision=True),
        dict(REQUEST, expected_revision=2**31),
        dict(REQUEST, dedup_key="PRIVATE"),
        dict(REQUEST, input=[]),
        dict(REQUEST, interval_seconds=1.5),
        b'{"id":"x","id":"s"}',
        b'{"input":{"foo":1,"foo":2}}',
        json.dumps(REQUEST)
        .encode()
        .replace(b'{"page"', b"{" + b" " * 16384 + b'"page"'),
    ):
        await write(app, "declare", bad, 400)
    assert not decisions
    for denied in (
        dict(REQUEST, input={"page": 2}),
        dict(REQUEST, job_type="other"),
        dict(REQUEST, queue="other"),
    ):
        await write(app, "declare", denied, 403)
    await write(JobLoom(case.peer), "declare", REQUEST, 403)
    assert not await app.list_schedule_definitions()
    result = await write(app, "declare", REQUEST)
    assert (
        result["revision"] == 1
        and result["kind"] == "enqueue"
        and result["schedule"]["id"] == "s"
    )
    assert (await call(app, "schedules/definitions"))["definitions"] == [result]
    assert not (await call(app, "schedules/definitions?id=absent"))["definitions"]
    for query in ("limit=2", "id=s&id=s", "id=", "id=%2F"):
        await call(app, "schedules/definitions?" + query, status=400)
    for action in ("run", "pause", "resume"):
        await call(app, "schedules/s/" + action, grant="control", body=b"", status=409)
    changed = await write(
        app, "set-paused", {"id": "s", "expected_revision": 1, "paused": True}
    )
    assert changed["revision"] == 2 and changed["schedule"]["paused"]
    command = {"id": "s", "expected_revision": 2, "request_id": INTENT}
    await write(app, "dispatch", dict(command, expected_revision=1), 409)
    for bad in (
        dict(command, request_id="A" * 32),
        dict(command, queue="bulk"),
        dict(command, expected_revision=0),
        dict(command, request_id=None),
    ):
        await write(app, "dispatch", bad, 400)
    receipt = await write(app, "dispatch", command)
    assert receipt["id"] == "srun_" + INTENT and receipt["job_status"] == "pending"
    assert (await write(app, "dispatch", command)) == receipt
    assert (await case.peer.get_job(receipt["job_id"])).payload_json == REQUEST["input"]
    removed = await write(app, "unregister", {"id": "s", "expected_revision": 2})
    assert removed == {"id": "s", "kind": "enqueue", "deleted": True, "revision": 3}
    await write(app, "declare", REQUEST, 409)
    await write(app, "dispatch", command, 409)
    assert await call(app, "schedules/definitions?id=s") == {"definitions": [removed]}
    assert await call(app, "schedules/definitions") == {"definitions": []}
    assert await call(app, "schedules/s/deliveries") == {"deliveries": [receipt]}
    assert len(await case.peer.list_jobs()) == 1
    assert (await write(app, "declare", dict(REQUEST, expected_revision=3)))[
        "revision"
    ] == 4
    await app.declare_schedule(
        ScheduleDef.every("s", 5),
        replace(TARGET, dedup_key="PRIVATE"),
        expected_revision=4,
    )
    await write(app, "declare", dict(REQUEST, expected_revision=5), 409)
    assert ("declare", False) in decisions
    # A grant for the new destination alone cannot displace an existing target.
    await write(
        dispatcher(case.peer, lambda r: r.proposed),
        "declare",
        dict(REQUEST, expected_revision=5),
        403,
    )
    assert (await app.list_schedule_definitions("s"))[0].revision == 5
    await app.register_schedule(ScheduleDef.every("cb", 10), lambda: None)
    await write(app, "unregister", {"id": "cb", "expected_revision": 1}, 409)
    assert (await call(app, "schedules/cb/run", grant="control", body=b"", status=202))[
        "trigger_source"
    ] == "manual"
    await app.shutdown()


async def test_C74_delivery_and_finish_views(case: Case):
    app = dispatcher(case.store)
    run = await reopened(case)
    state = await declare(case.store)
    await case.until(state.next_run_at)
    assert await app.tick() == 1
    (work,) = await case.peer.claim("w", queue="bulk")
    await case.peer.fail_or_retry(*work.owner, error_message="PRIVATE_DETAIL")
    (member,) = await case.claim()
    await case.store.complete(*member.owner, result_json={"body": "PRIVATE_RESULT"})
    route = f"runs/{run.id}/finishes"
    for path in (route, "schedules/s/deliveries"):
        await call(app, path, grant="control", status=403)
    (delivery,) = (await call(app, "schedules/s/deliveries?limit=1"))["deliveries"]
    assert delivery["job_id"] == work.job.id and delivery["job_status"] == "dead"
    assert delivery["outcome"] == "enqueued" and delivery["scheduled_for"] is not None
    assert (await case.peer.get_schedule("s")).consecutive_failures == 0
    history = await call(app, route)
    first = history["finishes"][0]
    assert len(history["finishes"]) == 16 and history["truncated"] is True
    assert (
        first["terminal_generation"] == "9007199254740993"
        and first["job_status"] == "pending"
    )
    assert all(
        row["job_id"] and row["job_status"] is None for row in history["finishes"][1:]
    )
    await case.until(await case.store.now() + 2)
    assert (await case.peer.cleanup(RetentionPolicy(dead_ms=1))).jobs == 1
    assert (await call(app, "schedules/s/deliveries"))["deliveries"] == [
        dict(delivery, job_status=None)
    ]
    await call(app, route + "?limit=1", status=400)
    await call(app, "runs/missing/finishes", status=404)
    await call(app, "schedules/missing/deliveries", status=404)
    await call(app, "schedules/s/deliveries?limit=201", status=400)
    await call(app, "schedules/s/deliveries?cursor=bad", status=400)


async def test_delivery_tie_pagination(case: Case):
    """Seed a tied start time even on backends without injectable clocks."""
    from datetime import timedelta

    app = dispatcher(case.store)
    await declare(case.store)
    ids = [(await manual(app, request=k * 32)).id for k in "bca"]
    db = case.database
    if isinstance(db, RedisDatabase):
        async with db.native() as client:
            prefix = db.prefix + ":v1/"
            for key in ids:
                record = json.loads(await client.hget(prefix + "schedule_runs", key))
                before = record["started_at"]
                for suffix in ("history", "finished"):
                    index = prefix + "schedule:" + suffix + ":s"
                    assert await client.zrem(index, f"{before:014}" + key) == 1
                    await client.zadd(index, {f"{case.base:014}" + key: 0})
                record["started_at"] = case.base
                await client.hset(prefix + "schedule_runs", key, json.dumps(record))
    elif db:
        async with db.native() as conn:
            value = EPOCH + timedelta(milliseconds=case.base) if db.pg else case.base
            await conn.execute(
                f"UPDATE {db.table('schedule_runs')} SET started_at="
                + ("%s" if db.pg else "?"),
                (value,),
            )
    route = "schedules/s/deliveries?limit=1"
    path = route
    for i, key in enumerate(sorted(ids, reverse=True)):
        response = await call(app, path)
        assert [r["id"] for r in response["deliveries"]] == [key]
        assert ("next_cursor" in response) == (i < 2)
        path = route + "&cursor=" + response.get("next_cursor", "")


async def test_malformed_receipts_never_leak_through_reader():
    valid = RunFinish("r", 1, "completed", 1, 1, 0, 0, 1)
    rows = []

    class Reader:
        async def list_run_finishes(self, _):
            return RunFinishHistory(rows)

    service = ASGIApp(Reader())
    for malformed in (
        [replace(valid, run_id="PRIVATE")],
        [replace(valid, terminal_generation=True)],
        [replace(valid, terminal_generation=2**63)],
        [replace(valid, terminal_generation=3), valid],
        [replace(valid, status="failed")],
        [replace(valid, status="cancelled")],
        [replace(valid, status="partial_failed")],
        [replace(valid, failed_items=1)],
        [replace(valid, job_status="PRIVATE")],
        [valid, valid],
    ):
        rows = malformed
        code, body, _ = await http(service, BASE + "runs/r/finishes")
        assert code >= 400 and "PRIVATE" not in str(body)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        bearer_auth(secrets.token_urlsafe(), ["ops:*"])


async def test_wrong_write_acknowledgement_is_unknown_and_reader_is_not_a_writer():
    from jobloom import FinishPolicy, MemoryBackend

    class MixedAdapter(MemoryBackend):
        supports_run_finish = False

        async def dispatch_schedule(self, *args, **kwargs):
            row = await super().dispatch_schedule(*args, **kwargs)
            return replace(row, schedule_id="other")

    store = MixedAdapter()
    app = dispatcher(store)
    with pytest.raises(JobLoomError, match="backend_unavailable"):
        await app.submit_run("fetch", [{}], on_finish=FinishPolicy("bulk", "after"))
    assert not await store.list_runs()
    await write(app, "declare", REQUEST)
    response = await write(
        app,
        "dispatch",
        {
            "id": "s",
            "expected_revision": 1,
            "request_id": INTENT,
        },
        503,
    )
    assert response["code"] == "outcome_unknown"
    assert (
        len(await store.list_schedule_deliveries("s"))
        == len(await store.list_jobs())
        == 1
    )


async def test_read_only_handle_rejects_dispatch_before_body_or_lookup(case: Case):
    async def check(reader):
        app = dispatcher(reader)
        for op in ("declare", "set-paused", "unregister", "dispatch"):
            await write(app, op, b"!", 403)
        with pytest.raises(JobLoomError, match="forbidden"):
            await app.tick()

    if case.database:
        async with await case.database.open(read_only=True) as reader:
            await check(reader)
    else:
        case.store.read_only = True
        await check(case.store)


async def test_declaration_shape_bounds_and_timezone(case: Case):
    decisions = []
    app = dispatcher(
        case.store, lambda req: decisions.append(req.schedule.timezone) or True
    )
    width = INPUTS["limits"]["max_object_members"]
    obj = {f"n{i}": 1 for i in range(width)}
    deep = 1
    for _ in range(INPUTS["limits"]["max_depth"] - 2):
        deep = [deep]
    for value in (dict(obj, extra=1), {"v": [deep]}, {"nested": [dict(obj, extra=1)]}):
        await write(app, "declare", dict(REQUEST, input=value), 400)
    await write(app, "declare", dict(REQUEST, timezone="CST"), 400)
    legacy = dict(REQUEST, id="0", cron_expr="15/20 9 * * 1-5")
    del legacy["interval_seconds"]
    await write(app, "declare", legacy, 400)
    assert not decisions
    for index, value in enumerate((obj, {"v": deep})):
        body = dict(REQUEST, id=str(index), timezone="asia/shanghai", input=value)
        result = await write(app, "declare", body)
        assert result["schedule"]["timezone"] == "Asia/Shanghai"
    await write(app, "declare", dict(legacy, expected_revision=1), 400)
    assert (await case.peer.get_schedule("0")).revision == 1
    assert decisions == ["Asia/Shanghai", "Asia/Shanghai"]
