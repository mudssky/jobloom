"""ASGI behavior beyond the shared C29 inventory."""

import asyncio
import contextvars
import json
import secrets
from dataclasses import replace
from urllib.parse import quote

import pytest

from jobloom import (
    ASGIApp,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    ScheduleDef,
    bearer_auth,
)
from jobloom.ops import _READS, _WRITES
from jobloom.views import row

from .support import T0, Case, http

pytestmark = pytest.mark.asyncio


async def test_all_routes_and_detached_manual_execution(case: Case):
    token = secrets.token_urlsafe()
    app = JobLoom(case.store)
    admin = app.asgi(
        writes=True,
        authorize=bearer_auth(
            token, ("ops:read", "ops:control", "ops:replay", "ops:maintenance")
        ),
    )
    pending = await app.submit_run(
        "fetch", [{"item_key": "PRIVATE_ITEM"}], metadata_json={"data": "PRIVATE"}
    )
    failed = await app.submit_run(
        "fetch", [{"payload_json": {"key": "PRIVATE"}}], queue="dead", max_attempts=1
    )
    j1 = (await app.enqueue("fetch", queue="dead", payload={"url": "PRIVATE"})).job
    j2 = (await app.enqueue("fetch", queue="dead")).job
    waiting = (
        await app.enqueue("fetch", trace_parent="PRIVATE", submission_id="PRIVATE")
    ).job
    claims = await app.backend.claim("owner", queue="dead", limit=3)
    assert len(claims) == 3
    for claim in claims:
        await app.backend.fail_or_retry(
            *claim.owner, error_code="PRIVATE", error_message="PRIVATE"
        )

    entered = asyncio.Event()
    finish = asyncio.Event()
    inherited = []
    request_context = contextvars.ContextVar("request", default=None)
    schedule = "目录 : %2F?&"

    async def refresh():
        inherited.append(request_context.get())
        entered.set()
        await finish.wait()
        return "PRIVATE"

    await app.register_schedule(
        ScheduleDef.every(schedule, 60, description="PRIVATE"), refresh
    )
    seen = set()

    async def call(pattern, identifier="", status=200, body=b"", method=None):
        path = "/mount/api/v1/" + pattern.replace("{id}", quote(identifier, safe=""))
        verb = method or ("POST" if pattern in _WRITES else "GET")
        code, data, _ = await http(
            admin,
            path,
            root="/mount",
            token=token,
            method=verb,
            body=body,
            chunk=3 if body else 0,
        )
        assert code == status, (pattern, data)
        assert "PRIVATE" not in json.dumps(data)
        seen.add(pattern)
        return data

    assert (await call("health"))["spec_version"] == "v1"
    await app.backend.upsert_worker(
        "worker_1",
        service_name="svc",
        queues=["default"],
        job_types=["fetch"],
        metadata_json={"secret": "PRIVATE"},
    )
    workers_resp = await call("workers")
    assert [w["worker_id"] for w in workers_resp["workers"]] == ["worker_1"]
    stats = await call("queues/stats")
    assert [q["queue"] for q in stats["queues"]] == ["dead", "default"]
    schedules = await call("schedules")
    assert schedules["schedules"][0]["id"] == schedule
    paused = await call("schedules/{id}/pause", schedule)
    assert paused["paused"] is True
    context_token = request_context.set("PRIVATE")
    try:
        run = await asyncio.wait_for(call("schedules/{id}/run", schedule, 202), 1)
        assert run["status"] == "running" and run["trigger_source"] == "manual"
        await asyncio.wait_for(entered.wait(), 1)
        assert inherited == [None]
        assert (await call("schedules/{id}/run", schedule, 409))[
            "code"
        ] == "schedule_already_running"
    finally:
        request_context.reset(context_token)
        finish.set()
        await app.shutdown()
    resumed = await call("schedules/{id}/resume", schedule)
    assert not resumed["paused"] and paused["next_run_at"] == resumed["next_run_at"]
    history = await call("schedules/{id}/runs", schedule)
    assert history["runs"][0]["status"] == "completed"

    assert len((await call("runs"))["runs"]) == 2
    assert (await call("runs/{id}/pause", pending.id))["control_status"] == "paused"
    assert (await call("runs/{id}/resume", pending.id))["control_status"] == "active"
    assert (await call("runs/{id}/clone", pending.id, 201))[
        "parent_run_id"
    ] == pending.id
    assert (await call("runs/{id}/cancel", pending.id))["status"] == "cancelled"
    assert (await call("runs/{id}/rerun-failed", failed.id, 201))[
        "rerun_kind"
    ] == "failed"
    assert len((await call("jobs"))["jobs"]) == 7
    attempts = await call("jobs/{id}/attempts", j1.id)
    assert attempts["attempts"][0]["attempt_no"] == "1"
    assert await call("jobs/{id}/steps", j1.id) == {
        "job_id": j1.id,
        "present": True,
        "steps": [],
    }
    assert (await call("jobs/{id}/cancel", waiting.id))["status"] == "cancelled"
    assert (await call("jobs/{id}/retry", j1.id))["status"] == "pending"
    raw = json.dumps({"job_ids": [j2.id, "absent", j1.id]}).encode()
    results = (await call("jobs/retry-batch", body=raw))["results"]
    assert [r["id"] for r in results] == [j2.id, "absent", j1.id]
    assert [r["ok"] for r in results] == [True, False, False]
    assert results[1]["error"]["code"] == "not_found"
    assert results[2]["error"]["code"] == "invalid_state_transition"
    cfg_raw = json.dumps(
        {
            "scope_type": "queue",
            "scope_id": "default",
            "namespace": "runtime",
            "config": {"global_limit": 2},
        }
    ).encode()
    upserted = await call("configs", body=cfg_raw, method="POST")
    assert upserted["revision"] == 1
    listed = await call("configs", method="GET")
    assert len(listed["configs"]) == 1
    schemas = await call("config-schemas", method="GET")
    assert any(s["namespace"] == "runtime" for s in schemas["schemas"])
    del_raw = json.dumps(
        {"scope_type": "queue", "scope_id": "default", "namespace": "runtime"}
    ).encode()
    assert (await call("configs/delete", body=del_raw, method="POST"))[
        "deleted"
    ] is True
    assert (await call("queues/pause", body=b'{"queue":"empty"}'))["paused"]
    assert (await call("queues/pauses"))["pauses"][0]["queue"] == "empty"
    assert not (await call("queues/resume", body=b'{"queue":"empty"}'))["paused"]
    assert (await call("jobs/dead"))["jobs"] == []
    replay = json.dumps({"targets": [{"id": j1.id, "fencing_token": "1"}]}).encode()
    assert not (await call("jobs/replay", body=replay))["results"][0]["ok"]
    assert await call("maintenance/expire", body=b"{}") == {"expired": 0}
    assert (await call("schedules/definitions"))["definitions"][0]["kind"] == "callback"
    assert await call("schedules/{id}/deliveries", schedule) == {"deliveries": []}
    assert await call("runs/{id}/finishes", pending.id) == {
        "finishes": [],
        "truncated": False,
    }
    # None of the existing four grants can authorize a dispatch mutation.
    for action in ("declare", "set-paused", "unregister", "dispatch"):
        assert (await call("schedules/" + action, status=403, body=b"!"))[
            "code"
        ] == "forbidden"
    assert (
        seen == _READS.union(_WRITES) and len(seen) == 36
    )  # GET and POST configs share a path


async def test_independent_grants_before_resource_access():
    calls = []

    class Reader:
        async def list_jobs(self, **kwargs):
            calls.append(kwargs)
            raise RuntimeError("PRIVATE")

    token = secrets.token_urlsafe()
    reader = Reader()
    read = ASGIApp(reader, authorize=bearer_auth(token))

    async def check(h, method, path, status, credential=None, **kwargs):
        code, data, headers = await http(
            h, "/api/v1/" + path, method=method, token=credential, **kwargs
        )
        assert code == status and "PRIVATE" not in str(data)
        if status == 401:
            assert headers[b"www-authenticate"] == b"Bearer"
        return data

    await check(read, "GET", "jobs", 401)
    await check(read, "GET", "jobs", 401, "wrong")
    await check(
        read,
        "GET",
        "jobs",
        401,
        token,
        headers=[(b"Authorization", b"Bearer duplicate")],
    )
    assert not calls
    await check(read, "GET", "jobs", 500, token)
    assert len(calls) == 1

    class Deny:
        def __bool__(self):
            return False

        async def __call__(self, scope, permission):
            return False

    await check(ASGIApp(reader, authorize=Deny()), "GET", "jobs", 403)
    assert len(calls) == 1
    app = JobLoom()
    control = app.asgi(writes=True, authorize=bearer_auth(token, ["ops:control"]))
    replay = app.asgi(writes=True, authorize=bearer_auth(token, ["ops:replay"]))
    await check(control, "GET", "jobs", 403, token)
    await check(control, "POST", "jobs/missing/retry", 403, token)
    await check(replay, "POST", "jobs/missing/cancel", 403, token)
    await check(replay, "POST", "jobs/missing/retry", 404, token)
    await check(control, "POST", "jobs/missing/cancel", 404, token)
    await check(app.asgi(writes=True), "POST", "jobs/missing/cancel", 403)
    await check(
        app.asgi(authorize=bearer_auth(token, ["ops:control"])),
        "POST",
        "jobs/missing/cancel",
        403,
        token,
    )
    problem = await check(control, "POST", "schedules/not-registered/run", 503, token)
    assert problem["code"] == "registry_not_configured"

    async def broken(scope, permission):
        raise RuntimeError("PRIVATE")

    await check(app.asgi(authorize=broken), "GET", "health", 403)


async def test_unpaged_reads_reject_queries_after_authorization():
    app = JobLoom()
    handler = app.asgi()
    path = "/api/v1/schedules"
    assert (await http(handler, path))[:2] == (200, {"schedules": []})
    for name in "cfadbe":
        await app.backend.upsert_schedule(ScheduleDef.every(name, 60), None)
    status, data, _ = await http(handler, path + "?")
    assert status == 200 and "next_cursor" not in data
    assert [row["id"] for row in data["schedules"]] == list("abcdef")
    assert (await http(handler, path + "/a/runs?limit=5"))[0] == 200

    def unexpected():
        pytest.fail("invalid query reached the reader")

    class Reader:
        queue_stats = list_schedules = staticmethod(unexpected)

    guarded = ASGIApp(Reader(), health=unexpected)
    unauthorized = app.asgi(authorize=bearer_auth(secrets.token_urlsafe()))
    forbidden = app.asgi(authorize=lambda *_: False)
    for route in ("health", "queues/stats", "schedules"):
        url = f"/api/v1/{route}?"
        assert (await http(handler, url))[0] == 200
        assert (await http(unauthorized, url + "limit=5"))[0] == 401
        assert (await http(forbidden, url + "limit=5"))[0] == 403
        for query in (
            "limit=5",
            "limit=",
            "cursor=x",
            "limit=1&limit=2",
            "other=PRIVATE",
            "&",
        ):
            status, data, _ = await http(guarded, url + query)
            assert status == 400 and data["code"] == "invalid_argument"
            assert "PRIVATE" not in str(data)


async def test_query_pages_mount_boundaries_and_safe_wire_values():
    db = MemoryBackend(clock=lambda: T0)
    app = JobLoom(db)
    ids = {(await app.enqueue("fetch", queue="foo + bar")).job.id for _ in range(7)}
    await app.enqueue("other", queue="foo + bar")
    h = app.asgi()
    after = ""
    received = []
    while True:
        code, data, _ = await http(
            h,
            "/api/v1/jobs?job_type=fetch&queue=foo+%2B+bar&status=pending&limit=3"
            + after,
            root="/mount",
        )
        assert code == 200 and 1 <= len(data["jobs"]) <= 3
        received.extend(j["id"] for j in data["jobs"])
        if "next_cursor" not in data:
            break
        after = "&cursor=" + data["next_cursor"]
    assert received == sorted(ids, reverse=True)
    for root, path, raw, expected in (
        ("/mount", "/mount/api/v1/health", True, 200),
        ("/mount", "/api/v1/health", False, 200),
        ("/mount", "/mount/mount/api/v1/health", True, 404),
        ("/mount", "/mounting/api/v1/health", False, 404),
        ("/api", "/api/v1/health", True, 200),
        ("", "/api/v1/jobs/x%2Fy/attempts", True, 400),
        ("", "/api/v1/jobs/%2e%2E/attempts", True, 400),
        ("", "/api/v1/jobs/%FF/attempts", True, 400),
        ("", "/api/v1/jobs/%ZZ/attempts", True, 400),
        ("", "/api/v1/jobs/x%00/attempts", True, 400),
        ("", "/api/v1/jobs/missing/attempts", True, 404),
    ):
        code, data, _ = await http(h, path, root=root, raw=raw)
        assert code == expected
    for bad in [
        "jobs?limit=0",
        "jobs?limit=201",
        "jobs?limit=01",
        "jobs?limit=1&limit=1",
        "jobs?queue=a&queue=b",
        "jobs?status=failed",
        "jobs?cursor=bogus",
        "jobs?cursor=MA",
        "jobs?cursor=%FF",
        "jobs?cursor=%%%",
        "runs?queue=x",
        "runs?status=dead",
        "jobs?queue=&limit=2",
        "health?access_token=PRIVATE",
    ]:
        code, data, _ = await http(h, "/api/v1/" + bad)
        assert (
            code == 400
            and data["code"] == "invalid_argument"
            and "PRIVATE" not in str(data)
        )
    large = 2**53 + 1
    sample = replace(
        (await db.get_job(received[0])), fencing_token=large, phase="REVIEWED"
    )
    assert row("job", sample, frozenset())["fencing_token"] == str(large)
    assert "phase" not in row("job", sample, frozenset())
    assert row("job", sample, frozenset({"REVIEWED"}))["phase"] == "REVIEWED"
    assert row("job", sample, frozenset())["created_at"] == "2026-01-01T00:00:00.000Z"


async def test_request_validation_precedes_all_mutations():
    app = JobLoom()
    job = (await app.enqueue("fetch")).job
    (claim,) = await app.backend.claim("worker")
    await app.backend.fail_or_retry(*claim.owner)
    h = app.asgi(writes=True, authorize=lambda scope, permission: True)
    path = "/api/v1/jobs/retry-batch"
    valid = json.dumps({"job_ids": [job.id]}).encode()
    for body in (
        b"",
        b"{}",
        b'{"job_ids":[]}',
        b'{"job_ids":["a","a"]}',
        b'{"job_ids":[null]}',
        b'{"job_ids":["a"],"job_ids":["b"]}',
        b'{"JOB_IDS":["a"]}',
        b'{"job_ids":["../x"]}',
        b'{"job_ids":["\\ud800"]}',
        b'{"job_ids":["a"]}{}',
        b"\xff",
        b" " * 65536 + valid,
        json.dumps({"job_ids": [job.id, ""]}).encode(),
        json.dumps({"job_ids": [job.id], "extra": "PRIVATE"}).encode(),
        json.dumps({"job_ids": [str(i) for i in range(101)]}).encode(),
    ):
        code, data, _ = await http(h, path, method="POST", body=body, chunk=7)
        assert code == 400 and data["code"] == "invalid_argument"
    for headers in (
        [(b"content-type", b"text/plain")],
        [(b"content-length", b"8")],
        [(b"content-encoding", b"gzip")],
    ):
        assert (await http(h, path, method="POST", body=valid, headers=headers))[
            0
        ] == 400
    single = f"/api/v1/jobs/{job.id}/retry"
    assert (await http(h, single, method="POST", body=b"{}"))[0] == 400
    assert (await http(h, single + "?extra=v", method="POST"))[0] == 400
    assert (await app.backend.get_job(job.id)).status == "dead"


async def test_asgi_lifespan_has_no_implicit_worker_or_registration():
    app = JobLoom()

    @app.schedule("declared", interval_seconds=30)
    async def scheduled():
        raise AssertionError("must not run on mount")

    events = iter(["lifespan.startup", "lifespan.shutdown"])
    replies = []

    async def receive():
        return {"type": next(events)}

    async def send(message):
        replies.append(message["type"])

    await app.asgi()({"type": "lifespan"}, receive, send)
    assert replies == ["lifespan.startup.complete", "lifespan.shutdown.complete"]
    assert await app.backend.list_schedules() == []


async def test_custom_health_cannot_forward_raw_degradation_or_diagnostics():
    app = JobLoom()

    def health():
        return {
            **app.health(),
            "backend_mode": "redis_memory_fallback",
            "degraded": False,
            "degraded_reason": "PRIVATE",
            "diagnostics": "PRIVATE",
        }

    code, data, _ = await http(ASGIApp(app.backend, health=health), "/api/v1/health")
    assert code == 200 and data["degraded"] and "PRIVATE" not in str(data)
    with pytest.raises(JobLoomError):
        bearer_auth("")
