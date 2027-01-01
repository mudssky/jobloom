"""Worker registry, migration, resource limits and handler conformance."""

from __future__ import annotations

import asyncio
import hashlib
import json
import secrets
import time
from importlib.resources import files
from pathlib import Path

import pytest

from jobloom import (
    ASGIApp,
    DatabaseNamingConfig,
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    PermanentError,
    ResourceLimit,
    RetryAfterError,
    RetryPolicy,
    RunItem,
    WorkerFilter,
    WorkerStatus,
    bearer_auth,
    current_context,
    set_phase,
)
from jobloom._redis import wire
from jobloom.postgres import PostgresBackend
from jobloom.sqlite import SQLiteBackend

from .sql_support import Database, scalar
from .support import T0, Case, Clock, http


def test_naming_includes_revision_0002_tables():
    names = DatabaseNamingConfig(schema="tasks", table_prefix="q_")
    assert names.table("workers") == '"tasks"."q_workers"'
    assert names.table("resource_limits") == '"tasks"."q_resource_limits"'
    assert names.table("workers", dialect="sqlite") == '"q_workers"'
    assert names.table("resource_limits", dialect="sqlite") == '"q_resource_limits"'


@pytest.mark.asyncio
async def test_upgrade_from_0001_preserves_existing_data(database: Database):
    """Verify that all subsequent migrations preserve the baseline job."""
    dialect = "postgres" if database.pg else "sqlite"
    driver = PostgresBackend if database.pg else SQLiteBackend
    assets = files("jobloom").joinpath("assets")
    ledger = []
    for name in sorted(
        p.name
        for p in assets.iterdir()
        if p.name.startswith(dialect) and p.name.endswith(".sql")
    ):
        version = (
            name.removesuffix(".sql").removeprefix(dialect + "_")
            if "_" in name
            else "0001"
        )
        ledger.append(
            (version, hashlib.sha256(assets.joinpath(name).read_bytes()).hexdigest())
        )
    assert [v for v, _ in ledger] == [f"{i:04}" for i in range(1, len(ledger) + 1)]
    assert len(ledger) >= 4
    sum_0001 = ledger[0][1]
    bootstrap = driver.upgrade_sql(naming=database.naming)
    assert all(digest in bootstrap for _, digest in ledger)
    assert database.table("workers") in bootstrap
    assert database.table("resource_limits") in bootstrap

    # Construct a pure 0001 database manually using only the 0001 DDL and ledger row.
    from jobloom._sql.layout import SQLITE_CLOCK, Layout

    layout = Layout(database.pg, database.naming)
    _, _, ddl_0001 = layout.revisions[0]
    revisions = database.table("schema_migrations")
    jobs = database.table("jobs")
    clock_sql = "clock_timestamp()" if database.pg else SQLITE_CLOCK
    async with database.native() as conn:
        for stmt in ddl_0001.split(";"):
            if stmt.strip():
                await conn.execute(stmt)
        await conn.execute(
            f"INSERT INTO {revisions} (version,checksum,applied_at) "
            f"VALUES ('0001','{sum_0001}',{clock_sql})"
        )
        # Seed a legacy job before applying the remaining revisions.
        await conn.execute(
            f"INSERT INTO {jobs} "
            f"(id,queue,job_type,priority,payload_json,status,max_attempts,attempts,"
            f"fencing_token,run_at,created_at,updated_at) "
            f"VALUES ('job_legacy','default','fetch',0,'{{}}','pending',3,0,0,"
            f"{clock_sql},{clock_sql},{clock_sql})"
        )

    # Opening without auto_migrate or read-only must fail closed on a 0001 DB.
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await database.open(auto_migrate=False)
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await database.open(read_only=True)

    # Opening with auto_migrate=True upgrades and keeps legacy data.
    async with await database.open(auto_migrate=True) as store:
        legacy = await store.get_job("job_legacy")
        assert legacy.id == "job_legacy" and legacy.concurrency_key is None
        w = await store.upsert_worker(
            "worker_1",
            service_name="ingest",
            queues=["default"],
            job_types=["fetch"],
            concurrency=2,
        )
        assert w.status == WorkerStatus.ONLINE
        rl = await store.set_resource_limit("site:a", max_concurrency=2)
        assert rl.max_concurrency == 2

    # Verify the entire ledger, including each original checksum.
    async with database.native() as conn:
        assert await scalar(conn, f"SELECT count(*) FROM {revisions}") == len(ledger)
        cur = await conn.execute(
            f"SELECT version, checksum FROM {revisions} ORDER BY version"
        )
        rows = await cur.fetchall()
        await cur.close()
        assert rows == ledger

    # Subsequent non-migrating and read-only opens now succeed.
    async with await database.open(auto_migrate=False) as store:
        assert len(await store.list_workers()) == 1
        assert len(await store.list_resource_limits()) == 1
    async with await database.open(read_only=True) as reader:
        assert len(await reader.list_workers()) == 1
        with pytest.raises(JobLoomError, match="forbidden"):
            await reader.upsert_worker("worker_2")
        with pytest.raises(JobLoomError, match="forbidden"):
            await reader.set_resource_limit("site:b", max_concurrency=1)

    # Tampering with 0002 checksum or dropping workers table is rejected.
    async with database.native() as conn:
        await conn.execute(
            f"UPDATE {revisions} SET checksum='tampered' WHERE version='0002'"
        )
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await database.open(auto_migrate=True)


@pytest.mark.asyncio
async def test_C31_worker_registry_lifecycle(case: Case):
    """C31: Worker upsert, heartbeat refresh, filtering, TTL expiry projection, deregister."""
    store = case.store
    ttl = 1000 if case.clock is not None else 250

    w1 = await store.upsert_worker(
        "worker_py",
        service_name="ingest",
        queues=["bulk"],
        job_types=["crawl.a"],
        concurrency=2,
        metadata_json={"lang": "python", "secret_tag": "PRIVATE_META"},
        ttl_ms=ttl,
    )
    assert w1.status == "online" and w1.metadata_json == {
        "lang": "python",
        "secret_tag": "PRIVATE_META",
    }
    original_started = w1.started_at

    # Upserting again preserves started_at.
    w1_again = await store.upsert_worker(
        "worker_py",
        service_name="ingest",
        queues=["bulk"],
        job_types=["crawl.a"],
        concurrency=2,
        metadata_json={"lang": "python"},
        ttl_ms=ttl,
    )
    assert w1_again.started_at == original_started

    w2 = await store.upsert_worker(
        "worker_ts",
        service_name="ingest",
        queues=["interactive"],
        job_types=["crawl.b"],
        concurrency=1,
        ttl_ms=ttl,
    )
    assert w2.status == "online"

    # Refresh only worker_py halfway through TTL.
    await case.until(w2.expires_at - ttl // 2)
    hb = await store.heartbeat_worker("worker_py", ttl_ms=ttl * 4)
    assert hb.status == "online" and hb.expires_at > w2.expires_at

    # Wait until worker_ts expires while worker_py is still live.
    await case.until(w2.expires_at + 5)

    online = await store.list_workers(status=WorkerStatus.ONLINE)
    assert [w.worker_id for w in online] == ["worker_py"]

    offline = await store.list_workers(WorkerFilter(status="offline"))
    assert [w.worker_id for w in offline] == ["worker_ts"]
    assert offline[0].status == "offline"

    # Verify HTTP GET /api/v1/workers filtering and sanitization.
    handler = ASGIApp(store)
    status_code, body, _ = await http(handler, "/api/v1/workers?queue=bulk")
    assert status_code == 200
    assert [w["worker_id"] for w in body["workers"]] == ["worker_py"]
    assert "metadata_json" not in json.dumps(body)
    assert "python" not in json.dumps(body)
    assert "PRIVATE_META" not in json.dumps(body)
    assert set(body["workers"][0].keys()) == {
        "worker_id",
        "service_name",
        "queues",
        "job_types",
        "concurrency",
        "status",
        "started_at",
        "last_heartbeat_at",
        "expires_at",
    }

    # Explicit deregister marks worker_py offline immediately.
    assert await store.deregister_worker("worker_py") is True
    assert await store.deregister_worker("missing_worker") is False
    assert await store.list_workers(status="online") == []

    all_workers = await store.list_workers()
    assert [(w.worker_id, w.status) for w in all_workers] == [
        ("worker_py", "offline"),
        ("worker_ts", "offline"),
    ]

    with pytest.raises(JobLoomError, match="not_found"):
        await store.heartbeat_worker("nonexistent")


@pytest.mark.asyncio
async def test_C32_shared_concurrency_key_cap(case: Case):
    """C32: Shared concurrency_key enforces max_concurrency without starving unrelated keys."""
    store = case.store
    rl = await store.set_resource_limit("site:a", max_concurrency=1)
    assert isinstance(rl, ResourceLimit)
    assert (
        rl.resource_key == "site:a"
        and rl.max_concurrency == 1
        and rl.min_interval_ms is None
    )

    a1 = await case.enqueue("fetch", concurrency_key="site:a", priority=10)
    a2 = await case.enqueue("fetch", concurrency_key="site:a", priority=10)
    b1 = await case.enqueue("fetch", concurrency_key="site:b", priority=0)

    (att_a1,) = await case.claim("a", limit=1)
    assert att_a1.job.id in {a1.id, a2.id}
    other_a_id = a2.id if att_a1.job.id == a1.id else a1.id

    # Saturated site:a must not starve site:b.
    (att_b1,) = await case.claim("b", limit=1)
    assert att_b1.job.id == b1.id

    # Only the remaining site:a job is pending, still blocked.
    assert await case.claim("b", limit=1) == []

    # Completing the running site:a job releases the concurrency slot.
    await store.complete(*att_a1.owner)
    (att_a2,) = await case.claim("b", limit=1)
    assert att_a2.job.id == other_a_id

    assert (await store.get_job(att_a1.job.id)).status == "completed"
    assert (await store.get_job(other_a_id)).status == "running"
    assert (await store.get_job(b1.id)).status == "running"

    # Multi-item single claim also respects max_concurrency=1.
    a3 = await case.enqueue("fetch", concurrency_key="site:a", priority=5)
    a4 = await case.enqueue("fetch", concurrency_key="site:a", priority=5)
    c1 = await case.enqueue("fetch", concurrency_key="site:c", priority=1)
    await store.cancel_job(other_a_id)  # Cancel releases the concurrency slot too!
    claimed = await case.claim("a", limit=5)
    assert len(claimed) == 2
    assert claimed[0].job.id in {a3.id, a4.id}
    assert claimed[1].job.id == c1.id
    remaining_a_id = a4.id if claimed[0].job.id == a3.id else a3.id
    assert (await store.get_job(remaining_a_id)).status == "pending"


@pytest.mark.asyncio
async def test_C33_shared_concurrency_min_interval(case: Case):
    """C33: Shared concurrency_key enforces min_interval_ms against the store clock."""
    store = case.store
    interval = 5000 if case.clock is not None else 200
    rl = await store.set_resource_limit("site:paced", min_interval_ms=interval)
    assert rl.min_interval_ms == interval and rl.max_concurrency is None

    p1 = await case.enqueue("fetch", concurrency_key="site:paced")
    p2 = await case.enqueue("fetch", concurrency_key="site:paced")

    # Even with limit=2, only one paced job can be claimed initially due to min_interval_ms.
    claimed = await case.claim("a", limit=2)
    assert len(claimed) == 1 and claimed[0].job.id in {p1.id, p2.id}
    att1 = claimed[0]
    other_p_id = p2.id if att1.job.id == p1.id else p1.id
    await store.complete(*att1.owner)

    # Before interval elapses, the second paced job cannot be claimed.
    loaded = await store.get_resource_limit("site:paced")
    assert loaded is not None and loaded.next_allowed_at is not None
    if case.clock is not None:
        await case.at(1000)
        assert await case.claim("b", limit=1) == []
        await case.at(interval)
    else:
        assert await case.claim("b", limit=1) == []
        await case.until(loaded.next_allowed_at + 5)

    (att2,) = await case.claim("b", limit=1)
    assert att2.job.id == other_p_id
    assert (await store.get_job(att1.job.id)).status == "completed"
    assert (await store.get_job(other_p_id)).status == "running"


@pytest.mark.asyncio
async def test_resource_limit_crud_and_run_preservation(case: Case):
    """Verify ResourceLimit CRUD and concurrency_key preservation across Runs."""
    store = case.store
    app = JobLoom(store)

    # Validation errors.
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.set_resource_limit("site:bad")
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.set_resource_limit("site:bad", max_concurrency=0)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.set_resource_limit("site:bad", min_interval_ms=-1)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.set_resource_limit("", max_concurrency=1)

    await app.set_resource_limit("site:z", max_concurrency=2, min_interval_ms=0)
    await app.set_resource_limit("site:a", max_concurrency=1, min_interval_ms=500)
    assert [r.resource_key for r in await app.list_resource_limits()] == [
        "site:a",
        "site:z",
    ]
    assert (await app.get_resource_limit("site:missing")) is None
    assert await app.delete_resource_limit("site:missing") is False
    assert await app.delete_resource_limit("site:z") is True
    assert await app.get_resource_limit("site:z") is None

    # Preserve concurrency_key across submit_run, clone_run, rerun_failed, enqueue_batch.
    batch = await app.enqueue_batch(
        [
            EnqueueRequest("fetch", {"i": 1}, concurrency_key="batch:key"),
            EnqueueRequest("fetch", {"i": 2}, concurrency_key=""),
        ]
    )
    assert batch[0].concurrency_key == "batch:key"
    assert batch[1].concurrency_key is None

    run = await app.submit_run(
        "crawl",
        [
            RunItem(payload_json={"n": 1}, item_key="k1", concurrency_key="origin:x"),
            {"payload_json": {"n": 2}, "item_key": "k2", "concurrency_key": "origin:y"},
        ],
        max_attempts=1,
    )
    members = {j.item_key: j for j in await store.list_jobs(run_id=run.id)}
    assert members["k1"].concurrency_key == "origin:x"
    assert members["k2"].concurrency_key == "origin:y"

    # Fail k1 so we can test rerun_failed.
    (c1,) = await store.claim("w1", accepted_job_types=["crawl"], limit=1)
    await store.fail_or_retry(*c1.owner, error_code="bad_input", error_message="bad")

    cloned = await app.clone_run(run.id)
    cloned_members = {j.item_key: j for j in await store.list_jobs(run_id=cloned.id)}
    assert cloned_members["k1"].concurrency_key == "origin:x"
    assert cloned_members["k2"].concurrency_key == "origin:y"

    rerun = await app.rerun_failed(run.id)
    rerun_members = await store.list_jobs(run_id=rerun.id)
    assert len(rerun_members) == 1
    assert rerun_members[0].concurrency_key == members[c1.job.item_key].concurrency_key


@pytest.mark.asyncio
async def test_C34_handler_phase_and_custom_error_code(case: Case):
    """C34: Fenced phase updates and PermanentError/RetryAfterError ergonomics."""
    store = case.store
    # 1. Direct backend C34 sequence.
    j = await case.enqueue("fetch", max_attempts=3)
    (att,) = await case.claim("w1", limit=1, lease_ms=1000)
    await store.heartbeat(*att.owner, phase="page_3_of_10", lease_ms=1000)
    await store.fail_or_retry(
        *att.owner, error_code="auth_required", error_message="credentials expired"
    )
    saved = await store.get_job(j.id)
    (attempt_row,) = await store.list_attempts(j.id)
    assert (saved.status, saved.attempts, saved.phase, saved.last_error_code) == (
        "dead",
        1,
        "page_3_of_10",
        "auth_required",
    )
    assert (attempt_row.status, attempt_row.phase, attempt_row.error_code) == (
        "failed",
        "page_3_of_10",
        "auth_required",
    )

    # 2. Runtime async handler: set_phase + PermanentError(code=...).
    app = JobLoom(store, lease_ms=1000)

    @app.task("async_perm", retry=RetryPolicy(max_attempts=3))
    async def async_perm(job):
        await set_phase("page_3_of_10")
        # Idempotent repeat does not fail.
        await set_phase("page_3_of_10")
        raise PermanentError("credentials expired", code="auth_required")

    @app.task("sync_phase")
    def sync_phase(job):
        set_phase("parsing_html")
        ctx = current_context()
        ctx.enqueue_sync("followup", {"from": job.id})
        return {"parsed": True}

    @app.task("retry_after_task", retry=RetryPolicy(max_attempts=3))
    async def retry_after_task(job):
        await set_phase("calling_api")
        raise RetryAfterError(2500, "upstream 429", code="upstream.rate_limited")

    @app.task("followup")
    async def followup(job):
        return {"ok": True}

    p_job = (await app.enqueue("async_perm", max_attempts=3)).job
    assert await app.run_once() == 1
    p_saved = await store.get_job(p_job.id)
    (p_att,) = await store.list_attempts(p_job.id)
    assert p_saved.status == "dead" and p_saved.attempts == 1
    assert (
        p_saved.phase == "page_3_of_10" and p_saved.last_error_code == "auth_required"
    )
    assert p_att.status == "failed" and p_att.phase == "page_3_of_10"
    assert p_att.error_code == "auth_required"

    s_job = (await app.enqueue("sync_phase")).job
    assert await app.run_once() == 1
    s_saved = await store.get_job(s_job.id)
    (s_att,) = await store.list_attempts(s_job.id)
    assert s_saved.status == "completed" and s_saved.phase == "parsing_html"
    assert s_att.phase == "parsing_html"
    followups = await store.list_jobs(job_type="followup")
    assert len(followups) == 1 and followups[0].payload_json == {"from": s_job.id}
    assert await app.run_once() == 1
    assert (await store.get_job(followups[0].id)).status == "completed"

    r_job = (await app.enqueue("retry_after_task", max_attempts=3)).job
    before_ms = await store.now()
    assert await app.run_once() == 1
    r_saved = await store.get_job(r_job.id)
    (r_att,) = await store.list_attempts(r_job.id)
    assert r_saved.status == "retry_wait" and r_saved.attempts == 1
    assert r_saved.phase == "calling_api"
    assert r_saved.last_error_code == "upstream.rate_limited"
    assert r_saved.run_at >= before_ms + 2500
    assert r_att.status == "retry" and r_att.error_code == "upstream.rate_limited"


@pytest.mark.asyncio
async def test_C39_handler_phase_boundaries(case: Case):
    path = Path(__file__).resolve().parents[2] / "spec/v1/conformance/phase-labels.json"
    labels = json.loads(path.read_text(encoding="utf-8"))
    app = JobLoom(case.store)

    @app.task("phase_probe")
    async def probe(job):
        for label in labels["valid"]:
            await set_phase(label)
        for label in labels["invalid"]:
            with pytest.raises(JobLoomError, match="invalid_argument"):
                await set_phase(label)

    job = await case.enqueue("phase_probe")
    assert await app.run_once() == 1
    saved = await case.peer.get_job(job.id)
    (attempt,) = await case.peer.list_attempts(job.id)
    assert (saved.status, saved.attempts) == ("completed", 1)
    assert saved.phase == attempt.phase == labels["valid"][-1]
    for reviewed, expected in (([], None), (labels["valid"], saved.phase)):
        status, page, _ = await http(app.asgi(public_labels=reviewed), "/api/v1/jobs")
        assert status == 200 and page["jobs"][0].get("phase") == expected


@pytest.mark.asyncio
async def test_handler_context_validation_and_cancellation_signal():
    """Verify error_code/phase validation and cancellation signal on lease loss."""
    for bad_code in ("", "UPPER", "1bad", "has space", "a" * 65, "bad/code"):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            PermanentError("fail", code=bad_code)
        with pytest.raises(JobLoomError, match="invalid_argument"):
            RetryAfterError(100, "retry", code=bad_code)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        RetryAfterError(-1, "negative")
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        current_context()
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        set_phase("outside")

    app = JobLoom(lease_ms=120)
    entered = asyncio.Event()
    saw_cancel = asyncio.Event()
    validation_errors: list[str] = []

    @app.task("validate_phase")
    async def validate_phase_task(job):
        for bad_phase in ("", "   ", " padded ", "a" * 65, "line\nbreak", "null\x00"):
            try:
                await set_phase(bad_phase)
            except JobLoomError as exc:
                validation_errors.append(exc.code)
        return {"ok": True}

    @app.task("cancel_watch")
    def cancel_watch(job):
        ctx = current_context()
        entered.set()
        deadline = time.monotonic() + 2.0
        while not ctx.is_cancelled and time.monotonic() < deadline:
            ctx.cancel_event.wait(0.02)
        if ctx.is_cancelled:
            saw_cancel.set()
        return {"done": True}

    await app.enqueue("validate_phase")
    assert await app.run_once() == 1
    assert validation_errors == ["invalid_argument"] * 6

    j = (await app.enqueue("cancel_watch")).job
    runner = asyncio.create_task(app.run_once())
    await asyncio.wait_for(entered.wait(), 1.0)
    await app.backend.cancel_job(j.id)
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await asyncio.wait_for(runner, 2.0)
    await asyncio.wait_for(saw_cancel.wait(), 1.0)


@pytest.mark.asyncio
async def test_runtime_auto_registers_renews_and_deregisters_worker():
    """JobLoom.start() registers worker presence, renews on lease/3, deregisters on shutdown."""
    db = MemoryBackend()
    app = JobLoom(
        db,
        service_name="crawler",
        instance_id="worker_auto_1",
        queues=["bulk", "interactive"],
        concurrency=3,
        lease_ms=180,
        poll_interval_ms=50,
        worker_metadata={"version": "1.2.3", "runtime": "python"},
    )

    @app.task("fetch.page")
    async def fetch_page(job):
        return {"ok": True}

    stop = asyncio.Event()
    task = asyncio.create_task(app.start(stop))
    try:
        # Wait until registered and heartbeat refreshes at least once (lease/3 = 60ms).
        await asyncio.sleep(0.03)
        workers = await app.list_workers()
        assert len(workers) == 1
        first = workers[0]
        assert first.worker_id == "worker_auto_1"
        assert first.service_name == "crawler"
        assert first.queues == ["bulk", "interactive"]
        assert first.job_types == ["fetch.page"]
        assert first.concurrency == 3
        assert first.status == "online"
        assert first.metadata_json == {"version": "1.2.3", "runtime": "python"}

        await asyncio.sleep(0.10)
        refreshed = (await app.list_workers())[0]
        assert refreshed.started_at == first.started_at
        assert refreshed.last_heartbeat_at > first.last_heartbeat_at
        assert refreshed.expires_at > first.expires_at
    finally:
        stop.set()
        await asyncio.wait_for(task, 2.0)

    after = (await app.list_workers())[0]
    assert after.status == "offline"


@pytest.mark.asyncio
async def test_asgi_workers_auth_filtering_and_query_validation():
    """GET /api/v1/workers enforces ops:read, strict query validation, and sanitization."""
    clock = Clock(T0)
    db = MemoryBackend(clock=clock)
    await db.upsert_worker(
        "w_b",
        service_name="svc",
        queues=["bulk"],
        job_types=["crawl.b"],
        concurrency=2,
        metadata_json={"token": "SECRET_META"},
        ttl_ms=500,
    )
    await db.upsert_worker(
        "w_a",
        service_name="svc",
        queues=["interactive", "bulk"],
        job_types=["crawl.a"],
        concurrency=1,
        ttl_ms=2000,
    )
    clock.ms += 600  # w_b expires -> projects as offline

    token = secrets.token_urlsafe()
    read_app = ASGIApp(db, authorize=bearer_auth(token, ("ops:read",)))
    control_only = ASGIApp(db, authorize=bearer_auth(token, ("ops:control",)))

    # Authorization checks precede query validation and storage reads.
    assert (await http(read_app, "/api/v1/workers?limit=5"))[0] == 401
    assert (await http(control_only, "/api/v1/workers?limit=5", token=token))[0] == 403

    # Full inventory ordered by worker_id ASC with trailing ? allowed and no next_cursor.
    code, body, _ = await http(read_app, "/api/v1/workers?", token=token)
    assert code == 200 and "next_cursor" not in body
    assert [(w["worker_id"], w["status"]) for w in body["workers"]] == [
        ("w_a", "online"),
        ("w_b", "offline"),
    ]
    assert "SECRET_META" not in json.dumps(body)
    assert "metadata_json" not in json.dumps(body)

    # Conjunctive filters.
    code, body, _ = await http(
        read_app,
        "/api/v1/workers?queue=bulk&status=online&job_type=crawl.a",
        token=token,
    )
    assert code == 200 and [w["worker_id"] for w in body["workers"]] == ["w_a"]

    code, body, _ = await http(read_app, "/api/v1/workers?status=offline", token=token)
    assert code == 200 and [w["worker_id"] for w in body["workers"]] == ["w_b"]

    # Reject unknown, duplicate, empty, or invalid query parameters with 400.
    for bad_query in (
        "limit=10",
        "cursor=abc",
        "extra=PRIVATE",
        "status=online&status=offline",
        "queue=a&queue=b",
        "job_type=x&job_type=y",
        "status=unknown",
        "queue=",
        "status=",
        "&",
    ):
        code, err, _ = await http(read_app, "/api/v1/workers?" + bad_query, token=token)
        assert code == 400 and err["code"] == "invalid_argument"
        assert "PRIVATE" not in json.dumps(err)


def test_redis_wire_codecs_for_workers_and_resource_limits():
    """Verify Redis wire encoding/decoding for concurrency_key, workers, and resource limits."""
    req = EnqueueRequest("fetch", {"x": 1}, concurrency_key="site:a").normalized()
    assert wire.job_input(req)["concurrency_key"] == "site:a"
    assert wire.job_input(req, member=True)["concurrency_key"] == "site:a"

    raw_worker = {
        "worker_id": "worker_1",
        "service_name": "ingest",
        "queues_json": '["bulk"]',
        "job_types_json": '["fetch"]',
        "concurrency": 2,
        "metadata_json": '{"lang":"python"}',
        "status": "online",
        "started_at": T0,
        "last_heartbeat_at": T0 + 10,
        "expires_at": T0 + 30010,
        "updated_at": T0 + 10,
    }
    decoded_worker = wire.decode(
        json.dumps({"data": raw_worker}).encode(), "upsert_worker", wire.worker
    )
    assert decoded_worker.worker_id == "worker_1"
    assert decoded_worker.queues == ["bulk"]
    assert decoded_worker.job_types == ["fetch"]
    assert decoded_worker.metadata_json == {"lang": "python"}

    raw_limit = {
        "resource_key": "site:a",
        "max_concurrency": 3,
        "min_interval_ms": 1000,
        "next_allowed_at": T0 + 1000,
        "updated_at": T0,
    }
    decoded_limit = wire.decode(
        json.dumps({"data": raw_limit}).encode(),
        "upsert_resource_limit",
        wire.resource_limit_required,
    )
    assert decoded_limit.resource_key == "site:a"
    assert decoded_limit.max_concurrency == 3
    assert decoded_limit.min_interval_ms == 1000
    assert decoded_limit.next_allowed_at == T0 + 1000

    assert (
        wire.decode(b'{"data":null}', "get_resource_limit", wire.resource_limit) is None
    )
    assert wire.decode(b'{"data":[]}', "list_workers", wire.many(wire.worker)) == []
    with pytest.raises(JobLoomError, match="internal_error"):
        wire.decode(
            json.dumps({"data": {**raw_worker, "extra": 1}}).encode(),
            "list_workers",
            wire.worker,
        )
