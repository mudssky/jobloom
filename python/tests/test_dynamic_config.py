"""M7 dynamic configuration, hot runtime controls, and backend-aware defaults."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from jobloom import (
    BackendMode,
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    bearer_auth,
)

from .support import Case, http


@pytest.mark.asyncio
async def test_C35_dynamic_config_layered_merge(case: Case):
    backend = case.store
    app = JobLoom(backend, service_name="ingest", instance_id="w1")
    e1 = await app.upsert_config(
        "global",
        "default",
        {"max_pages": 5, "timeout_ms": 3000, "nested": {"a": 1, "b": 2}},
        namespace="crawler",
        updated_by="ops",
    )
    assert e1.revision == 1 and e1.updated_by == "ops"
    await app.upsert_config(
        "service",
        "ingest",
        {"max_pages": 10, "nested": {"b": 3}},
        namespace="crawler",
    )
    await app.upsert_config("worker", "w1", {"timeout_ms": None}, namespace="crawler")
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await app.upsert_config(
            "global",
            "default",
            {"max_pages": 6},
            namespace="crawler",
            expected_revision=99,
        )
    eff = await JobLoom(
        case.peer, service_name="ingest", instance_id="w1"
    ).get_effective_config("crawler")
    assert eff.config == {"max_pages": 10, "nested": {"a": 1, "b": 3}}
    assert await app.delete_config("worker", "w1", namespace="crawler") is True

    await app.upsert_config("global", "default", {"draining": True})
    for patch, expected in (
        ({}, {"draining": True}),
        ({"draining": None}, {}),
        ({"draining": False}, {"draining": False}),
    ):
        await app.upsert_config("queue", "bulk", patch)
        assert (await app.get_effective_config(queue="bulk")).config == expected
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await backend.get_config("queue", "  ", namespace="runtime")
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await backend.delete_config("global", " ", namespace="runtime")

    # Two writers both expecting absence: only one may create the first revision.
    peer = JobLoom(case.peer)
    outcomes = await asyncio.gather(
        *(
            writer.upsert_config("queue", "new", {}, expected_revision=0)
            for writer in (app, peer)
        ),
        return_exceptions=True,
    )
    assert (
        sum(
            isinstance(r, JobLoomError) and r.code == "invalid_state_transition"
            for r in outcomes
        )
        == 1
    )
    assert sum(getattr(r, "revision", None) == 1 for r in outcomes) == 1


@pytest.mark.asyncio
async def test_C36_dynamic_config_schema_and_secret_guard(case: Case):
    app = JobLoom(case.store)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.register_config_schema("runtime", {"type": "object"})

    await app.register_config_schema(
        "crawler",
        {
            "type": "object",
            "additionalProperties": False,
            "required": ["max_pages"],
            "properties": {
                "max_pages": {"type": "integer", "minimum": 1, "maximum": 100},
                "mode": {"type": "string", "enum": ["fast", "polite"]},
            },
        },
        description="Crawler defaults",
    )

    for bad_ns, bad_cfg in (
        ("crawler", {"max_pages": 200}),
        ("crawler", {"max_pages": 10, "unknown": True}),
        ("crawler", {"mode": "fast"}),
        ("runtime", {"local_limit": 0}),
        ("custom", {"api_key": "secret"}),
        ("custom", {"nested": {"password": "123"}}),
        ("custom", {"cookie": "sid=abc"}),
        ("custom", {"header": "Bearer tok"}),
        ("custom", {"dsn": "postgres://example:***@example.invalid/db"}),
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.upsert_config("global", "default", bad_cfg, namespace=bad_ns)

    entry = await app.upsert_config(
        "global", "default", {"max_pages": 20, "mode": "polite"}, namespace="crawler"
    )
    assert entry.revision == 1
    # Sparse worker override may omit required global keys.
    await app.upsert_config("worker", "w1", {"mode": "fast"}, namespace="crawler")
    schemas = await app.list_config_schemas()
    assert [s.namespace for s in schemas] == ["crawler", "runtime"]
    sample = (
        Path(__file__).resolve().parents[2] / "spec/v1/conformance/runtime-schema.json"
    )
    assert schemas[1].schema_json == json.loads(sample.read_bytes())
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await case.store.upsert_config_schema("runtime", {})
    for ns in ("runtime", "crawler"):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await case.store.upsert_config(
                "global", "default", {"max_pages": 101}, namespace=ns
            )


@pytest.mark.asyncio
async def test_C37_runtime_global_limit_draining_and_hot_reload(case: Case):
    store = case.store
    app = JobLoom(
        store,
        service_name="svc",
        concurrency=2,
        poll_interval_ms=20,
        lease_ms=300,
    )
    # 1. Atomic global_limit enforced across workers.
    await app.upsert_config("queue", "default", {"global_limit": 1})
    await store.enqueue(EnqueueRequest(job_type="work"))
    await store.enqueue(EnqueueRequest(job_type="work"))
    c1 = await store.claim("w1", queue="default", limit=2)
    assert len(c1) == 1
    assert await case.peer.claim("w2", queue="default", limit=1) == []
    await store.complete(*c1[0].owner)
    c2 = await case.peer.claim("w2", queue="default", limit=1)
    assert len(c2) == 1
    await store.complete(*c2[0].owner)

    # 2. Live draining + on_config_change hot reload.
    seen_configs = []
    app.on_config_change("crawler", lambda eff: seen_configs.append(eff.config))
    processed = []

    @app.task("work")
    async def handle(_payload):
        processed.append(1)

    await app.upsert_config("service", "svc", {"draining": True, "local_limit": 1})
    stop = asyncio.Event()
    runner = asyncio.create_task(app.start(stop))
    try:
        await app.enqueue("work", {})
        await asyncio.sleep(0.12)
        assert processed == []

        await app.upsert_config(
            "global", "default", {"max_pages": 12}, namespace="crawler"
        )
        await app.upsert_config("service", "svc", {"draining": False, "local_limit": 2})
        for _ in range(40):
            if processed and seen_configs and seen_configs[-1] == {"max_pages": 12}:
                break
            await asyncio.sleep(0.05)
        assert len(processed) == 1
        assert seen_configs[-1] == {"max_pages": 12}
    finally:
        stop.set()
        await runner


@pytest.mark.asyncio
@pytest.mark.parametrize("override", [None, False])
async def test_queue_can_release_inherited_draining(override):
    store = MemoryBackend()
    app = JobLoom(store, concurrency=1, poll_interval_ms=20, lease_ms=300)
    await app.upsert_config("global", "default", {"draining": True})
    await app.upsert_config("queue", "default", {})
    processed = asyncio.Event()

    @app.task("work")
    async def handle(_):
        processed.set()

    async def wait_for_draining():
        while not await app.list_workers(status="draining"):
            await asyncio.sleep(0.01)

    stop = asyncio.Event()
    runner = asyncio.create_task(app.start(stop))
    try:
        job = (await app.enqueue("work", {})).job
        await asyncio.wait_for(wait_for_draining(), 3)
        assert (await store.get_job(job.id)).status == "pending"
        assert not processed.is_set()
        await app.upsert_config("queue", "default", {"draining": override})
        await asyncio.wait_for(processed.wait(), 3)
    finally:
        stop.set()
        await runner
    assert (await store.get_job(job.id)).status == "completed"


@pytest.mark.asyncio
async def test_C38_backend_aware_runtime_defaults(case: Case):
    store = case.store
    app = JobLoom(store)
    expected = {
        BackendMode.MEMORY: (250, 1000),
        BackendMode.SQLITE: (750, 2000),
        BackendMode.POSTGRES: (2000, 2000),
        BackendMode.REDIS: (500, 2000),
    }
    assert (app.poll_interval_ms, app.scheduler_interval_ms) == expected[store.mode]
    explicit = JobLoom(store, poll_interval_ms=123, scheduler_interval_ms=456)
    assert explicit.poll_interval_ms == 123 and explicit.scheduler_interval_ms == 456

    minimum_ttl = app.scheduler_interval_ms * 3
    assert (
        JobLoom(store, leader_ttl_ms=minimum_ttl).scheduler_interval_ms
        == app.scheduler_interval_ms
    )
    with pytest.raises(
        JobLoomError, match=rf"leader_ttl_ms.*{minimum_ttl}.*scheduler_interval_ms"
    ) as err:
        JobLoom(store, leader_ttl_ms=minimum_ttl - 1)
    assert err.value.code == "invalid_argument"
    assert (
        JobLoom(
            store, leader_ttl_ms=3000, scheduler_interval_ms=1000
        ).scheduler_interval_ms
        == 1000
    )

    if store.mode == BackendMode.POSTGRES:
        async with await case.database.open(enable_listen_notify=False) as polling:
            app = JobLoom(polling)
            assert app.poll_interval_ms == 1000 and app.scheduler_interval_ms == 2000
            # A polling writer must still wake an independent listener.
            store.wakeup_event.clear()
            await app.upsert_config("queue", "ping", {"local_limit": 2})
            await asyncio.wait_for(store.wakeup_event.wait(), 2)
            store.wakeup_event.clear()
            assert await app.delete_config("queue", "ping")
            await asyncio.wait_for(store.wakeup_event.wait(), 2)
    if store.mode == BackendMode.SQLITE:
        store.wakeup_event.clear()
        await store.enqueue(EnqueueRequest(job_type="ping"))
        assert store.wakeup_event.is_set()


@pytest.mark.asyncio
async def test_ops_config_read_only_and_secret_rejection():
    app = JobLoom(MemoryBackend())
    ro = app.asgi()

    async def post(handler, config, token=None):
        status, _, _ = await http(
            handler,
            "/api/v1/configs",
            method="POST",
            token=token,
            body=json.dumps(
                {
                    "scope_type": "global",
                    "scope_id": "default",
                    "namespace": "app",
                    "config": config,
                }
            ).encode(),
            headers=[(b"content-type", b"application/json")],
        )
        return status

    assert await post(ro, {"global_limit": 2}) == 403
    rw = app.asgi(
        writes=True,
        authorize=bearer_auth("tok123", ("ops:read", "ops:control")),
    )
    assert await post(rw, {"password": "bad"}, "tok123") == 400


@pytest.mark.asyncio
async def test_reload_same_revision_and_raise_real_worker_capacity():
    app = JobLoom(MemoryBackend(), concurrency=1, lease_ms=450, poll_interval_ms=60_000)
    entered = asyncio.Queue()
    release = asyncio.Event()
    changed = asyncio.Queue()
    app.on_config_change("runtime", changed.put_nowait)

    @app.task("held")
    async def hold(payload):
        await entered.put(payload)
        await release.wait()

    await app.upsert_config("global", "default", {"local_limit": 1})
    for n in range(2):
        await app.enqueue("held", {"n": n})
    stop = asyncio.Event()
    runner = asyncio.create_task(app.start(stop))
    try:
        initial = await asyncio.wait_for(changed.get(), 2)
        await asyncio.wait_for(entered.get(), 2)
        assert entered.empty()
        # The two rows have the same revision, but the effective limit changed.
        await app.delete_config("global", "default")
        await app.upsert_config("global", "default", {"local_limit": 2})
        updated = await asyncio.wait_for(changed.get(), 2)
        assert initial.revision == updated.revision == 1
        assert updated.config == {"local_limit": 2}
        await asyncio.wait_for(entered.get(), 2)
    finally:
        release.set()
        stop.set()
        await runner


@pytest.mark.asyncio
async def test_nested_schema_validation_and_private_runtime_schema():
    from jobloom import BUILTIN_RUNTIME_SCHEMA

    app = JobLoom()
    for invalid in (
        {"properties": {"page": {"type": "integer", "minimum": "1"}}},
        {"properties": {"page": {"type": ["integer"]}}},
        {"required": [1]},
        {"properties": {"nested": {"properties": {"cookie": {"type": "string"}}}}},
        {
            "properties": {
                "proxy": {"type": "string", "default": "redis://:***@example.invalid"}
            }
        },
        {"properties": {"mode": {"enum": []}}},
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.register_config_schema("app", invalid)
    nested = {
        "type": "object",
        "required": ["count"],
        "properties": {"count": {"type": "integer"}},
    }
    await app.register_config_schema("app", {"properties": {"nested": nested}})
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.upsert_config("global", "default", {"nested": {}}, namespace="app")
    await app.upsert_config("worker", "w", {"nested": {}}, namespace="app")
    original = BUILTIN_RUNTIME_SCHEMA["properties"]["local_limit"]["minimum"]
    try:
        BUILTIN_RUNTIME_SCHEMA["properties"]["local_limit"]["minimum"] = 0
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.upsert_config("global", "default", {"local_limit": 0})
    finally:
        BUILTIN_RUNTIME_SCHEMA["properties"]["local_limit"]["minimum"] = original


@pytest.mark.asyncio
async def test_ops_config_rejects_ambiguous_targets_before_mutation():
    app = JobLoom()
    rw = app.asgi(writes=True, authorize=bearer_auth("ops", ("ops:control",)))
    target = {"scope_type": "global", "scope_id": "default", "config": {}}
    for patch in (
        {"scope_id": ""},
        {"scope_id": None},
        {"namespace": False},
        {"namespace": ""},
        {"config": "{}"},
        {"expected_revision": None},
        {"updated_by": "x" * 256},
        {"updated_by": None},
        {"config": []},
    ):
        status, _, _ = await http(
            rw,
            "/api/v1/configs",
            method="POST",
            token="ops",
            body=json.dumps({**target, **patch}).encode(),
            chunk=12,
        )
        assert status == 400, patch.keys()
    assert await app.list_configs() == []
    for expected in (200, 409):
        status, _, _ = await http(
            rw,
            "/api/v1/configs",
            method="POST",
            token="ops",
            body=json.dumps({**target, "expected_revision": 0}).encode(),
        )
        assert status == expected
    status, _, _ = await http(
        rw,
        "/api/v1/configs/delete",
        method="POST",
        token="ops",
        body=b'{"scope_type":"global","scope_id":"default","namespace":null}',
    )
    assert status == 400 and len(await app.list_configs()) == 1
