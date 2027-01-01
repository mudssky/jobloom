"""M7 dynamic configuration, hot runtime controls, and backend-aware defaults."""

from __future__ import annotations

import asyncio
import json

import pytest

from jobloom import (
    BackendMode,
    EnqueueRequest,
    JobLoom,
    JobLoomError,
    MemoryBackend,
    bearer_auth,
)
from jobloom.sqlite import SQLiteBackend


@pytest.mark.asyncio
async def test_C35_dynamic_config_layered_merge(tmp_path):
    for backend in (
        MemoryBackend(),
        await SQLiteBackend.open(tmp_path / "c35.db", auto_migrate=True),
    ):
        try:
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
            await app.upsert_config(
                "worker", "w1", {"timeout_ms": None}, namespace="crawler"
            )
            with pytest.raises(JobLoomError, match="invalid_state_transition"):
                await app.upsert_config(
                    "global",
                    "default",
                    {"max_pages": 6},
                    namespace="crawler",
                    expected_revision=99,
                )
            eff = await app.get_effective_config("crawler")
            assert eff.config == {"max_pages": 10, "nested": {"a": 1, "b": 3}}
            assert await app.delete_config("worker", "w1", namespace="crawler") is True
        finally:
            if isinstance(backend, SQLiteBackend):
                await backend.close()


@pytest.mark.asyncio
async def test_C36_dynamic_config_schema_and_secret_guard():
    app = JobLoom(MemoryBackend())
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
        ("custom", {"dsn": "postgres://user:pass@localhost/db"}),
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.upsert_config("global", "default", bad_cfg, namespace=bad_ns)

    entry = await app.upsert_config(
        "global", "default", {"max_pages": 20, "mode": "polite"}, namespace="crawler"
    )
    assert entry.revision == 1
    # Sparse worker override may omit required global keys.
    await app.upsert_config(
        "worker", "w1", {"mode": "fast"}, namespace="crawler"
    )
    schemas = await app.list_config_schemas()
    assert [s.namespace for s in schemas] == ["crawler", "runtime"]


@pytest.mark.asyncio
async def test_C37_runtime_global_limit_draining_and_hot_reload(tmp_path):
    store = await SQLiteBackend.open(tmp_path / "c37.db", auto_migrate=True)
    try:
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
        assert await store.claim("w2", queue="default", limit=1) == []
        await store.complete(*c1[0].owner)
        c2 = await store.claim("w2", queue="default", limit=1)
        assert len(c2) == 1
        await store.complete(*c2[0].owner)

        # 2. Live draining + on_config_change hot reload.
        seen_configs = []
        app.on_config_change("crawler", lambda eff: seen_configs.append(eff.config))
        processed = []

        @app.task("work")
        async def handle(_payload):
            processed.append(1)

        await app.upsert_config(
            "service", "svc", {"draining": True, "local_limit": 1}
        )
        stop = asyncio.Event()
        runner = asyncio.create_task(app.start(stop))
        try:
            await app.enqueue("work", {})
            await asyncio.sleep(0.12)
            assert processed == []

            await app.upsert_config(
                "global", "default", {"max_pages": 12}, namespace="crawler"
            )
            await app.upsert_config(
                "service", "svc", {"draining": False, "local_limit": 2}
            )
            for _ in range(40):
                if processed and seen_configs:
                    break
                await asyncio.sleep(0.05)
            assert len(processed) == 1
            assert seen_configs[-1] == {"max_pages": 12}
        finally:
            stop.set()
            await runner
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_C38_backend_aware_runtime_defaults(tmp_path):
    mem_app = JobLoom(MemoryBackend())
    assert mem_app.poll_interval_ms == 250 and mem_app.scheduler_interval_ms == 1000

    sqlite_store = await SQLiteBackend.open(tmp_path / "c38.db", auto_migrate=True)
    try:
        sqlite_app = JobLoom(sqlite_store)
        assert (
            sqlite_app.poll_interval_ms == 750
            and sqlite_app.scheduler_interval_ms == 2000
        )
        assert sqlite_store.wakeup_event is not None
        sqlite_store.wakeup_event.clear()
        await sqlite_store.enqueue(EnqueueRequest(job_type="ping"))
        assert sqlite_store.wakeup_event.is_set()
    finally:
        await sqlite_store.close()

    class _StubBackend(MemoryBackend):
        def __init__(self, mode: BackendMode, notify: bool = False):
            super().__init__()
            self.mode = mode
            self.notify_enabled = notify

    pg_notify = JobLoom(_StubBackend(BackendMode.POSTGRES, notify=True))
    assert (
        pg_notify.poll_interval_ms == 2000
        and pg_notify.scheduler_interval_ms == 2000
    )

    pg_poll = JobLoom(_StubBackend(BackendMode.POSTGRES, notify=False))
    assert (
        pg_poll.poll_interval_ms == 1000 and pg_poll.scheduler_interval_ms == 2000
    )

    redis_app = JobLoom(_StubBackend(BackendMode.REDIS))
    assert (
        redis_app.poll_interval_ms == 500
        and redis_app.scheduler_interval_ms == 2000
    )

    # Explicit overrides always win.
    explicit = JobLoom(
        _StubBackend(BackendMode.POSTGRES, notify=True),
        poll_interval_ms=123,
        scheduler_interval_ms=456,
    )
    assert explicit.poll_interval_ms == 123 and explicit.scheduler_interval_ms == 456


@pytest.mark.asyncio
async def test_ops_config_read_only_and_secret_rejection():
    app = JobLoom(MemoryBackend())
    ro = app.asgi()

    async def call_asgi(asgi_app, method: str, path: str, body: bytes = b"", headers=()):
        sent = []
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {"type": "http.request", "body": body, "more_body": False}
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg):
            sent.append(msg)

        scope = {
            "type": "http",
            "method": method,
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": list(headers),
        }
        await asgi_app(scope, receive, send)
        status = sent[0]["status"]
        payload = json.loads(b"".join(m.get("body", b"") for m in sent[1:]))
        return status, payload

    status, _ = await call_asgi(
        ro,
        "POST",
        "/api/v1/configs",
        json.dumps(
            {"scope_type": "global", "scope_id": "default", "config": {"global_limit": 2}}
        ).encode(),
    )
    assert status == 403

    rw = app.asgi(
        writes=True,
        authorize=bearer_auth("tok123", ("ops:read", "ops:control")),
    )
    status, _ = await call_asgi(
        rw,
        "POST",
        "/api/v1/configs",
        json.dumps(
            {
                "scope_type": "global",
                "scope_id": "default",
                "namespace": "app",
                "config": {"password": "bad"},
            }
        ).encode(),
        headers=[(b"authorization", b"Bearer tok123"), (b"content-type", b"application/json")],
    )
    assert status == 400
