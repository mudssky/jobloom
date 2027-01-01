"""ASGI 3.0 adapter. No server, framework, startup I/O or implicit writes."""

from __future__ import annotations

import inspect
import json
import re
from collections.abc import Awaitable, Callable, Collection
from hmac import compare_digest
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, unquote_to_bytes

from . import views
from .config import (
    CONFIG_SCOPE_TYPES,
    RUNTIME_NAMESPACE,
    builtin_runtime_config_schema,
    valid_config_namespace,
)
from .errors import JobLoomError, fail, require
from .models import JOB_STATES, RUN_STATES, WORKER_STATUSES, valid_id, valid_text
from .store import OpsReader

if TYPE_CHECKING:
    from .runtime import JobLoom

Scope = dict[str, Any]
Authorize = Callable[[Scope, str], bool | Awaitable[bool]]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]

READ, CONTROL, REPLAY = "ops:read", "ops:control", "ops:replay"
_LISTS = {
    "jobs": ("list_jobs", "job", "jobs", ("queue", "job_type", "status", "run_id")),
    "runs": ("list_runs", "run", "runs", ("status",)),
    "jobs/{id}/attempts": ("list_attempts", "attempt", "attempts", ()),
    "schedules/{id}/runs": ("list_schedule_runs", "execution", "runs", ()),
}
_READS = {
    "health",
    "queues/stats",
    "schedules",
    "workers",
    "configs",
    "config-schemas",
    *_LISTS,
}
_WRITES = {
    "jobs/{id}/cancel": (CONTROL, "cancel_job", "job", 200),
    "jobs/{id}/retry": (REPLAY, "retry_dead_job", "job", 200),
    "jobs/retry-batch": (REPLAY, "batch", "batch", 200),
    "runs/{id}/pause": (CONTROL, "pause_run", "run", 200),
    "runs/{id}/resume": (CONTROL, "resume_run", "run", 200),
    "runs/{id}/cancel": (CONTROL, "cancel_run", "run", 200),
    "runs/{id}/rerun-failed": (REPLAY, "rerun_failed", "run", 201),
    "runs/{id}/clone": (REPLAY, "clone_run", "run", 201),
    "schedules/{id}/pause": (CONTROL, "pause_schedule", "schedule", 200),
    "schedules/{id}/resume": (CONTROL, "resume_schedule", "schedule", 200),
    "schedules/{id}/run": (CONTROL, "accept_schedule_now", "execution", 202),
    "configs": (CONTROL, "upsert_config", "config", 200),
    "configs/delete": (CONTROL, "delete_config", "config_delete", 200),
}
_ESCAPE = re.compile(rb"%(?![0-9a-fA-F]{2})")


def _headers(scope: Scope, name: bytes) -> list[bytes]:
    return [v for k, v in scope.get("headers", ()) if k.lower() == name]


def bearer_auth(token: str, scopes: Collection[str] = (READ,)) -> Authorize:
    """Build a fixed host-side authorizer with independent grants and no cookie auth."""
    require(
        isinstance(token, str)
        and re.fullmatch(r"[a-zA-Z0-9._~+/-]+=*", token) is not None
    )
    expected = token.encode("ascii")
    grants = frozenset(scopes)
    require(grants <= {READ, CONTROL, REPLAY})

    def authorize(scope: Scope, permission: str) -> bool:
        headers = _headers(scope, b"authorization")
        require(len(headers) == 1, "unauthorized")
        scheme, _, credential = headers[0].partition(b" ")
        require(
            scheme.lower() == b"bearer" and compare_digest(expected, credential),
            "unauthorized",
        )
        return permission in grants

    return authorize


async def _authorize(
    authorize: Authorize | None, scope: Scope, permission: str
) -> None:
    require(authorize is not None, "forbidden")
    try:
        decision = authorize(scope, permission)
        if inspect.isawaitable(decision):
            decision = await decision
    except JobLoomError as exc:
        fail("unauthorized" if exc.code == "unauthorized" else "forbidden")
    except Exception:  # noqa: BLE001 - untrusted host policy fails closed
        fail("forbidden")
    require(decision is True, "forbidden")


async def _non_http(scope: Scope, receive: Receive, send: Send) -> None:
    if scope["type"] == "lifespan":
        while True:
            event = await receive()
            if event["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
    if scope["type"] == "websocket":
        await send({"type": "websocket.close", "code": 1008})
        return
    raise ValueError("unsupported ASGI scope")


def _headers_for(content_type: bytes) -> list[tuple[bytes, bytes]]:
    return [
        (b"content-type", content_type),
        (b"cache-control", b"no-store"),
        (b"x-content-type-options", b"nosniff"),
    ]


async def _respond(
    send: Send,
    status: int,
    body: bytes,
    content_type: bytes = b"application/json; charset=utf-8",
) -> None:
    headers = _headers_for(content_type)
    headers.append((b"content-length", str(len(body)).encode()))
    if status == 401:
        headers.append((b"www-authenticate", b"Bearer"))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


def _path(scope: Scope) -> tuple[str, str | None]:
    # ASGI servers can supply a full path or a path already stripped by
    # the parent router. Raw segment boundaries always win over decoded '/'.
    raw = scope.get("raw_path")
    if raw is not None:
        require(raw.startswith(b"/") and not _ESCAPE.search(raw))
        try:
            parts = [
                unquote_to_bytes(segment).decode("utf-8")
                for segment in raw.split(b"/")[1:]
            ]
        except UnicodeError:
            fail("invalid_argument")
    else:
        path = scope.get("path", "")
        require(path.startswith("/"))
        parts = path.split("/")[1:]
    root = scope.get("root_path", "").strip("/")
    if root:
        prefix = root.split("/")
        if parts[: len(prefix) + 2] == [*prefix, "api", "v1"]:
            parts = parts[len(prefix) :]
    require(parts[:2] == ["api", "v1"], "not_found")
    parts = parts[2:]
    require(all(valid_id(s) for s in parts))
    resource = None
    if len(parts) == 3:
        resource, parts[1] = parts[1], "{id}"
    return "/".join(parts), resource


def _query(raw: bytes, filters: tuple[str, ...]) -> dict[str, Any]:
    # Python 3.10 strict parse_qsl treats an empty query as an invalid field.
    if not raw:
        return {"limit": 51, "before": None}
    require(not _ESCAPE.search(raw))
    try:
        pairs = parse_qsl(
            raw.decode("ascii"),
            keep_blank_values=True,
            strict_parsing=True,
            errors="strict",
            max_num_fields=6,
        )
    except ValueError:
        fail("invalid_argument")
    params = dict(pairs)
    require(
        len(params) == len(pairs) and params.keys() <= {"limit", "cursor", *filters}
    )
    require(all(valid_text(v) for v in params.values()))
    value = params.pop("limit", "50")
    require(re.fullmatch(r"[1-9][0-9]{0,2}", value) is not None and int(value) <= 200)
    if "status" in params:
        require(params["status"] in (JOB_STATES if "queue" in filters else RUN_STATES))
    if "run_id" in params:
        require(valid_id(params["run_id"]))
    before = views.decode_cursor(params.pop("cursor")) if "cursor" in params else None
    return {**params, "limit": int(value) + 1, "before": before}


def _worker_query(raw: bytes) -> dict[str, str]:
    if not raw:
        return {}
    require(not _ESCAPE.search(raw))
    try:
        pairs = parse_qsl(
            raw.decode("ascii"),
            keep_blank_values=True,
            strict_parsing=True,
            errors="strict",
            max_num_fields=4,
        )
    except ValueError:
        fail("invalid_argument")
    params = dict(pairs)
    require(
        len(params) == len(pairs) and params.keys() <= {"status", "queue", "job_type"}
    )
    require(all(valid_text(v) for v in params.values()))
    if "status" in params:
        require(params["status"] in WORKER_STATUSES)
    return params


def _config_query(raw: bytes) -> dict[str, str]:
    if not raw:
        return {}
    require(not _ESCAPE.search(raw))
    try:
        pairs = parse_qsl(
            raw.decode("ascii"),
            keep_blank_values=True,
            strict_parsing=True,
            errors="strict",
            max_num_fields=4,
        )
    except ValueError:
        fail("invalid_argument")
    params = dict(pairs)
    require(
        len(params) == len(pairs)
        and params.keys() <= {"namespace", "scope_type", "scope_id"}
    )
    require(all(valid_text(v) for v in params.values()))
    if "namespace" in params:
        require(valid_config_namespace(params["namespace"]))
    if "scope_type" in params:
        require(params["scope_type"] in CONFIG_SCOPE_TYPES)
    return params


async def _json_object_body(scope: Scope, receive: Receive) -> dict[str, Any]:
    limit = 65536
    lengths = _headers(scope, b"content-length")
    if lengths:
        require(
            len(lengths) == 1
            and re.fullmatch(rb"[0-9]{1,8}", lengths[0]) is not None
            and int(lengths[0]) <= limit
        )
    require(not _headers(scope, b"content-encoding"))
    types = _headers(scope, b"content-type")
    if types:
        require(
            len(types) == 1
            and types[0].split(b";")[0].strip().lower() == b"application/json"
        )
    buf = bytearray()
    while True:
        msg = await receive()
        require(msg.get("type") == "http.request")
        chunk = msg.get("body", b"")
        require(len(buf) + len(chunk) <= limit)
        buf.extend(chunk)
        if not msg.get("more_body", False):
            break
    require(not lengths or len(buf) == int(lengths[0]))
    require(bool(buf))

    def unique(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in items:
            require(k not in out)
            out[k] = v
        return out

    try:
        data = json.loads(buf.decode("utf-8"), object_pairs_hook=unique)
    except (ValueError, RecursionError):
        fail("invalid_argument")
    require(isinstance(data, dict))
    return data


async def _body(scope: Scope, receive: Receive, batch: bool) -> list[str]:
    limit = 65536 if batch else 0
    lengths = _headers(scope, b"content-length")
    if lengths:
        require(
            len(lengths) == 1
            and re.fullmatch(rb"[0-9]{1,8}", lengths[0]) is not None
            and int(lengths[0]) <= limit
        )
    require(not _headers(scope, b"content-encoding"))
    types = _headers(scope, b"content-type")
    if batch and types:
        require(
            len(types) == 1
            and types[0].split(b";")[0].strip().lower() == b"application/json"
        )
    buf = bytearray()
    while True:
        msg = await receive()
        require(msg.get("type") == "http.request")
        chunk = msg.get("body", b"")
        require(len(buf) + len(chunk) <= limit)
        buf.extend(chunk)
        if not msg.get("more_body", False):
            break
    require(not lengths or len(buf) == int(lengths[0]))
    if not batch:
        return []

    # Distinguish a single object member from duplicate keys and array pairs.
    def unique(items: list[tuple[str, Any]]) -> dict[str, Any]:
        require(len(items) == 1 and items[0][0] == "job_ids")
        return dict(items)

    try:
        data = json.loads(buf.decode("utf-8"), object_pairs_hook=unique)
    except (ValueError, RecursionError):
        fail("invalid_argument")
    require(isinstance(data, dict))
    ids = data["job_ids"]
    require(isinstance(ids, list) and 1 <= len(ids) <= 100)
    require(all(valid_id(i) and len(i.encode()) <= 255 for i in ids))
    require(len(set(ids)) == len(ids))
    return ids


class ASGIApp:
    """Mount one Ops reader. Writes require a controller plus an explicit authorizer."""

    def __init__(
        self,
        reader: OpsReader,
        *,
        health: Callable[[], dict[str, Any]] | None = None,
        controller: JobLoom | None = None,
        writes: bool = False,
        authorize: Authorize | None = None,
        public_labels: Collection[str] = (),
    ):
        require(type(writes) is bool and (authorize is None or callable(authorize)))
        require(controller is None or controller.backend is reader)
        self.reader, self.controller = reader, controller
        self.health = health
        self.authorize, self.writes = authorize, writes
        self.labels = frozenset(
            v for v in public_labels if valid_text(v) and len(v) <= 64
        )

    async def _allow(self, scope: Scope, permission: str) -> None:
        if permission != READ:
            require(
                self.writes
                and self.controller is not None
                and self.authorize is not None,
                "forbidden",
            )
        if self.authorize is not None:
            await _authorize(self.authorize, scope, permission)

    async def _read(
        self, path: str, resource: str | None, query: bytes
    ) -> dict[str, Any]:
        if path in _LISTS:
            method, view, name, filters = _LISTS[path]
            params = _query(query, filters)
            args = [] if resource is None else [resource]
            rows = await getattr(self.reader, method)(*args, **params)
            limit = params["limit"] - 1
            result = {name: [views.row(view, v, self.labels) for v in rows[:limit]]}
            if len(rows) > limit:
                last = rows[limit - 1]
                at = last.created_at if view in ("job", "run") else last.started_at
                result["next_cursor"] = views.cursor(at, last.id)
            return result
        if path == "workers":
            params = _worker_query(query)
            return {
                "workers": [
                    views.worker_view(w)
                    for w in await self.reader.list_workers(**params)
                ]
            }
        if path == "configs":
            params = _config_query(query)
            require(hasattr(self.reader, "list_configs"), "backend_unavailable")
            return {
                "configs": [
                    views.config_view(c)
                    for c in await self.reader.list_configs(**params)
                ]
            }
        require(not query)
        if path == "config-schemas":
            require(hasattr(self.reader, "list_config_schemas"), "backend_unavailable")
            stored = await self.reader.list_config_schemas()
            by_ns = {s.namespace: s for s in stored}
            by_ns[RUNTIME_NAMESPACE] = builtin_runtime_config_schema()
            return {
                "schemas": [
                    views.config_schema_view(by_ns[k]) for k in sorted(by_ns)
                ]
            }
        if path == "health":
            if self.health is not None:
                return views.health_view(self.health())
            require(hasattr(self.reader, "mode"), "backend_unavailable")
            return views.health_view(
                {
                    "service_name": "local",
                    "instance_id": "reader",
                    "backend_mode": self.reader.mode,
                    "degraded": self.reader.degraded,
                    "leadership": "unavailable",
                }
            )
        if path == "queues/stats":
            return {
                "queues": [
                    views.row("queue", q, self.labels)
                    for q in await self.reader.queue_stats()
                ]
            }
        return {
            "schedules": [
                views.row("schedule", s, self.labels)
                for s in await self.reader.list_schedules()
            ]
        }

    async def _batch(self, ids: list[str]) -> dict[str, Any]:
        results = []
        for identifier in ids:
            try:
                await self.controller.backend.retry_dead_job(identifier)
                results.append({"id": identifier, "ok": True})
            except Exception as exc:  # noqa: BLE001 - independent per-item results
                _, error = views.problem(exc)
                results.append({"id": identifier, "ok": False, "error": error})
        return {"results": results}

    async def _dispatch(
        self, scope: Scope, receive: Receive
    ) -> tuple[int, dict[str, Any]]:
        path, resource = _path(scope)
        query = scope.get("query_string", b"")
        if scope.get("method") == "GET" and path in _READS:
            await self._allow(scope, READ)
            return 200, await self._read(path, resource, query)
        require(scope.get("method") == "POST" and path in _WRITES, "not_found")
        permission, operation, view, status = _WRITES[path]
        await self._allow(scope, permission)
        require(not query)
        if operation == "upsert_config":
            body = await _json_object_body(scope, receive)
            require(
                body.keys()
                <= {
                    "scope_type",
                    "scope_id",
                    "namespace",
                    "config",
                    "expected_revision",
                    "updated_by",
                }
            )
            require("scope_type" in body and "scope_id" in body and "config" in body)
            entry = await self.controller.upsert_config(
                body["scope_type"],
                body["scope_id"],
                body["config"],
                namespace=body.get("namespace") or RUNTIME_NAMESPACE,
                expected_revision=body.get("expected_revision"),
                updated_by=body.get("updated_by"),
            )
            return status, views.config_view(entry)
        if operation == "delete_config":
            body = await _json_object_body(scope, receive)
            require(body.keys() <= {"scope_type", "scope_id", "namespace"})
            require("scope_type" in body and "scope_id" in body)
            deleted = await self.controller.delete_config(
                body["scope_type"],
                body["scope_id"],
                namespace=body.get("namespace") or RUNTIME_NAMESPACE,
            )
            return status, {"deleted": deleted}
        ids = await _body(scope, receive, operation == "batch")
        if operation == "batch":
            return status, await self._batch(ids)
        if operation == "accept_schedule_now":
            row = await self.controller.accept_schedule_now(resource)
        else:
            row = await getattr(self.controller.backend, operation)(resource)
        return status, views.row(view, row, self.labels)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await _non_http(scope, receive, send)
        try:
            status, payload = await self._dispatch(scope, receive)
            body = json.dumps(
                payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode()
        except Exception as exc:  # noqa: BLE001 - never expose a host traceback
            status, payload = views.problem(exc)
            body = json.dumps(payload).encode()
        await _respond(send, status, body)
