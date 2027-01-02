"""ASGI 3.0 adapter. No server, framework, startup I/O or implicit writes."""

from __future__ import annotations

import asyncio
import inspect
import json
import re
from collections.abc import Awaitable, Callable, Collection
from datetime import datetime
from hmac import compare_digest
from itertools import pairwise
from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import parse_qsl, unquote_to_bytes

from . import views
from .calendar import instant, stamp
from .config import (
    CONFIG_SCOPE_TYPES,
    RUNTIME_NAMESPACE,
    builtin_runtime_config_schema,
    is_sensitive_key,
    reject_sensitive_config,
    valid_config_namespace,
)
from .contracts import ScheduleDef
from .dispatch import MAX_INPUT, StoredPayload
from .errors import JobLoomError, fail, require, safe_label, validate_error_code
from .governance import ReplayTarget, paced_targets
from .models import (
    JOB_STATES,
    RUN_STATES,
    WORKER_STATUSES,
    EnqueueTarget,
    check_int,
    valid_id,
    valid_text,
)
from .store import OpsReader

if TYPE_CHECKING:
    from .runtime import JobLoom

Scope = dict[str, Any]
Authorize = Callable[[Scope, str], bool | Awaitable[bool]]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]

READ, CONTROL, REPLAY = "ops:read", "ops:control", "ops:replay"
MAINTENANCE = "ops:maintenance"
DISPATCH = "ops:dispatch"
_RESERVED_INPUT = frozenset(
    "command exec executable script shell url endpoint destination jobid lease leaseid leasems "
    "dedupkey concurrencykey resourcekey businesskey submissionid credentials".split()
)


class _ListSpec(NamedTuple):
    method: str
    view: str
    name: str
    cursor_field: str
    filters: tuple[str, ...] = ()
    statuses: tuple[str, ...] = ()


_LISTS = {
    "queues/pauses": _ListSpec(
        "list_queue_pauses", "pause", "pauses", "paused_at", ("queue",)
    ),
    "jobs/dead": _ListSpec(
        "preview_dead_jobs",
        "dead",
        "jobs",
        "finished_at",
        ("queue", "job_type", "error_code", "finished_from", "finished_before"),
    ),
    "jobs": _ListSpec(
        "list_jobs",
        "job",
        "jobs",
        "created_at",
        ("queue", "job_type", "status", "run_id"),
        JOB_STATES,
    ),
    "runs": _ListSpec(
        "list_runs", "run", "runs", "created_at", ("status",), RUN_STATES
    ),
    "jobs/{id}/attempts": _ListSpec(
        "list_attempts", "attempt", "attempts", "started_at"
    ),
    "schedules/{id}/runs": _ListSpec(
        "list_schedule_runs", "execution", "runs", "started_at"
    ),
    "schedules/{id}/deliveries": _ListSpec(
        "list_schedule_deliveries", "delivery", "deliveries", "started_at"
    ),
}
_READS = {
    "health",
    "queues/stats",
    "schedules",
    "schedules/definitions",
    "runs/{id}/finishes",
    "jobs/{id}/steps",
    "workers",
    "configs",
    "config-schemas",
    *_LISTS,
}
_WRITES = {
    "schedules/declare": (DISPATCH, "declare", "definition", 200),
    "schedules/set-paused": (DISPATCH, "set_paused", "definition", 200),
    "schedules/unregister": (DISPATCH, "unregister", "definition", 200),
    "schedules/dispatch": (DISPATCH, "dispatch", "delivery", 200),
    "queues/pause": (CONTROL, "pause", "pause_state", 200),
    "queues/resume": (CONTROL, "resume", "pause_state", 200),
    "jobs/replay": (REPLAY, "replay_dead_jobs", "batch", 200),
    "maintenance/expire": (MAINTENANCE, "expire_jobs", "expired", 200),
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
    require(grants <= {READ, CONTROL, REPLAY, MAINTENANCE, DISPATCH})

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


def _fields(raw: bytes, allowed: set[str]) -> dict[str, str]:
    if not raw:
        return {}
    require(not _ESCAPE.search(raw))
    try:
        pairs = parse_qsl(
            raw.decode("ascii"),
            keep_blank_values=True,
            strict_parsing=True,
            errors="strict",
            max_num_fields=len(allowed),
        )
    except ValueError:
        fail("invalid_argument")
    params = dict(pairs)
    require(len(params) == len(pairs) and params.keys() <= allowed)
    require(all(valid_text(v) for v in params.values()))
    return params


def _query(raw: bytes, spec: _ListSpec) -> dict[str, Any]:
    params = _fields(raw, {"limit", "cursor", *spec.filters})
    value = params.pop("limit", "50")
    require(re.fullmatch(r"[1-9][0-9]{0,2}", value) is not None and int(value) <= 200)
    if "status" in params:
        require(params["status"] in spec.statuses)
    if "run_id" in params:
        require(valid_id(params["run_id"]))
    before = views.decode_cursor(params.pop("cursor")) if "cursor" in params else None
    return {**params, "limit": int(value) + 1, "before": before}


def _worker_query(raw: bytes) -> dict[str, str]:
    params = _fields(raw, {"status", "queue", "job_type"})
    if "status" in params:
        require(params["status"] in WORKER_STATUSES)
    return params


def _dead_filters(params: dict[str, Any], labels: frozenset[str]) -> None:
    require(params["limit"] <= 101)
    if "error_code" in params:
        require(validate_error_code(params["error_code"]) in labels)
    for name in ("finished_from", "finished_before"):
        if name in params:
            value = params[name]
            require(
                re.fullmatch(
                    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z",
                    value,
                )
            )
            try:
                ms = instant(datetime.fromisoformat(value[:-1] + "+00:00"))
            except (ValueError, OverflowError):
                fail("invalid_argument")
            require(stamp(ms) == value)
            params[name] = ms
    if "finished_from" in params and "finished_before" in params:
        require(params["finished_from"] < params["finished_before"])


def _selection(body: dict[str, Any]) -> tuple[list[ReplayTarget], int]:
    require(body.keys() <= {"targets", "max_per_second"})
    rows = body.get("targets")
    require(isinstance(rows, list) and 1 <= len(rows) <= 100)
    targets = []
    for row in rows:
        require(type(row) is dict and row.keys() == {"id", "fencing_token"})
        proof = row["fencing_token"]
        require(isinstance(proof, str) and re.fullmatch("0|[1-9][0-9]{0,18}", proof))
        targets.append(ReplayTarget(row["id"], int(proof)))
    require(len({t.id for t in targets}) == len(targets))
    return targets, check_int(body.get("max_per_second", 10), maximum=100)


def _config_query(raw: bytes) -> dict[str, str]:
    params = _fields(raw, {"namespace", "scope_type", "scope_id"})
    if "namespace" in params:
        require(valid_config_namespace(params["namespace"]))
    if "scope_type" in params:
        require(params["scope_type"] in CONFIG_SCOPE_TYPES)
    return params


async def _json_object_body(
    scope: Scope,
    receive: Receive,
    *,
    empty: bool = False,
    preserve_input: bool = False,
) -> dict[str, Any]:
    limit = 0 if empty else 65536
    lengths = _headers(scope, b"content-length")
    if lengths:
        require(
            len(lengths) == 1
            and re.fullmatch(rb"[0-9]{1,8}", lengths[0]) is not None
            and int(lengths[0]) <= limit
        )
    require(not _headers(scope, b"content-encoding"))
    types = _headers(scope, b"content-type")
    if types and not empty:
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
    if empty:
        return {}
    require(bool(buf))

    def unique(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in items:
            require(k not in out)
            out[k] = v
        return out

    try:
        text = buf.decode("utf-8")
        data = json.loads(text, object_pairs_hook=unique)
        if preserve_input:
            require(isinstance(data, dict) and type(data.get("input")) is dict)
            _check_dispatch_input(data["input"])
            data["input"] = _original_input(text)
    except (ValueError, RecursionError):
        fail("invalid_argument")
    require(isinstance(data, dict))
    return data


def _check_dispatch_input(value: Any, depth: int = 1) -> None:
    """A valid grant must not turn a vetted target into a general-purpose sink."""
    require(depth <= 8)
    if isinstance(value, dict):
        require(len(value) <= 128)
        for key, child in value.items():
            name = key.replace("-", "").replace("_", "")
            require(
                not is_sensitive_key(key)
                and (not name.isascii() or name.lower() not in _RESERVED_INPUT)
            )
            _check_dispatch_input(child, depth + 1)
    elif isinstance(value, list):
        for child in value:
            _check_dispatch_input(child, depth + 1)
    elif isinstance(value, str):
        require("://" not in value)
        reject_sensitive_config(value)


def _original_input(text: str) -> StoredPayload:
    # The complete document already parsed with duplicate checking. Locate
    # the top-level value by JSON tokens, not a regex or reserialization:
    # whitespace and escape sequences also spend the 16 KiB allowance.
    decoder = json.JSONDecoder()
    pos = 1 + text.index("{")
    while True:
        key, pos = decoder.raw_decode(text, re.compile(r"\s*").match(text, pos).end())
        start = re.compile(r"\s*:\s*").match(text, pos).end()
        _, pos = decoder.raw_decode(text, start)
        if key == "input":
            raw = text[start:pos]
            require(len(raw.encode()) <= MAX_INPUT)
            return StoredPayload(raw)
        pos = text.index(",", pos) + 1


async def _body(scope: Scope, receive: Receive, batch: bool) -> list[str]:
    data = await _json_object_body(scope, receive, empty=not batch)
    if not batch:
        return []
    require(data.keys() == {"job_ids"})
    ids = data["job_ids"]
    require(isinstance(ids, list) and 1 <= len(ids) <= 100)
    require(all(valid_id(i) and len(i.encode()) <= 255 for i in ids))
    require(len(set(ids)) == len(ids))
    return ids


class _Disconnected(Exception):
    """The client has left; neither start another write nor send a partial reply."""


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
        self.labels = frozenset(v for v in public_labels if safe_label(v))

    async def _allow(self, scope: Scope, permission: str) -> None:
        if permission != READ:
            require(
                self.writes
                and self.controller is not None
                and not getattr(self.reader, "read_only", False)
                and self.authorize is not None,
                "forbidden",
            )
        if self.authorize is not None:
            await _authorize(self.authorize, scope, permission)

    async def _read(
        self, path: str, resource: str | None, query: bytes
    ) -> dict[str, Any]:
        if path in _LISTS:
            spec = _LISTS[path]
            params = _query(query, spec)
            if spec.view == "dead":
                _dead_filters(params, self.labels)
            read = getattr(self.reader, spec.method, None)
            require(callable(read), "not_found")
            args = [] if resource is None else [resource]
            rows = await read(*args, **params)
            limit = params["limit"] - 1
            if spec.view == "delivery":
                last = params["before"]
                for delivery in rows:
                    key = delivery.started_at, delivery.id
                    require(
                        (last is None or key < last)
                        and delivery.schedule_id == resource,
                        "internal_error",
                    )
                    last = key
                result = {
                    spec.name: [views.delivery(v, resource) for v in rows[:limit]]
                }
            else:
                result = {
                    spec.name: [
                        views.row(spec.view, v, self.labels) for v in rows[:limit]
                    ]
                }
            if len(rows) > limit:
                last = rows[limit - 1]
                at = getattr(last, spec.cursor_field)
                result["next_cursor"] = views.cursor(at, last.id)
            return result
        if path == "schedules/definitions":
            identifier = _fields(query, {"id"}).get("id")
            require(identifier is None or valid_id(identifier))
            lookup = getattr(self.reader, "list_schedule_definitions", None)
            require(callable(lookup), "not_found")
            rows = await lookup(identifier)
            require(
                all(
                    (identifier == r.id if identifier is not None else not r.deleted)
                    for r in rows
                )
                and all(left.id < right.id for left, right in pairwise(rows)),
                "internal_error",
            )
            return {"definitions": [views.definition(r) for r in rows]}
        if path == "jobs/{id}/steps":
            require(not query)
            read = getattr(self.reader, "list_job_steps", None)
            require(callable(read), "not_found")
            return views.steps(await read(resource), resource, self.labels)
        if path == "runs/{id}/finishes":
            require(not query)
            read = getattr(self.reader, "list_run_finishes", None)
            require(callable(read), "not_found")
            return views.finishes(await read(resource), resource)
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
                "schemas": [views.config_schema_view(by_ns[k]) for k in sorted(by_ns)]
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

    async def _schedule_write(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        require(all(value is not None for value in body.values()))
        identifier = body.pop("id", None)
        require(valid_id(identifier))
        expected = check_int(
            body.pop("expected_revision", None), 0 if op == "declare" else 1
        )
        dispatcher = self.controller._dispatch
        if op == "dispatch":
            require(body.keys() == {"request_id"})
            receipt = await self.controller.dispatch_schedule_now(
                identifier,
                expected_revision=expected,
                request_id=body["request_id"],
            )
            return views.delivery(receipt, identifier)
        if op == "declare":
            require(
                body.keys()
                <= {
                    "name",
                    "interval_seconds",
                    "cron_expr",
                    "timezone",
                    "mode",
                    "queue",
                    "job_type",
                    "input",
                }
            )
            require(
                valid_text(body.get("name", identifier))
                and valid_text(body.get("queue"))
                and valid_text(body.get("job_type"))
                and isinstance(body.get("input"), StoredPayload)
            )
            target = EnqueueTarget(
                body.pop("queue"), body.pop("job_type"), body.pop("input")
            )
            try:
                definition = ScheduleDef(id=identifier, **body)
            except (ValueError, TypeError):
                fail("invalid_argument")
            result = await dispatcher.declare(definition, target, expected, ops=True)
        else:
            if op == "set_paused":
                require(body.keys() == {"paused"} and type(body["paused"]) is bool)
            else:
                require(op == "unregister" and not body)
            result = await dispatcher.change(
                identifier, expected, body.get("paused"), ops=True
            )
        return views.definition(result)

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
        if permission == DISPATCH:
            body = await _json_object_body(
                scope, receive, preserve_input=operation == "declare"
            )
            return status, await self._schedule_write(operation, body)
        if view == "pause_state":
            body = await _json_object_body(scope, receive)
            require(
                body.keys() <= {"queue", "job_type"} and valid_text(body.get("queue"))
            )
            if "job_type" in body:
                require(valid_text(body["job_type"]))
                op = operation + "_job_type"
            else:
                op = operation + "_queue"
            result = await getattr(self.controller, op)(**body)
            return status, views.row(view, result, self.labels)
        if operation == "expire_jobs":
            body = await _json_object_body(scope, receive)
            require(body.keys() <= {"limit"})
            limit = check_int(body.get("limit", 16), maximum=64)
            return status, {"expired": await self.controller.expire_jobs(limit)}
        if operation == "replay_dead_jobs":
            targets, rate = _selection(await _json_object_body(scope, receive))
            # After the last body chunk the next ASGI event is disconnect.
            # Own the listener for exactly this request. An in-flight write
            # must settle on its original authority even if the peer leaves.
            disconnect = asyncio.ensure_future(receive())
            outcomes = []
            try:
                async for target in paced_targets(targets, rate, disconnect):
                    outcomes.extend(
                        await self.controller.replay_dead_jobs(
                            [target], max_per_second=rate
                        )
                    )
                if disconnect.done():
                    raise _Disconnected
            finally:
                disconnect.cancel()
                await asyncio.gather(disconnect, return_exceptions=True)
            results = []
            for outcome in outcomes:
                item = {"id": outcome.id, "ok": outcome.ok}
                if not outcome.ok:
                    _, item["error"] = views.problem(JobLoomError(outcome.error))
                results.append(item)
            return status, {"results": results}
        if operation in ("upsert_config", "delete_config"):
            body = await _json_object_body(scope, receive)
            st, sid = body.get("scope_type"), body.get("scope_id")
            ns = body.get("namespace", RUNTIME_NAMESPACE)
            require(st in CONFIG_SCOPE_TYPES and valid_text(sid) and len(sid) <= 255)
            require(valid_config_namespace(ns))
            target = {"scope_type", "scope_id", "namespace"}
            if operation == "delete_config":
                require(body.keys() <= target)
                deleted = await self.controller.delete_config(st, sid, namespace=ns)
                return status, {"deleted": deleted}
            require(
                body.keys() <= target | {"config", "expected_revision", "updated_by"}
            )
            require(isinstance(body.get("config"), dict))
            if "expected_revision" in body:
                require(
                    type(body["expected_revision"]) is int
                    and body["expected_revision"] >= 0
                )
            if "updated_by" in body:
                require(
                    valid_text(body["updated_by"]) and len(body["updated_by"]) <= 255
                )
            entry = await self.controller.upsert_config(
                st,
                sid,
                body["config"],
                namespace=ns,
                expected_revision=body.get("expected_revision"),
                updated_by=body.get("updated_by"),
            )
            return status, views.config_view(entry)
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
        except _Disconnected:
            return
        except Exception as exc:  # noqa: BLE001 - never expose a host traceback
            status, payload = views.problem(exc)
            body = json.dumps(payload).encode()
        await _respond(send, status, body)
