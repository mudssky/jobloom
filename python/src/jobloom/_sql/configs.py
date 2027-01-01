"""Relational dynamic config & schema operations (revision 0003)."""

from __future__ import annotations

import json
from typing import Any

from ..config import (
    GLOBAL_SCOPE_ID,
    RUNTIME_NAMESPACE,
    ConfigEntry,
    ConfigSchema,
    extract_runtime_global_limit,
    normalize_config_object,
    normalize_scope,
    valid_config_namespace,
    valid_scope_type,
    validate_config_schema,
)
from ..errors import require
from ..models import check_int, encode_json, valid_text
from .session import Session


def _decode_json_obj(q: Session, raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        parsed = json.loads(raw)
        require(isinstance(parsed, dict), "invalid_state_transition")
        return parsed
    require(False, "invalid_state_transition")
    raise AssertionError("unreachable")


def _row_to_entry(q: Session, row: tuple[Any, ...]) -> ConfigEntry:
    scope_type, scope_id, namespace, cfg_raw, rev, updated_by, updated_at = row
    return ConfigEntry(
        scope_type=scope_type,
        scope_id=scope_id,
        namespace=namespace,
        config_json=_decode_json_obj(q, cfg_raw),
        revision=int(rev),
        updated_by=updated_by,
        updated_at=q.decode("updated_at", updated_at),
    )


def _row_to_schema(q: Session, row: tuple[Any, ...]) -> ConfigSchema:
    namespace, schema_raw, desc, updated_at = row
    return ConfigSchema(
        namespace=namespace,
        schema_json=_decode_json_obj(q, schema_raw),
        description=desc,
        updated_at=q.decode("updated_at", updated_at),
    )


async def get_config(
    q: Session, scope_type: str, scope_id: str | None, namespace: str | None = None
) -> ConfigEntry | None:
    st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
    rows = await q.rows(
        f"SELECT scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at "
        f"FROM {q.configs} WHERE scope_type=? AND scope_id=? AND namespace=?",
        st,
        sid,
        ns,
    )
    return _row_to_entry(q, rows[0]) if rows else None


async def clamp_global_limit(q: Session, queue: str, limit: int) -> int:
    q_cfg = await get_config(q, "queue", queue, RUNTIME_NAMESPACE)
    if q_cfg is not None:
        cap = extract_runtime_global_limit(q_cfg.config_json)
        if cap is not None:
            if q.pg:
                await q.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(?,0))",
                    f"jobloom:glim:{q._layout.namespace}:q:{queue}",
                )
            running = int(
                await q.scalar(
                    f"SELECT count(*) FROM {q.jobs} WHERE queue=? AND status='running'",
                    queue,
                )
            )
            rem = cap - running
            if rem <= 0:
                return 0
            limit = min(limit, rem)
    g_cfg = await get_config(q, "global", GLOBAL_SCOPE_ID, RUNTIME_NAMESPACE)
    if g_cfg is not None:
        cap = extract_runtime_global_limit(g_cfg.config_json)
        if cap is not None:
            if q.pg:
                await q.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(?,0))",
                    f"jobloom:glim:{q._layout.namespace}:global",
                )
            running = int(
                await q.scalar(
                    f"SELECT count(*) FROM {q.jobs} WHERE status='running'"
                )
            )
            rem = cap - running
            if rem <= 0:
                return 0
            limit = min(limit, rem)
    return limit


async def upsert_config(
    q: Session,
    scope_type: str,
    scope_id: str | None,
    config: dict[str, Any],
    *,
    namespace: str = RUNTIME_NAMESPACE,
    expected_revision: int | None = None,
    updated_by: str | None = None,
) -> ConfigEntry:
    st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
    if updated_by is not None:
        require(valid_text(updated_by))
    if expected_revision is not None:
        check_int(expected_revision, minimum=0)
    canonical = normalize_config_object(config)
    now = await q.now()
    rows = await q.rows(
        f"SELECT revision FROM {q.configs} WHERE scope_type=? AND scope_id=? AND namespace=?{q.lock()}",
        st,
        sid,
        ns,
    )
    exists = bool(rows)
    cur_rev = int(rows[0][0]) if exists else 0
    if expected_revision is not None:
        require(cur_rev == expected_revision, "invalid_state_transition")
    next_rev = cur_rev + 1
    encoded = q.encode("config_json", canonical)
    if exists:
        await q.change(
            f"UPDATE {q.configs} SET config_json=?,revision=?,updated_by=?,updated_at=? "
            f"WHERE scope_type=? AND scope_id=? AND namespace=?",
            encoded,
            next_rev,
            updated_by,
            q.stamp(now),
            st,
            sid,
            ns,
        )
    else:
        await q.change(
            f"INSERT INTO {q.configs} (scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at) "
            f"VALUES (?,?,?,?,?,?,?)",
            st,
            sid,
            ns,
            encoded,
            next_rev,
            updated_by,
            q.stamp(now),
        )
    await q.wake()
    return ConfigEntry(
        scope_type=st,
        scope_id=sid,
        namespace=ns,
        config_json=canonical,
        revision=next_rev,
        updated_by=updated_by,
        updated_at=now,
    )


async def delete_config(
    q: Session, scope_type: str, scope_id: str | None, namespace: str = RUNTIME_NAMESPACE
) -> bool:
    st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
    count = await q.execute(
        f"DELETE FROM {q.configs} WHERE scope_type=? AND scope_id=? AND namespace=?",
        st,
        sid,
        ns,
    )
    if count > 0:
        await q.wake()
    return count > 0


async def list_configs(
    q: Session,
    *,
    namespace: str | None = None,
    scope_type: str | None = None,
    scope_id: str | None = None,
) -> list[ConfigEntry]:
    clauses: list[str] = []
    args: list[Any] = []
    if namespace is not None:
        require(valid_config_namespace(namespace))
        clauses.append("namespace=?")
        args.append(namespace)
    if scope_type is not None:
        require(valid_scope_type(scope_type))
        clauses.append("scope_type=?")
        args.append(scope_type)
    if scope_id is not None:
        require(valid_text(scope_id))
        clauses.append("scope_id=?")
        args.append(scope_id)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = await q.rows(
        f"SELECT scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at "
        f"FROM {q.configs}{where} "
        f"ORDER BY namespace{q.collation},scope_type{q.collation},scope_id{q.collation}",
        *args,
    )
    return [_row_to_entry(q, row) for row in rows]


async def upsert_config_schema(
    q: Session, namespace: str, schema: dict[str, Any], description: str | None = None
) -> ConfigSchema:
    require(valid_config_namespace(namespace))
    if description is not None:
        require(valid_text(description))
    canonical = validate_config_schema(schema)
    now = await q.now()
    encoded = q.encode("schema_json", canonical) if q.pg else encode_json(canonical)
    await q.execute(
        f"INSERT INTO {q.config_schemas} (namespace,schema_json,description,updated_at) VALUES (?,?,?,?) "
        f"ON CONFLICT(namespace) DO UPDATE SET schema_json=excluded.schema_json,"
        f"description=excluded.description,updated_at=excluded.updated_at",
        namespace,
        encoded,
        description,
        q.stamp(now),
    )
    return ConfigSchema(
        namespace=namespace,
        schema_json=canonical,
        description=description,
        updated_at=now,
    )


async def get_config_schema(q: Session, namespace: str) -> ConfigSchema | None:
    require(valid_config_namespace(namespace))
    rows = await q.rows(
        f"SELECT namespace,schema_json,description,updated_at FROM {q.config_schemas} WHERE namespace=?",
        namespace,
    )
    return _row_to_schema(q, rows[0]) if rows else None


async def list_config_schemas(q: Session) -> list[ConfigSchema]:
    rows = await q.rows(
        f"SELECT namespace,schema_json,description,updated_at FROM {q.config_schemas} "
        f"ORDER BY namespace{q.collation}"
    )
    return [_row_to_schema(q, row) for row in rows]
