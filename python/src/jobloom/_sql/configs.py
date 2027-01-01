"""Relational dynamic config & schema operations (revision 0003)."""

from __future__ import annotations

from typing import Any

from ..config import (
    GLOBAL_SCOPE_ID,
    RUNTIME_NAMESPACE,
    ConfigEntry,
    ConfigSchema,
    extract_runtime_global_limit,
    normalize_config_object,
    normalize_scope,
    reject_sensitive_config,
    valid_config_namespace,
    valid_scope_type,
    validate_config_schema,
    validate_config_write,
)
from ..errors import require
from ..models import check_int, valid_text
from .session import Session


def _row_to_entry(q: Session, row: tuple[Any, ...]) -> ConfigEntry:
    scope_type, scope_id, namespace, cfg_raw, rev, updated_by, updated_at = row
    config = q.decode("config_json", cfg_raw)
    require(isinstance(config, dict), "invalid_state_transition")
    return ConfigEntry(
        scope_type=scope_type,
        scope_id=scope_id,
        namespace=namespace,
        config_json=config,
        revision=int(rev),
        updated_by=updated_by,
        updated_at=q.decode("updated_at", updated_at),
    )


def _row_to_schema(q: Session, row: tuple[Any, ...]) -> ConfigSchema:
    namespace, schema_raw, desc, updated_at = row
    schema = q.decode("schema_json", schema_raw)
    require(isinstance(schema, dict), "invalid_state_transition")
    return ConfigSchema(
        namespace=namespace,
        schema_json=schema,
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
    await q.scope_lock(q.configs, "global:default", shared=True)
    await q.scope_lock(q.configs, "queue:" + queue, shared=True)
    # Lock the cap rows themselves (global then queue) so an explicit
    # schema and an equivalent search_path cannot bypass each other.
    sql = (
        f"SELECT scope_type,config_json FROM {q.configs} WHERE namespace=? AND "
        "((scope_type='global' AND scope_id=?) OR (scope_type='queue' AND scope_id=?))"
    )
    if q.pg:
        sql += (
            " AND jsonb_typeof(config_json->'global_limit')='number'"
            f" ORDER BY scope_type{q.collation} FOR UPDATE"
        )
    caps = await q.rows(sql, RUNTIME_NAMESPACE, GLOBAL_SCOPE_ID, queue)
    for scope, doc in caps:
        cap = extract_runtime_global_limit(q.decode("config_json", doc))
        if cap is None:
            continue
        count = f"SELECT count(*) FROM {q.jobs} WHERE status='running'"
        if scope == "queue":
            running = await q.scalar(count + " AND queue=?", queue)
        else:
            running = await q.scalar(count)
        if running >= cap:
            return 0
        limit = min(limit, cap - running)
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
        reject_sensitive_config(updated_by)
    if expected_revision is not None:
        check_int(expected_revision, minimum=0)
    canonical = normalize_config_object(config)
    if ns == RUNTIME_NAMESPACE and st in ("global", "queue"):
        await q.scope_lock(q.configs, f"{st}:{sid}")
    schema = None if ns == RUNTIME_NAMESPACE else await get_config_schema(q, ns)
    validate_config_write(st, sid, ns, canonical, schema)
    now = await q.now()
    # SELECT FOR UPDATE cannot lock an absent row. An empty RETURNING
    # result means another writer won the create or update comparison.
    args = [q.encode("config_json", canonical), updated_by, q.stamp(now), st, sid, ns]
    if expected_revision is not None and expected_revision > 0:
        sql = (
            f"UPDATE {q.configs} SET config_json=?,updated_by=?,updated_at=?,revision=revision+1 "
            "WHERE scope_type=? AND scope_id=? AND namespace=? AND revision=?"
        )
        args.append(expected_revision)
    else:
        sql = (
            f"INSERT INTO {q.configs} AS c (config_json,updated_by,updated_at,scope_type,scope_id,namespace) "
            "VALUES (?,?,?,?,?,?) ON CONFLICT(scope_type,scope_id,namespace) DO "
        )
        if expected_revision is None:
            sql += (
                "UPDATE SET config_json=excluded.config_json,updated_by=excluded.updated_by,"
                "updated_at=excluded.updated_at,revision=c.revision+1"
            )
        else:
            sql += "NOTHING"
    rows = await q.rows(sql + " RETURNING revision", *args)
    require(bool(rows), "invalid_state_transition")
    next_rev = int(rows[0][0])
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
    q: Session,
    scope_type: str,
    scope_id: str | None,
    namespace: str = RUNTIME_NAMESPACE,
) -> bool:
    st, sid, ns = normalize_scope(scope_type, scope_id, namespace)
    if ns == RUNTIME_NAMESPACE and st in ("global", "queue"):
        await q.scope_lock(q.configs, f"{st}:{sid}")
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
    require(valid_config_namespace(namespace) and namespace != RUNTIME_NAMESPACE)
    if description is not None:
        require(valid_text(description))
        reject_sensitive_config(description)
    canonical = validate_config_schema(schema)
    now = await q.now()
    encoded = q.encode("schema_json", canonical)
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
