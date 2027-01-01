import type { ConfigScopeType } from '../types.js'
import {
  extractRuntimeGlobalLimit, GLOBAL_SCOPE_ID, normalizeConfigObject, normalizeScope,
  RUNTIME_NAMESPACE, validConfigNamespace, validScopeType, validateConfigSchema,
} from '../worker/config.js'
import type { ConfigEntry, ConfigFilter, ConfigSchema, JsonObject, UpsertConfigInput } from '../worker/domain.js'
import { check, integer, optional, text } from '../worker/validation.js'
import type { Row, Session, Value } from './driver.js'
import { time } from './records.js'

function parseJsonObject(raw: unknown): JsonObject {
  if (raw !== null && typeof raw === 'object' && !Array.isArray(raw)) {
    return raw as JsonObject
  }
  if (typeof raw === 'string') {
    const parsed = JSON.parse(raw) as unknown
    check(parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed), 'invalid_state_transition')
    return parsed as JsonObject
  }
  check(false, 'invalid_state_transition')
}

function rowToEntry(row: Row): ConfigEntry {
  const scopeType = String(row.scope_type) as ConfigScopeType
  check(validScopeType(scopeType), 'invalid_state_transition')
  return {
    scopeType,
    scopeId: String(row.scope_id),
    namespace: String(row.namespace),
    config: parseJsonObject(row.config_json),
    revision: Number(row.revision),
    updatedBy: row.updated_by === null || row.updated_by === undefined ? undefined : String(row.updated_by),
    updatedAt: time(row.updated_at),
  }
}

function rowToSchema(row: Row): ConfigSchema {
  return {
    namespace: String(row.namespace),
    schema: parseJsonObject(row.schema_json),
    description: row.description === null || row.description === undefined ? undefined : String(row.description),
    updatedAt: time(row.updated_at),
  }
}

export async function getConfig(
  q: Session,
  scopeType: ConfigScopeType,
  scopeId?: string,
  namespace?: string,
): Promise<ConfigEntry | undefined> {
  const s = normalizeScope(scopeType, scopeId, namespace)
  const cfgCol = q.pg ? 'config_json::text AS config_json' : 'config_json'
  const row = await q.first(
    'SELECT scope_type,scope_id,namespace,' + cfgCol + ',revision,updated_by,updated_at FROM ' + q.t.configs +
      ' WHERE scope_type=? AND scope_id=? AND namespace=?',
    [s.scopeType, s.scopeId, s.namespace],
  )
  return row ? rowToEntry(row) : undefined
}

export async function clampGlobalLimit(q: Session, queue: string, limit: number): Promise<number> {
  const qCfg = await getConfig(q, 'queue', queue, RUNTIME_NAMESPACE)
  const qCap = qCfg ? extractRuntimeGlobalLimit(qCfg.config) : undefined
  if (qCap !== undefined) {
    if (q.pg) {
      await q.rows('SELECT pg_advisory_xact_lock(hashtextextended(?,0))',
        ['jobloom:glim:' + q.layout.schema + ':' + q.layout.prefix + ':q:' + queue])
    }
    const row = await q.one('SELECT count(*) AS cnt FROM ' + q.t.jobs + " WHERE queue=? AND status='running'", [queue])
    const rem = qCap - Number(row.cnt)
    if (rem <= 0) return 0
    limit = Math.min(limit, rem)
  }
  const gCfg = await getConfig(q, 'global', GLOBAL_SCOPE_ID, RUNTIME_NAMESPACE)
  const gCap = gCfg ? extractRuntimeGlobalLimit(gCfg.config) : undefined
  if (gCap !== undefined) {
    if (q.pg) {
      await q.rows('SELECT pg_advisory_xact_lock(hashtextextended(?,0))',
        ['jobloom:glim:' + q.layout.schema + ':' + q.layout.prefix + ':global'])
    }
    const row = await q.one('SELECT count(*) AS cnt FROM ' + q.t.jobs + " WHERE status='running'")
    const rem = gCap - Number(row.cnt)
    if (rem <= 0) return 0
    limit = Math.min(limit, rem)
  }
  return limit
}

export async function upsertConfig(q: Session, input: UpsertConfigInput): Promise<ConfigEntry> {
  const s = normalizeScope(input.scopeType, input.scopeId, input.namespace)
  const updatedBy = optional(input.updatedBy)
  if (input.expectedRevision !== undefined) integer(input.expectedRevision, 0, Number.MAX_SAFE_INTEGER)
  const canonical = normalizeConfigObject(input.config)
  const now = await q.now()
  const prev = await q.first(
    'SELECT revision FROM ' + q.t.configs + ' WHERE scope_type=? AND scope_id=? AND namespace=?' + q.lock(),
    [s.scopeType, s.scopeId, s.namespace],
  )
  const cur = prev ? Number(prev.revision) : 0
  if (input.expectedRevision !== undefined) check(cur === input.expectedRevision, 'invalid_state_transition')
  const nextRev = cur + 1
  const encoded = JSON.stringify(canonical)
  if (prev) {
    await q.change(
      'UPDATE ' + q.t.configs + ' SET config_json=?,revision=?,updated_by=?,updated_at=? WHERE scope_type=? AND scope_id=? AND namespace=?',
      [encoded, nextRev, updatedBy ?? null, q.stamp(now), s.scopeType, s.scopeId, s.namespace],
    )
  } else {
    await q.change(
      'INSERT INTO ' + q.t.configs + ' (scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at) VALUES (?,?,?,?,?,?,?)',
      [s.scopeType, s.scopeId, s.namespace, encoded, nextRev, updatedBy ?? null, q.stamp(now)],
      'already_exists',
    )
  }
  return {
    scopeType: s.scopeType, scopeId: s.scopeId, namespace: s.namespace,
    config: canonical, revision: nextRev, updatedBy, updatedAt: now,
  }
}

export async function deleteConfig(
  q: Session,
  scopeType: ConfigScopeType,
  scopeId?: string,
  namespace?: string,
): Promise<boolean> {
  const s = normalizeScope(scopeType, scopeId, namespace)
  const n = await q.exec(
    'DELETE FROM ' + q.t.configs + ' WHERE scope_type=? AND scope_id=? AND namespace=?',
    [s.scopeType, s.scopeId, s.namespace],
  )
  return n > 0
}

export async function listConfigs(q: Session, filter: ConfigFilter = {}): Promise<ConfigEntry[]> {
  const clauses: string[] = []
  const args: Value[] = []
  if (filter.namespace !== undefined) {
    check(validConfigNamespace(filter.namespace))
    clauses.push('namespace=?')
    args.push(filter.namespace)
  }
  if (filter.scopeType !== undefined) {
    check(validScopeType(filter.scopeType))
    clauses.push('scope_type=?')
    args.push(filter.scopeType)
  }
  if (filter.scopeId !== undefined) {
    clauses.push('scope_id=?')
    args.push(text(filter.scopeId))
  }
  const cfgCol = q.pg ? 'config_json::text AS config_json' : 'config_json'
  const where = clauses.length ? ' WHERE ' + clauses.join(' AND ') : ''
  const rows = await q.rows(
    'SELECT scope_type,scope_id,namespace,' + cfgCol + ',revision,updated_by,updated_at FROM ' + q.t.configs +
      where + ' ORDER BY namespace' + q.collation + ',scope_type' + q.collation + ',scope_id' + q.collation,
    args,
  )
  return rows.map(rowToEntry)
}

export async function upsertConfigSchema(
  q: Session,
  namespace: string,
  schema: JsonObject,
  description?: string,
): Promise<ConfigSchema> {
  check(validConfigNamespace(namespace))
  const desc = optional(description)
  const canonical = validateConfigSchema(schema)
  const now = await q.now()
  await q.exec(
    'INSERT INTO ' + q.t.config_schemas + ' (namespace,schema_json,description,updated_at) VALUES (?,?,?,?) ' +
      'ON CONFLICT(namespace) DO UPDATE SET schema_json=excluded.schema_json,description=excluded.description,updated_at=excluded.updated_at',
    [namespace, JSON.stringify(canonical), desc ?? null, q.stamp(now)],
  )
  return { namespace, schema: canonical, description: desc, updatedAt: now }
}

export async function getConfigSchema(q: Session, namespace: string): Promise<ConfigSchema | undefined> {
  check(validConfigNamespace(namespace))
  const schemaCol = q.pg ? 'schema_json::text AS schema_json' : 'schema_json'
  const row = await q.first(
    'SELECT namespace,' + schemaCol + ',description,updated_at FROM ' + q.t.config_schemas + ' WHERE namespace=?',
    [namespace],
  )
  return row ? rowToSchema(row) : undefined
}

export async function listConfigSchemas(q: Session): Promise<ConfigSchema[]> {
  const schemaCol = q.pg ? 'schema_json::text AS schema_json' : 'schema_json'
  const rows = await q.rows(
    'SELECT namespace,' + schemaCol + ',description,updated_at FROM ' + q.t.config_schemas +
      ' ORDER BY namespace' + q.collation,
  )
  return rows.map(rowToSchema)
}
