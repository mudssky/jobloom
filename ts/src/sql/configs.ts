import type { ConfigScopeType } from '../types.js'
import {
  extractRuntimeGlobalLimit, GLOBAL_SCOPE_ID, normalizeConfigObject, normalizeScope,
  RUNTIME_NAMESPACE, validConfigNamespace, validScopeType, validateConfigSchema, validateConfigWrite, rejectSensitiveConfig,
} from '../worker/config.js'
import type { ConfigEntry, ConfigFilter, ConfigSchema, JsonObject, UpsertConfigInput } from '../worker/domain.js'
import { check, optional, text } from '../worker/validation.js'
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
  // The same PostgreSQL rows may be reached via search_path or a named
  // schema. Lock those rows (global, queue), then count under a fresh snapshot.
  await q.advisory('configs', 'global:' + GLOBAL_SCOPE_ID, true)
  await q.advisory('configs', 'queue:' + queue, true)
  let sql = 'SELECT scope_type,config_json FROM ' + q.t.configs +
    " WHERE namespace=? AND ((scope_type='global' AND scope_id=?) OR (scope_type='queue' AND scope_id=?))"
  if (q.pg) {
    sql += " AND jsonb_typeof(config_json->'global_limit')='number' ORDER BY scope_type" + q.collation + q.lock()
  }
  const caps = await q.rows(sql, [RUNTIME_NAMESPACE, GLOBAL_SCOPE_ID, queue])
  for (const row of caps) {
    const cap = extractRuntimeGlobalLimit(parseJsonObject(row.config_json))
    if (cap === undefined) continue
    const count = 'SELECT count(*) AS cnt FROM ' + q.t.jobs + " WHERE status='running'"
    const running = row.scope_type === 'queue' ? await q.one(count + ' AND queue=?', [queue]) : await q.one(count)
    const remaining = cap - Number(running.cnt)
    if (remaining <= 0) return 0
    limit = Math.min(limit, remaining)
  }
  return limit
}

async function lockCap(q: Session, scope: ReturnType<typeof normalizeScope>) {
  if (scope.namespace === RUNTIME_NAMESPACE && (scope.scopeType === 'global' || scope.scopeType === 'queue')) {
    await q.advisory('configs', scope.scopeType + ':' + scope.scopeId)
  }
}

export async function upsertConfig(q: Session, input: UpsertConfigInput): Promise<ConfigEntry> {
  const s = normalizeScope(input.scopeType, input.scopeId, input.namespace)
  const updatedBy = optional(input.updatedBy)
  const canonical = normalizeConfigObject(input.config)
  const schema = s.namespace === RUNTIME_NAMESPACE ? undefined : await getConfigSchema(q, s.namespace)
  validateConfigWrite(s, canonical, schema, input.expectedRevision, input.updatedBy)
  await lockCap(q, s)
  const now = await q.now()
  // A missing row cannot be locked. Let the unique key decide concurrent
  // creates, and translate a rejected comparison into the same CAS error.
  const args: Value[] = [JSON.stringify(canonical), updatedBy ?? null, q.stamp(now), s.scopeType, s.scopeId, s.namespace]
  let sql: string
  if (input.expectedRevision !== undefined && input.expectedRevision > 0) {
    sql = 'UPDATE ' + q.t.configs + ' SET config_json=?,updated_by=?,updated_at=?,revision=revision+1' +
      ' WHERE scope_type=? AND scope_id=? AND namespace=? AND revision=?'
    args.push(input.expectedRevision)
  } else {
    sql = 'INSERT INTO ' + q.t.configs + ' AS c (config_json,updated_by,updated_at,scope_type,scope_id,namespace)' +
      ' VALUES (?,?,?,?,?,?) ON CONFLICT(scope_type,scope_id,namespace) DO '
    sql += input.expectedRevision === undefined
      ? 'UPDATE SET config_json=excluded.config_json,updated_by=excluded.updated_by,updated_at=excluded.updated_at,revision=c.revision+1'
      : 'NOTHING'
  }
  const row = await q.one(sql + ' RETURNING revision', args, 'invalid_state_transition')
  await q.wake()
  return {
    scopeType: s.scopeType, scopeId: s.scopeId, namespace: s.namespace,
    config: canonical, revision: Number(row.revision), updatedBy, updatedAt: now,
  }
}

export async function deleteConfig(
  q: Session,
  scopeType: ConfigScopeType,
  scopeId?: string,
  namespace?: string,
): Promise<boolean> {
  const s = normalizeScope(scopeType, scopeId, namespace)
  await lockCap(q, s)
  const n = await q.exec(
    'DELETE FROM ' + q.t.configs + ' WHERE scope_type=? AND scope_id=? AND namespace=?',
    [s.scopeType, s.scopeId, s.namespace],
  )
  if (n > 0) await q.wake()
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
  check(validConfigNamespace(namespace) && namespace !== RUNTIME_NAMESPACE)
  rejectSensitiveConfig(description)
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
