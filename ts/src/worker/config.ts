import type { ConfigScopeType } from '../types.js'
import type { ConfigSchema, JsonObject, JsonValue } from './domain.js'
import { JobLoomError } from './domain.js'
import { check, integer, json, text } from './validation.js'

export const CONFIG_SCOPE_TYPES: readonly ConfigScopeType[] = ['global', 'service', 'queue', 'worker']
export const RUNTIME_NAMESPACE = 'runtime'
export const GLOBAL_SCOPE_ID = 'default'

const NAMESPACE_RE = /^[a-z][a-z0-9_.-]{0,63}$/
const URL_CRED_RE = /[a-z][a-z0-9+.-]*:\/\/[^/\s:@]*:[^/\s@]+@/i
const SENSITIVE_WORDS = new Set([
  'password', 'passwd', 'pwd', 'secret', 'token', 'cookie', 'cookies',
  'apikey', 'accesskey', 'secretkey', 'privatekey', 'credential', 'credentials',
  'authorization', 'bearer', 'dsn', 'passphrase',
])
const SENSITIVE_PAIRS = new Set([
  'api_key', 'access_key', 'secret_key', 'private_key', 'auth_header',
  'session_id', 'session_key', 'connection_string', 'client_secret',
  'refresh_token', 'access_token',
])
const SCHEMA_TYPES = new Set(['string', 'integer', 'number', 'boolean', 'array', 'object'])

const runtimeSchema: JsonObject = {
  type: 'object',
  additionalProperties: false,
  properties: {
    global_limit: {
      type: 'integer',
      minimum: 1,
      maximum: 100000,
      title: 'Global concurrency limit',
      description: 'Cluster-wide concurrent running job ceiling across all workers',
    },
    local_limit: {
      type: 'integer',
      minimum: 1,
      maximum: 4096,
      title: 'Local concurrency limit',
      description: 'Per-worker process concurrent slot ceiling',
    },
    draining: {
      type: 'boolean',
      title: 'Draining mode',
      description: 'Pause claiming new jobs while allowing in-flight attempts to finish',
    },
    poll_interval_ms: {
      type: 'integer',
      minimum: 1,
      maximum: 86400000,
      title: 'Poll interval (ms)',
      description: 'Fallback poll interval in milliseconds',
    },
    scheduler_interval_ms: {
      type: 'integer',
      minimum: 1,
      maximum: 86400000,
      title: 'Scheduler interval (ms)',
      description: 'Schedule scan interval in milliseconds',
    },
  },
}

// A caller may edit its snapshot without changing the validator.
export const BUILTIN_RUNTIME_SCHEMA = structuredClone(runtimeSchema)

export function builtinRuntimeConfigSchema(): ConfigSchema {
  return {
    namespace: RUNTIME_NAMESPACE,
    schema: structuredClone(runtimeSchema),
    description: 'Built-in worker runtime concurrency, draining, and polling controls',
    updatedAt: 0,
  }
}

export function validScopeType(value: unknown): value is ConfigScopeType {
  return typeof value === 'string' && (CONFIG_SCOPE_TYPES as readonly string[]).includes(value)
}

export function validConfigNamespace(value: unknown): value is string {
  return typeof value === 'string' && NAMESPACE_RE.test(value)
}

export function normalizeScope(scopeType: unknown, scopeId?: unknown, namespace?: unknown) {
  check(validScopeType(scopeType))
  const resolvedId = ((scopeId === undefined || scopeId === '') && scopeType === 'global') ? GLOBAL_SCOPE_ID : scopeId
  check(typeof resolvedId === 'string')
  const sid = text(resolvedId)
  const ns = namespace === undefined || namespace === '' ? RUNTIME_NAMESPACE : namespace
  check(validConfigNamespace(ns))
  return { scopeType, scopeId: sid, namespace: ns }
}

function splitTokens(key: string): string[] {
  return key.replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .replace(/([A-Z])([A-Z][a-z])/g, '$1_$2')
    .toLowerCase().split(/[_ .:/-]+/).filter(Boolean)
}

export function isSensitiveKey(key: string): boolean {
  const tokens = splitTokens(key)
  for (let i = 0; i < tokens.length; i++) {
    if (SENSITIVE_WORDS.has(tokens[i]!)) return true
    if (i + 1 < tokens.length && SENSITIVE_PAIRS.has(`${tokens[i]}_${tokens[i + 1]}`)) return true
  }
  return false
}

export function rejectSensitiveConfig(value: unknown): void {
  if (value === null || value === undefined) return
  if (Array.isArray(value)) {
    for (const item of value) rejectSensitiveConfig(item)
    return
  }
  if (typeof value === 'object') {
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (isSensitiveKey(k)) throw new JobLoomError('invalid_argument')
      rejectSensitiveConfig(v)
    }
    return
  }
  if (typeof value === 'string') {
    const trimmed = value.trim()
    if (/^bearer[ \t]/i.test(trimmed) || /-----begin [^\r\n]*private key-----/i.test(trimmed) || URL_CRED_RE.test(trimmed)) {
      throw new JobLoomError('invalid_argument')
    }
  }
}

export function configObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

export function normalizeConfigObject(raw: unknown): JsonObject {
  let parsed = raw
  if (typeof raw === 'string') {
    try { parsed = JSON.parse(raw) } catch { throw new JobLoomError('invalid_argument') }
  }
  check(configObject(parsed))
  // The shared JSON guard rejects cycles, accessors and nonfinite numbers
  // instead of silently turning them into RFC 7396 deletions.
  const canonical = json(parsed)
  check(configObject(canonical))
  rejectSensitiveConfig(canonical)
  return canonical
}

export function validateConfigSchema(raw: unknown): JsonObject {
  const schema = normalizeConfigObject(raw)
  check(schema.type === undefined || schema.type === 'object')
  validateSchemaNode(schema)
  return schema
}

function validateSchemaNode(node: JsonObject): void {
  if (node.type !== undefined) check(typeof node.type === 'string' && SCHEMA_TYPES.has(node.type))
  if (node.additionalProperties !== undefined) check(typeof node.additionalProperties === 'boolean')
  if (node.enum !== undefined) check(Array.isArray(node.enum) && node.enum.length)
  if (node.required !== undefined) {
    const names = node.required
    check(Array.isArray(names) && names.every(key => typeof key === 'string' && !isSensitiveKey(key)))
    check(new Set(names).size === names.length)
  }
  for (const key of ['minimum', 'maximum']) {
    if (node[key] !== undefined) check(typeof node[key] === 'number')
  }
  for (const key of ['minLength', 'maxLength']) {
    const n = node[key]
    if (n !== undefined) check(typeof n === 'number' && Number.isInteger(n) && n >= 0)
  }
  for (const key of ['title', 'description']) {
    if (node[key] !== undefined) check(typeof node[key] === 'string')
  }
  if (node.properties !== undefined) {
    check(configObject(node.properties))
    for (const child of Object.values(node.properties)) {
      check(configObject(child))
      validateSchemaNode(child)
    }
  }
}

function equalJson(a: JsonValue, b: JsonValue): boolean {
  if (a === b) return true
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((v, i) => equalJson(v, b[i]!))
  }
  if (!configObject(a) || !configObject(b)) return false
  return Object.keys(a).length === Object.keys(b).length &&
    Object.entries(a).every(([key, value]) => Object.hasOwn(b, key) && equalJson(value, b[key]!))
}

function validateValue(v: JsonValue, schema: JsonObject, enforceRequired: boolean): void {
  if (Array.isArray(schema.enum)) check(schema.enum.some(a => equalJson(a, v)))
  const expected = schema.type
  if (typeof v === 'string') {
    check(expected === undefined || expected === 'string')
    if (typeof schema.minLength === 'number') check([...v].length >= schema.minLength)
    if (typeof schema.maxLength === 'number') check([...v].length <= schema.maxLength)
  } else if (typeof v === 'number') {
    check(expected === undefined || expected === 'number' || (expected === 'integer' && Number.isInteger(v)))
    if (typeof schema.minimum === 'number') check(v >= schema.minimum)
    if (typeof schema.maximum === 'number') check(v <= schema.maximum)
  } else if (typeof v === 'boolean') {
    check(expected === undefined || expected === 'boolean')
  } else if (Array.isArray(v)) {
    check(expected === undefined || expected === 'array')
  } else if (configObject(v)) {
    check(expected === undefined || expected === 'object')
    validateConfigAgainstSchema(v, schema, enforceRequired)
  }
}

export function validateConfigAgainstSchema(obj: JsonObject, schema: JsonObject, enforceRequired: boolean): void {
  const props = configObject(schema.properties) ? schema.properties : {}
  if (enforceRequired && Array.isArray(schema.required)) {
    for (const name of schema.required) {
      check(typeof name === 'string' && Object.hasOwn(obj, name) && obj[name] !== null)
    }
  }
  for (const [key, value] of Object.entries(obj)) {
    const property = Object.hasOwn(props, key) ? props[key] : undefined
    if (!configObject(property)) check(schema.additionalProperties !== false)
    else if (value !== null) validateValue(value, property, enforceRequired)
  }
}

export function validateConfigWrite(
  target: ReturnType<typeof normalizeScope>, config: JsonObject, registered: ConfigSchema | undefined,
  expectedRevision?: number, updatedBy?: string,
): void {
  if (expectedRevision !== undefined) integer(expectedRevision, 0, Number.MAX_SAFE_INTEGER)
  if (updatedBy !== undefined) rejectSensitiveConfig(text(updatedBy))
  check(target.scopeType !== 'global' || target.scopeId === GLOBAL_SCOPE_ID)
  const schema = target.namespace === RUNTIME_NAMESPACE ? runtimeSchema : registered?.schema
  if (schema) validateConfigAgainstSchema(config, schema, target.scopeType === 'global')
}

export function mergeConfigPatch(base: JsonObject, patch: JsonObject): JsonObject {
  const out: JsonObject = structuredClone(base)
  for (const [key, value] of Object.entries(patch)) {
    if (value === null) {
      delete out[key]
      continue
    }
    // Define an own data property even for keys like "__proto__".
    const prev = Object.hasOwn(out, key) ? out[key] : undefined
    const next = configObject(value) ? mergeConfigPatch(configObject(prev) ? prev : {}, value) : structuredClone(value)
    Object.defineProperty(out, key, { value: next, writable: true, enumerable: true, configurable: true })
  }
  return out
}

export function extractRuntimeGlobalLimit(config: unknown): number | undefined {
  if (!config || typeof config !== 'object' || Array.isArray(config)) return undefined
  const val = (config as Record<string, unknown>).global_limit
  if (typeof val === 'number' && Number.isInteger(val) && val >= 1) return val
  return undefined
}
