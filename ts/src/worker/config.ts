import type { ConfigScopeType } from '../types.js'
import type { ConfigSchema, JsonObject, JsonValue } from './domain.js'
import { JobLoomError } from './domain.js'
import { check, text } from './validation.js'

export const CONFIG_SCOPE_TYPES: readonly ConfigScopeType[] = ['global', 'service', 'queue', 'worker']
export const RUNTIME_NAMESPACE = 'runtime'
export const GLOBAL_SCOPE_ID = 'default'

const NAMESPACE_RE = /^[a-z][a-z0-9_.-]{0,63}$/
const URL_CRED_RE = /[a-z][a-z0-9+.-]*:\/\/[^/\s:@]+:[^/\s@]+@/i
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

export const BUILTIN_RUNTIME_SCHEMA: JsonObject = {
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

export function builtinRuntimeConfigSchema(): ConfigSchema {
  return {
    namespace: RUNTIME_NAMESPACE,
    schema: structuredClone(BUILTIN_RUNTIME_SCHEMA),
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
  const resolvedId = (!scopeId && scopeType === 'global') ? GLOBAL_SCOPE_ID : scopeId
  check(typeof resolvedId === 'string')
  const sid = text(resolvedId)
  const ns = namespace === undefined || namespace === '' ? RUNTIME_NAMESPACE : namespace
  check(validConfigNamespace(ns))
  return { scopeType, scopeId: sid, namespace: ns }
}

function splitTokens(key: string): string[] {
  const tokens: string[] = []
  let cur = ''
  const flush = () => {
    if (cur) {
      tokens.push(cur.toLowerCase())
      cur = ''
    }
  }
  for (let i = 0; i < key.length; i++) {
    const ch = key[i]!
    if (ch === '_' || ch === '-' || ch === '.' || ch === ' ' || ch === ':' || ch === '/') {
      flush()
      continue
    }
    const isUpper = ch >= 'A' && ch <= 'Z'
    if (isUpper && cur.length > 0) {
      const prev = key[i - 1]!
      const next = key[i + 1]
      const prevLowerOrDigit = (prev >= 'a' && prev <= 'z') || (prev >= '0' && prev <= '9')
      const prevUpper = prev >= 'A' && prev <= 'Z'
      const nextLower = next !== undefined && next >= 'a' && next <= 'z'
      if (prevLowerOrDigit || (prevUpper && nextLower)) flush()
    }
    cur += ch
  }
  flush()
  return tokens
}

export function isSensitiveKey(key: string): boolean {
  const tokens = splitTokens(key)
  if (tokens.length === 0) return false
  const joined = tokens.join('_')
  if (SENSITIVE_WORDS.has(joined) || SENSITIVE_PAIRS.has(joined)) return true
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
    if (trimmed.toLowerCase().startsWith('bearer ') || URL_CRED_RE.test(trimmed)) {
      throw new JobLoomError('invalid_argument')
    }
  }
}

export function normalizeConfigObject(raw: unknown): JsonObject {
  let parsed = raw
  if (typeof raw === 'string') {
    try { parsed = JSON.parse(raw) } catch { throw new JobLoomError('invalid_argument') }
  }
  check(parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed))
  let canonical: unknown
  try {
    canonical = JSON.parse(JSON.stringify(parsed))
  } catch {
    throw new JobLoomError('invalid_argument')
  }
  check(canonical !== null && typeof canonical === 'object' && !Array.isArray(canonical))
  rejectSensitiveConfig(canonical)
  return canonical as JsonObject
}

export function validateConfigSchema(raw: unknown): JsonObject {
  let parsed = raw
  if (typeof raw === 'string') {
    try { parsed = JSON.parse(raw) } catch { throw new JobLoomError('invalid_argument') }
  }
  check(parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed))
  let canonical: Record<string, unknown>
  try {
    canonical = JSON.parse(JSON.stringify(parsed)) as Record<string, unknown>
  } catch {
    throw new JobLoomError('invalid_argument')
  }
  check(canonical !== null && typeof canonical === 'object' && !Array.isArray(canonical))
  if ('type' in canonical) check(canonical.type === 'object')
  if ('properties' in canonical) {
    const props = canonical.properties
    check(props !== null && typeof props === 'object' && !Array.isArray(props))
    for (const [propName, propDef] of Object.entries(props as Record<string, unknown>)) {
      check(!isSensitiveKey(propName))
      check(propDef !== null && typeof propDef === 'object' && !Array.isArray(propDef))
      const def = propDef as Record<string, unknown>
      if ('type' in def) check(typeof def.type === 'string' && SCHEMA_TYPES.has(def.type))
    }
  }
  return canonical as JsonObject
}

function validateValue(v: unknown, schema: Record<string, unknown>): void {
  if ('enum' in schema) {
    check(Array.isArray(schema.enum))
    const matched = (schema.enum as unknown[]).some(a => JSON.stringify(a) === JSON.stringify(v))
    check(matched)
  }
  const expected = schema.type
  if (expected === 'string') {
    check(typeof v === 'string')
    if (typeof schema.minLength === 'number') check([...v].length >= schema.minLength)
    if (typeof schema.maxLength === 'number') check([...v].length <= schema.maxLength)
  } else if (expected === 'boolean') {
    check(typeof v === 'boolean')
  } else if (expected === 'integer') {
    check(typeof v === 'number' && Number.isInteger(v))
    if (typeof schema.minimum === 'number') check(v >= schema.minimum)
    if (typeof schema.maximum === 'number') check(v <= schema.maximum)
  } else if (expected === 'number') {
    check(typeof v === 'number' && Number.isFinite(v))
    if (typeof schema.minimum === 'number') check(v >= schema.minimum)
    if (typeof schema.maximum === 'number') check(v <= schema.maximum)
  } else if (expected === 'array') {
    check(Array.isArray(v))
  } else if (expected === 'object') {
    check(v !== null && typeof v === 'object' && !Array.isArray(v))
    validateConfigAgainstSchema(v as JsonObject, schema as JsonObject, true)
  }
}

export function validateConfigAgainstSchema(
  obj: JsonObject,
  schema: JsonObject,
  enforceRequired: boolean,
): void {
  const props = (schema.properties && typeof schema.properties === 'object' && !Array.isArray(schema.properties))
    ? schema.properties as Record<string, unknown>
    : undefined
  const additional = schema.additionalProperties !== false
  if (enforceRequired && Array.isArray(schema.required)) {
    for (const reqKey of schema.required) {
      check(typeof reqKey === 'string' && Object.hasOwn(obj, reqKey) && obj[reqKey] !== null && obj[reqKey] !== undefined)
    }
  }
  for (const [k, v] of Object.entries(obj)) {
    if (v === null) {
      if (!additional && (!props || !Object.hasOwn(props, k))) throw new JobLoomError('invalid_argument')
      continue
    }
    const propSchema = props && Object.hasOwn(props, k) ? props[k] : undefined
    if (!propSchema || typeof propSchema !== 'object' || Array.isArray(propSchema)) {
      if (!additional) throw new JobLoomError('invalid_argument')
      continue
    }
    validateValue(v, propSchema as Record<string, unknown>)
  }
}

export function mergeConfigPatch(base: JsonObject, patch: JsonObject): JsonObject {
  const out: JsonObject = structuredClone(base)
  for (const [k, v] of Object.entries(patch)) {
    if (v === null) {
      delete out[k]
    } else if (v !== null && typeof v === 'object' && !Array.isArray(v)) {
      const prev = out[k]
      out[k] = mergeConfigPatch(
        prev !== null && typeof prev === 'object' && !Array.isArray(prev) ? prev as JsonObject : {},
        v as JsonObject,
      )
    } else {
      out[k] = structuredClone(v) as JsonValue
    }
  }
  return out
}

export function extractRuntimeGlobalLimit(config: unknown): number | undefined {
  if (!config || typeof config !== 'object' || Array.isArray(config)) return undefined
  const val = (config as Record<string, unknown>).global_limit
  if (typeof val === 'number' && Number.isInteger(val) && val >= 1) return val
  return undefined
}
