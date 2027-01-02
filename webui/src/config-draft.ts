import type { ConfigSchemaView, ConfigScopeType, ConfigView, WorkerView } from 'jobloom'
import { parseDraftJson, validDraftNumber } from './lib/draft-json'

export const SCOPES: readonly ConfigScopeType[] = ['global', 'service', 'queue', 'worker']

interface PropSchema {
  type?: string
  title?: string
  description?: string
  minimum?: number
  maximum?: number
  enum?: unknown[]
  default?: unknown
}

export type FreeformType = 'string' | 'number' | 'boolean' | 'json'

export interface FreeformRow {
  id: number
  placeholder?: boolean
  key: string
  type: FreeformType
  value: string
}

export function extractProps(schema: ConfigSchemaView | undefined): Record<string, PropSchema> {
  if (!schema || typeof schema.schema !== 'object' || schema.schema === null) return {}
  const raw = schema.schema.properties
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return raw as Record<string, PropSchema>
}

// An empty placeholder is not a stored entry. In particular, the real
// JSON object with one empty key and empty string must not turn into {}.
export function blankRow(id = 1): FreeformRow {
  return { id, key: '', type: 'string', value: '', placeholder: true }
}

export function objectToFreeformRows(obj: Record<string, unknown>): FreeformRow[] {
  const entries = Object.entries(obj)
  if (!entries.length) return [blankRow()]
  return entries.map(([key, val], idx) => {
    const id = idx + 1
    const type = typeof val
    if (type === 'boolean' || type === 'number' || type === 'string')
      return { id, key, type, value: String(val) }
    return { id, key, type: 'json', value: JSON.stringify(val) }
  })
}

export function choicesFor(def: PropSchema) {
  return def.enum?.filter((opt) => opt !== null) ?? (def.type === 'boolean' ? [true, false] : undefined)
}

export function canShowForm(values: Record<string, unknown>, props: Record<string, PropSchema>) {
  const hasSchema = Object.keys(props).length > 0
  // Single-line inputs remove CR/LF. Unknown schema fields and unmatched
  // enum values must remain visible in JSON, never masquerade as inheritance.
  return Object.entries(values).every(([key, val]) => {
    if (!hasSchema) return !/[\r\n]/.test(key) && (typeof val !== 'string' || !/[\r\n]/.test(val))
    if (!Object.hasOwn(props, key)) return false
    const def = props[key] ?? {}
    if (val === null) return true
    const options = choicesFor(def)
    if (options) return options.some((opt) => JSON.stringify(opt) === JSON.stringify(val))
    if (def.type === 'object' || def.type === 'array') return true
    if (def.type === 'integer' || def.type === 'number') return typeof val === 'number'
    return typeof val === 'string' && !/[\r\n]/.test(val)
  })
}

type FormDraft =
  { rows: readonly FreeformRow[] } | { values: Record<string, unknown>; structured: Record<string, string> }

/** Preserve merge-patch keys verbatim; only an unset control omits its key. */
export function formPayload(draft: FormDraft): Record<string, unknown> | null {
  const out: Record<string, unknown> = Object.create(null)
  try {
    if ('rows' in draft) {
      for (const { key, value, type, placeholder } of draft.rows) {
        if (placeholder && !key && !value) continue
        if (Object.hasOwn(out, key)) return null
        const parsed = type === 'string' ? value : parseDraftJson(value)
        if (type !== 'json' && typeof parsed !== type) return null
        out[key] = parsed
      }
    } else {
      for (const [key, value] of Object.entries(draft.values)) {
        if (typeof value === 'number' && !validDraftNumber(value)) return null
        out[key] = value
      }
      for (const [key, raw] of Object.entries(draft.structured)) {
        if (!raw.trim()) delete out[key]
        else out[key] = parseDraftJson(raw)
      }
    }
    return out
  } catch {
    return null
  }
}

// Preview nested RFC 7396 patches without mutating cached rows or copying
// inherited data into the user's draft. Arrays and scalars replace as a unit.
function inheritedValue(base: unknown, patch: unknown): unknown {
  if (patch === null || typeof patch !== 'object' || Array.isArray(patch)) return patch
  const out: Record<string, unknown> = Object.create(null)
  if (base && typeof base === 'object' && !Array.isArray(base)) Object.assign(out, base)
  for (const [key, value] of Object.entries(patch)) {
    if (value === null) delete out[key]
    else out[key] = inheritedValue(out[key], value)
  }
  return out
}

export function resolveInherited(
  configs: readonly ConfigView[],
  namespace: string,
  scopeType: ConfigScopeType,
  serviceName: string | undefined,
  worker: WorkerView | undefined,
) {
  const inherited: Record<string, { scope: ConfigScopeType; value: unknown }> = Object.create(null)
  const ids: Partial<Record<ConfigScopeType, string | undefined>> = {
    global: 'default',
    service: scopeType === 'worker' ? worker?.service_name : serviceName,
    queue: worker?.queues[0],
  }
  for (const scope of SCOPES) {
    if (scope === scopeType) break
    const id = ids[scope]
    if (!id) continue
    const layer = configs.find(
      (c) => c.namespace === namespace && c.scope_type === scope && c.scope_id === id,
    )
    if (!layer) continue
    for (const [key, value] of Object.entries(layer.config)) {
      if (value === null) delete inherited[key]
      else inherited[key] = { scope, value: inheritedValue(inherited[key]?.value, value) }
    }
  }
  return inherited
}
