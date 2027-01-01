import { operations, type Permission } from 'virtual:jobloom-operations'
import { errorCodes, JobLoomApiError, JobLoomOpsClient } from 'jobloom'
import { z } from 'zod/mini'
import type { operations as Wire } from './api/ops.generated'

export type Layout = 'embed' | 'standalone'
export type Theme = 'auto' | 'light' | 'dark'
export type Operation = keyof Wire
type Args<K extends Operation> = Parameters<JobLoomOpsClient[K]>
type Reply<K extends Operation> = Awaited<ReturnType<JobLoomOpsClient[K]>>

/** The caller token lives inside the transport closure, not query keys or rows. */
export interface Service {
  readonly id: string
  readonly permissions: readonly Permission[]
  call<K extends Operation>(
    signal: AbortSignal | undefined,
    operation: K,
    ...args: Args<K>
  ): Promise<Reply<K>>
}

export interface Mount {
  layout: Layout
  theme: Theme
  gateway: boolean
  services: Service[]
}

const permissions = [
  'ops:read',
  'ops:control',
  'ops:replay',
  'ops:maintenance',
  'ops:dispatch',
] as const satisfies readonly Permission[]
const bootstrap = z.strictObject({
  source: z.enum(['single', 'gateway']),
  layout: z.enum(['standalone', 'embed']),
  permissions: z.optional(z.array(z.enum(permissions))),
})
const serviceId = /^[a-z][a-z0-9_]{0,31}$/
const bearer = /^[A-Za-z0-9._~+/-]+=*$/
const invalid = () => new JobLoomApiError('invalid_response', 0)
export const publicErrorCode = /^[a-z][a-z0-9_.-]{0,63}$/

function requireShape(value: unknown): asserts value {
  if (!value) throw invalid()
}

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function grants(value: unknown): Permission[] {
  if (value === undefined) return ['ops:read']
  requireShape(Array.isArray(value) && value.every((p) => permissions.includes(p)))
  return permissions.filter((p) => value.includes(p))
}

// JSON Schema validates one response; it cannot compare that response with
// the request. Never display another job's history or let a malformed filter
// response silently broaden a bulk operation.
function matchesRequest(operation: Operation, args: readonly unknown[], value: unknown) {
  if (!object(value)) return false
  const [first] = args
  const page = operation === 'listAttempts' || operation === 'listScheduleRuns' ? args[1] : first
  const filters = object(page) ? page : {}
  if (operation === 'upsertConfig') {
    return (
      value.namespace === (filters.namespace ?? 'runtime') &&
      value.scope_type === filters.scope_type &&
      value.scope_id === filters.scope_id &&
      Number.isSafeInteger(value.revision) &&
      (filters.expected_revision === undefined ||
        (typeof filters.expected_revision === 'number' && value.revision === filters.expected_revision + 1))
    )
  }
  const ids = new Set<string>()
  for (const name of [
    'jobs',
    'runs',
    'attempts',
    'schedules',
    'queues',
    'pauses',
    'workers',
    'configs',
    'schemas',
  ]) {
    const rows = value[name]
    if (!Array.isArray(rows)) continue
    if (typeof filters.limit === 'number' && rows.length > filters.limit) return false
    for (const row of rows) {
      if (name === 'configs' || name === 'schemas') {
        const key =
          name === 'schemas' ? row.namespace : JSON.stringify([row.namespace, row.scope_type, row.scope_id])
        if (!key || ids.has(key)) return false
        ids.add(key)
        if (name === 'configs') {
          if (!Number.isSafeInteger(row.revision)) return false
          for (const field of ['namespace', 'scope_type', 'scope_id']) {
            if (filters[field] !== undefined && filters[field] !== row[field]) return false
          }
        }
        continue
      }
      const id = name === 'queues' ? row.queue : name === 'workers' ? row.worker_id : row.id
      if (!id || ids.has(id)) return false
      ids.add(id)
      if (operation === 'listAttempts' && row.job_id !== first) return false
      if (operation === 'listScheduleRuns' && row.schedule_id !== first) return false
      if (operation === 'previewDeadJobs') {
        if (row.last_error_code != null && !publicErrorCode.test(row.last_error_code)) return false
        if (filters.error_code !== undefined && row.last_error_code !== filters.error_code) return false
        // Both the SDK and the filter form use canonical UTC milliseconds.
        if (typeof filters.finished_from === 'string' && row.finished_at < filters.finished_from)
          return false
        if (typeof filters.finished_before === 'string' && row.finished_at >= filters.finished_before)
          return false
      }
      if (name === 'workers') {
        if (filters.status !== undefined && row.status !== filters.status) return false
        if (
          filters.queue !== undefined &&
          (!Array.isArray(row.queues) || !row.queues.includes(filters.queue))
        )
          return false
        if (
          filters.job_type !== undefined &&
          (!Array.isArray(row.job_types) || !row.job_types.includes(filters.job_type))
        )
          return false
        continue
      }
      for (const key of ['status', 'job_type', 'queue', 'run_id']) {
        if (filters[key] !== undefined && row[key] !== filters[key]) return false
      }
    }
  }
  return true
}

function transport(token: string, send: typeof fetch): typeof fetch {
  return (url, init = {}) => {
    const headers = new Headers(init.headers)
    headers.set('Accept', 'application/json')
    if (token) headers.set('Authorization', `Bearer ${token}`)
    // A confirmed 100-item replay at one start/s can take 99 s by design.
    const replay = init.method === 'POST' && String(url).endsWith('/api/v1/jobs/replay')
    const deadline = AbortSignal.timeout(replay ? 120_000 : 15_000)
    const signal = init.signal ? AbortSignal.any([init.signal, deadline]) : deadline
    if (init.method === 'POST') headers.set('X-JobLoom-Request', 'console')
    return send(url, {
      ...init,
      headers,
      signal,
      redirect: 'error',
      cache: 'no-store',
      credentials: 'same-origin',
    })
  }
}

async function read(send: typeof fetch, path: string, signal: AbortSignal): Promise<unknown> {
  let response: Response
  try {
    response = await send(path, { signal })
  } catch {
    throw new JobLoomApiError('backend_unavailable', 0)
  }
  if (response.status === 401) throw new JobLoomApiError('unauthorized', 401)
  if (response.status === 403) throw new JobLoomApiError('forbidden', 403)
  if (!response.ok) throw new JobLoomApiError('backend_unavailable', response.status)
  try {
    return await response.json()
  } catch {
    throw invalid()
  }
}

function createService(id: string, base: string, access: Permission[], send: typeof fetch): Service {
  return {
    id,
    permissions: access,
    async call<K extends Operation>(
      signal: AbortSignal | undefined,
      operation: K,
      ...args: Args<K>
    ): Promise<Reply<K>> {
      const contract = operations[operation]
      if (!contract || !access.includes(contract.permission)) throw new JobLoomApiError('forbidden', 403)
      const write = contract.permission !== 'ops:read'
      const reject = () => new JobLoomApiError(write ? 'outcome_unknown' : 'invalid_response', 0)
      const client = new JobLoomOpsClient(base, {
        signal,
        fetch: async (url, init) => {
          const response = await send(url, init)
          if (response.ok && response.status !== contract.status) throw reject()
          return response
        },
      })
      // Keep the receiver: the SDK stores its base and options in private fields.
      const invoke = client[operation] as (...values: Args<K>) => Promise<Reply<K>>
      const result = await invoke.apply(client, args)
      if (!contract.valid(result) || !matchesRequest(operation, args, result)) throw reject()
      return result
    },
  }
}

/** Load only same-mount configuration. Gateway paths are a closed grammar,
 * not URLs supplied by the server or the address bar. */
export async function connect(
  page: URL,
  token: string,
  signal: AbortSignal,
  send: typeof fetch = globalThis.fetch,
): Promise<Mount> {
  if (token && (token.length > 8192 || !bearer.test(token))) throw new JobLoomApiError('unauthorized', 401)
  requireShape(page.pathname.endsWith('/') || page.pathname.endsWith('/index.html'))
  const root = new URL('.', page).pathname
  requireShape(root.startsWith('/') && !root.startsWith('//') && !/[\\]/.test(root))
  const parsed = bootstrap.safeParse(await read(transport('', send), `${root}jobloom-config.json`, signal))
  requireShape(parsed.success)
  const config = parsed.data
  const transportWithAuth = transport(token, send)
  const requestedLayout = page.searchParams.get('layout'),
    requestedTheme = page.searchParams.get('theme')
  const layout =
    requestedLayout === 'embed' || requestedLayout === 'standalone' ? requestedLayout : config.layout
  const theme = requestedTheme === 'light' || requestedTheme === 'dark' ? requestedTheme : 'auto'
  const base = root.slice(0, -1)
  const gateway = config.source === 'gateway'
  if (!gateway)
    return {
      layout,
      theme,
      gateway,
      services: [createService('local', base, grants(config.permissions), transportWithAuth)],
    }
  const inventory = await read(transportWithAuth, `${root}services?permissions=1`, signal)
  requireShape(object(inventory) && Array.isArray(inventory.services) && inventory.services.length)
  const entries: unknown[] = inventory.services
  const seen = new Set<string>()
  const services = entries.map((row) => {
    requireShape(object(row) && typeof row.id === 'string' && serviceId.test(row.id) && !seen.has(row.id))
    seen.add(row.id)
    const direct = row.base_path === '' && row.id === 'local' && entries.length === 1
    requireShape(direct || row.base_path === `/services/${row.id}`)
    return createService(
      row.id,
      base + row.base_path,
      direct ? ['ops:read'] : grants(row.permissions),
      transportWithAuth,
    )
  })
  return { layout, theme, gateway, services }
}

/** Translate only the finite machine vocabulary. Never trust an upstream message. */
export function problem(error: unknown) {
  if (
    error instanceof JobLoomApiError &&
    (error.code === 'invalid_response' || errorCodes.some((code) => code === error.code))
  )
    return error.code
  return 'internal_error'
}

export function permitted(service: Service, op: Operation) {
  return service.permissions.includes(operations[op].permission)
}
