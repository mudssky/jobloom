import type { ErrorCode, JobStatus, RunStatus, WorkerStatus } from '../types.js'
import { JobLoomError } from './domain.js'
import { validPhaseLabel } from '../step-wire.js'
import { targetFields } from './dispatch.js'
import type {
  ClaimRequest, EnqueueRequest, JobFilter, JsonValue, ResourceLimitInput, RunFilter, StorePage,
  SubmitRunRequest, Worker, WorkerFilter, WorkerHeartbeat, WorkerRegistration,
} from './domain.js'

export { TOKEN_MAX } from '../ordinal.js'
export const INT_MAX = 2147483647
export const DEFAULT_LEASE = 30000

export function check(value: unknown, code: ErrorCode = 'invalid_argument'): asserts value {
  if (!value) throw new JobLoomError(code)
}

export function integer(value: number, min = 1, max = INT_MAX): number {
  check(Number.isSafeInteger(value) && value >= min && value <= max)
  return value
}

export function instant(ms: number): number {
  return integer(ms, 0, 99_999_999_999_999)
}

export function deadline(now: number, leaseMs = DEFAULT_LEASE): number {
  return instant(now + integer(leaseMs, 1, Number.MAX_SAFE_INTEGER))
}

export function newId(prefix: string): string {
  return prefix + '_' + crypto.randomUUID().replaceAll('-', '')
}

export function text(value: string): string {
  check(typeof value === 'string' && value.trim().length > 0 && !/[\p{Cc}\p{Cs}]/u.test(value))
  return value
}

export function optional(value: string | undefined): string | undefined {
  if (value === undefined || value === '') return undefined
  check(typeof value === 'string' && !/[\u0000\p{Cs}]/u.test(value))
  return value
}

export function resource(value: string): string {
  check(text(value) !== '.' && value !== '..' && !/[\\/]/.test(value))
  return value
}

const customCodePattern = /^[a-z][a-z0-9_.-]{0,63}$/

export function customErrorCode(value: string): string {
  check(typeof value === 'string' && customCodePattern.test(value))
  return value
}

export function phaseLabel(value: string): string {
  check(validPhaseLabel(value))
  return value
}

/** Avoid locale collation and UTF-16 surrogate ordering for non-ASCII names. */
export function compare(a: string, b: string): number {
  if (a === b) return 0
  if (!/[\uD800-\uDFFF]/.test(a) && !/[\uD800-\uDFFF]/.test(b)) return a < b ? -1 : 1
  const left = new TextEncoder().encode(a), right = new TextEncoder().encode(b)
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    if (left[i] !== right[i]) return left[i]! - right[i]!
  }
  return left.length - right.length
}

/** Validate the actual data, not a toJSON result. Reject cycles, accessors,
 * holes, exotic objects and nonfinite numbers instead of silently losing them. */
export function json(value: JsonValue, maxDepth = 256, budget = Infinity): JsonValue {
  const parents = new Set<object>()
  function visit(v: unknown, depth: number): void {
    // A shared subtree expands once per reference in JSON. Charge a lower
    // bound in wire bytes during traversal, before cloning or stringifying.
    if (budget !== Infinity) budget -= typeof v === 'string' ? v.length + 2 : 1
    check(depth <= maxDepth && budget >= 0)
    if (v === null || typeof v === 'boolean' || typeof v === 'string') return
    if (typeof v === 'number') { check(Number.isFinite(v)); return }
    check(typeof v === 'object' && !parents.has(v))
    const prototype = Object.getPrototypeOf(v)
    const array = Array.isArray(v)
    check(array ? prototype === Array.prototype : prototype === null || prototype === Object.prototype)
    if (array) check(v.length <= budget)
    const keys = Reflect.ownKeys(v)
    if (array) check(keys.length === v.length + 1)
    parents.add(v)
    for (const key of keys) {
      if (array && key === 'length') continue
      check(typeof key === 'string' && (!array || (/^(0|[1-9]\d*)$/.test(key) && Number(key) < v.length)))
      if (!array && budget !== Infinity) budget -= key.length + 3
      const prop = Object.getOwnPropertyDescriptor(v, key)
      check(prop && prop.enumerable && 'value' in prop)
      visit(prop.value, depth + 1)
    }
    parents.delete(v)
  }
  try {
    visit(value, 0)
    return structuredClone(value)
  } catch {
    throw new JobLoomError('invalid_argument')
  }
}

export function normalizeEnqueue(r: EnqueueRequest) {
  check(r && typeof r === 'object' && (r.disposable === undefined || typeof r.disposable === 'boolean'))
  return {
    jobType: text(r.jobType), queue: text(r.queue ?? 'default'),
    priority: integer(r.priority ?? 0, -2147483648), maxAttempts: integer(r.maxAttempts ?? 3),
    payload: json(r.payload === undefined ? {} : r.payload),
    itemKey: optional(r.itemKey), dedupKey: optional(r.dedupKey), concurrencyKey: optional(r.concurrencyKey),
    submissionId: optional(r.submissionId),
    traceParent: optional(r.traceParent), cacheKey: optional(r.cacheKey),
    runAt: r.runAt === undefined ? undefined : instant(r.runAt), disposable: r.disposable ?? false,
    executionTimeoutMs: r.executionTimeoutMs === undefined ? undefined : integer(r.executionTimeoutMs, 1, 86400000),
    expiresAt: r.expiresAt === undefined ? undefined : instant(r.expiresAt),
  }
}

export type Input = ReturnType<typeof normalizeEnqueue>

export function normalizeClaim(r: ClaimRequest) {
  check(r && (r.acceptedJobTypes === undefined || Array.isArray(r.acceptedJobTypes)))
  return {
    queue: text(r.queue ?? 'default'), workerId: text(r.workerId), limit: integer(r.limit ?? 1),
    leaseMs: integer(r.leaseMs ?? DEFAULT_LEASE, 1, Number.MAX_SAFE_INTEGER),
    acceptedJobTypes: r.acceptedJobTypes === undefined ? undefined : Array.from(r.acceptedJobTypes, v => text(v)),
  }
}

export function normalizeRun(r: SubmitRunRequest) {
  check(r && Array.isArray(r.items))
  integer(r.items.length)
  const taskType = text(r.taskType), queue = text(r.queue ?? 'default')
  const maxAttempts = integer(r.maxAttempts ?? 3), runConcurrency = integer(r.runConcurrency ?? 1)
  const seen = new Set<string>()
  const items = Array.from(r.items, item => {
    check(item && typeof item === 'object')
    const input = normalizeEnqueue({
      jobType: taskType, queue, maxAttempts, itemKey: item.itemKey, dedupKey: item.dedupKey,
      concurrencyKey: item.concurrencyKey,
      executionTimeoutMs: item.executionTimeoutMs, expiresAt: item.expiresAt,
      payload: item.payload, priority: item.priority, traceParent: item.traceParent, cacheKey: item.cacheKey,
    })
    if (input.dedupKey) {
      check(!seen.has(input.dedupKey), 'already_exists')
      seen.add(input.dedupKey)
    }
    return input
  })
  return {
    taskType, queue, maxAttempts, runConcurrency, items,
    metadata: r.metadata === undefined ? undefined : json(r.metadata),
    onFinish: r.onFinish === undefined ? undefined : targetFields(r.onFinish, true),
  }
}

export function page(p: StorePage) {
  const limit = integer(p.limit ?? 50, 1, 201)
  const before = p.before === undefined ? undefined : { ms: instant(p.before.ms), id: resource(p.before.id) }
  return { limit, before }
}

export const jobStatuses: readonly JobStatus[] = ['pending', 'running', 'retry_wait', 'completed', 'dead', 'cancelled']
export const runStatuses: readonly RunStatus[] = ['pending', 'running', 'completed', 'failed', 'partial_failed', 'cancelled']
export const workerStatuses: readonly WorkerStatus[] = ['online', 'draining', 'offline']

function stringList(values: readonly string[] | undefined, max: number): string[] {
  if (values === undefined) return []
  check(Array.isArray(values) && values.length <= max)
  return Array.from(values, v => text(v))
}

export function normalizeWorkerUpsert(r: WorkerRegistration) {
  check(r && typeof r === 'object')
  const { hasMetadata: _, ...patch } = normalizeWorkerHeartbeat(r)
  return {
    ...patch,
    serviceName: r.serviceName === undefined ? 'default' : text(r.serviceName),
    queues: patch.queues ?? [], jobTypes: patch.jobTypes ?? [],
    concurrency: patch.concurrency ?? 1, status: patch.status ?? 'online',
  }
}

export function normalizeWorkerHeartbeat(r: WorkerHeartbeat) {
  check(r && typeof r === 'object')
  if (r.status !== undefined) check(workerStatuses.includes(r.status))
  return {
    workerId: text(r.workerId),
    status: r.status,
    ttlMs: integer(r.ttlMs === undefined ? DEFAULT_LEASE : r.ttlMs, 1, Number.MAX_SAFE_INTEGER),
    queues: r.queues === undefined ? undefined : stringList(r.queues, 64),
    jobTypes: r.jobTypes === undefined ? undefined : stringList(r.jobTypes, 1024),
    concurrency: r.concurrency === undefined ? undefined : integer(r.concurrency, 1, 4096),
    hasMetadata: r.metadata !== undefined,
    metadata: r.metadata === undefined ? undefined : json(r.metadata),
  }
}

export function workersFilter(f: WorkerFilter = {}) {
  check(f && typeof f === 'object')
  check(f.status === undefined || workerStatuses.includes(f.status))
  if (f.queue !== undefined) text(f.queue)
  if (f.jobType !== undefined) text(f.jobType)
  return f
}

/** Project expiry before filtering, without changing the stored heartbeat. */
export function projectWorkers(rows: Iterable<Worker>, now: number, filter: WorkerFilter): Worker[] {
  const out: Worker[] = []
  for (const row of rows) {
    const status = row.expiresAt <= now ? 'offline' : row.status
    if ((!filter.status || status === filter.status) &&
        (!filter.queue || row.queues.includes(filter.queue)) &&
        (!filter.jobType || row.jobTypes.includes(filter.jobType))) {
      out.push(row.status === status ? row : { ...row, status })
    }
  }
  return out
}

export function normalizeResourceLimit(r: ResourceLimitInput) {
  check(r && typeof r === 'object')
  const resourceKey = text(r.resourceKey)
  const maxConcurrency = r.maxConcurrency === undefined ? undefined : integer(r.maxConcurrency, 1, INT_MAX)
  const minIntervalMs = r.minIntervalMs === undefined ? undefined : integer(r.minIntervalMs, 0, 99_999_999_999_999)
  check(maxConcurrency !== undefined || minIntervalMs !== undefined)
  return { resourceKey, maxConcurrency, minIntervalMs }
}

export function jobsFilter(f: JobFilter) {
  check(f.status === undefined || jobStatuses.includes(f.status))
  if (f.queue !== undefined) text(f.queue)
  if (f.jobType !== undefined) text(f.jobType)
  if (f.runId !== undefined) resource(f.runId)
  return { ...f, ...page(f) }
}

export function runsFilter(f: RunFilter) {
  check(f.status === undefined || runStatuses.includes(f.status))
  return { ...f, ...page(f) }
}

/** Apply an exclusive boundary before limiting. Snapshot only the returned page. */
export function paginate<T extends { id: string }>(rows: T[], p: StorePage, time: (row: T) => number): T[] {
  const { limit, before } = page(p)
  return structuredClone(rows
    .filter(v => !before || time(v) < before.ms || (time(v) === before.ms && compare(v.id, before.id) < 0))
    .sort((a, b) => time(b) - time(a) || compare(b.id, a.id)).slice(0, limit))
}
