import { errorCodes } from '../types.js'
import type { BatchRetryItem, ErrorCode, HealthSnapshot } from '../types.js'
import {
  builtinRuntimeConfigSchema, configObject, RUNTIME_NAMESPACE, validConfigNamespace, validScopeType,
} from './config.js'
import { JobLoomError } from './domain.js'
import type { ConfigStore, GovernanceReader, OpsReader, StorePage } from './domain.js'
import type { DispatchReader } from './dispatch.js'
import * as dispatch from './dispatch-fetch.js'
import { deadFilter, selection as replaySelection } from './governance.js'
import type { Awaitable } from './policy.js'
import type { JobLoom } from './runtime.js'
import { check, compare, instant, integer, jobStatuses, phaseLabel, resource, runStatuses, text, workerStatuses } from './validation.js'
import {
  attemptView, configSchemaView, configView, deadView, executionView, healthView, jobView, pauseView, runView, scheduleView,
  statsView, workerView,
} from './views.js'

export type Permission = 'ops:read' | 'ops:control' | 'ops:replay' | 'ops:maintenance' | 'ops:dispatch'
export type FetchHandler = (request: Request) => Promise<Response>
export interface FetchOptions {
  /** Host prefix only, without /api/v1. Matched exactly once at a segment boundary. */
  mount?: string
  /** Mutations require both this switch and an explicit authorizer grant. */
  writes?: boolean
  /** Verify credentials and check the specific capability. Return 'unauthorized'
   * for missing or invalid authentication; false for a valid but denied caller. */
  authorize?: (request: Request, permission: Permission) => Awaitable<boolean | 'unauthorized'>
  /** Only these reviewed phase/error labels may appear on public rows. */
  publicLabels?: readonly string[]
}

const status: Record<ErrorCode, number> = {
  invalid_argument: 400, unauthorized: 401, forbidden: 403, not_found: 404,
  already_exists: 409, invalid_state_transition: 409, schedule_already_running: 409, fencing_mismatch: 409,
  rate_limited: 429, internal_error: 500, backend_unavailable: 503, registry_not_configured: 503, outcome_unknown: 503,
}

const routes = new Map<string, Permission>()
for (const path of ['health', 'jobs', 'jobs/dead', 'jobs/:id/attempts', 'runs', 'schedules', 'schedules/:id/runs',
  'schedules/definitions', 'schedules/:id/deliveries', 'runs/:id/finishes',
  'queues/stats', 'queues/pauses', 'workers', 'configs', 'config-schemas']) {
  routes.set('GET ' + path, 'ops:read')
}
for (const path of [
  'jobs/:id/cancel', 'runs/:id/pause', 'runs/:id/resume', 'runs/:id/cancel',
  'schedules/:id/run', 'schedules/:id/pause', 'schedules/:id/resume',
  'configs', 'configs/delete', 'queues/pause', 'queues/resume',
]) routes.set('POST ' + path, 'ops:control')
for (const path of ['jobs/:id/retry', 'jobs/retry-batch', 'jobs/replay', 'runs/:id/rerun-failed', 'runs/:id/clone']) {
  routes.set('POST ' + path, 'ops:replay')
}
routes.set('POST maintenance/expire', 'ops:maintenance')
for (const command of ['declare', 'set-paused', 'unregister', 'dispatch']) {
  routes.set('POST schedules/' + command, 'ops:dispatch')
}

function problem(error: unknown) {
  const code = error instanceof JobLoomError && errorCodes.includes(error.code) ? error.code : 'internal_error'
  return { code, message: code.replaceAll('_', ' ') }
}

function respond(value: unknown, status = 200) {
  const headers = new Headers({ 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff' })
  if (status === 401) headers.set('WWW-Authenticate', 'Bearer')
  return Response.json(value, { status, headers })
}

function decode(value: string) {
  try { return decodeURIComponent(value) } catch { throw new JobLoomError('invalid_argument') }
}

export function opsPrefix(mount = '') {
  const base = mount.replace(/\/+$/, '')
  check(!base || (base.startsWith('/') && !/[?#\\\s]/.test(base) &&
    base.slice(1).split('/').every(part => resource(decode(part)))))
  return base + '/api/v1/'
}

export async function requireGrant(request: Request, permission: Permission, authorize: FetchOptions['authorize']) {
  check(authorize, 'forbidden')
  let grant: boolean | 'unauthorized'
  try { grant = await authorize(request, permission) } catch (error) {
    if (error instanceof JobLoomError && error.code === 'unauthorized') throw error
    throw new JobLoomError('forbidden')
  }
  check(grant === true, grant === 'unauthorized' ? 'unauthorized' : 'forbidden')
}

export function errorResponse(error: unknown) {
  const body = problem(error)
  return respond(body, status[body.code])
}

const encoder = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: true })

function encodeCursor(ms: number, id: string): string {
  const bytes = encoder.encode(instant(ms) + ':' + resource(id))
  return btoa(String.fromCharCode(...bytes)).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '')
}

function decodeCursor(value: string) {
  check(/^[A-Za-z0-9_-]{1,1024}$/.test(value))
  try {
    const binary = atob(value.replaceAll('-', '+').replaceAll('_', '/'))
    const decoded = decoder.decode(Uint8Array.from(binary, ch => ch.charCodeAt(0)))
    const index = decoded.indexOf(':')
    check(index > 0)
    const ms = instant(Number(decoded.slice(0, index))), id = resource(decoded.slice(index + 1))
    check(encodeCursor(ms, id) === value)
    return { ms, id }
  } catch {
    throw new JobLoomError('invalid_argument')
  }
}

function query(url: URL, filters: string[] = []) {
  // URLSearchParams alone replaces malformed UTF-8 instead of rejecting it.
  const args = filterQuery(url, ['limit', 'cursor', ...filters])
  const raw = args.get('limit') ?? '50'
  const limit = integer(Number(raw), 1, 200)
  check(String(limit) === raw)
  const cursor = args.get('cursor')
  const page: StorePage = { limit: limit + 1, before: cursor ? decodeCursor(cursor) : undefined }
  return { page, limit, args }
}

function wireInstant(value: string | null) {
  if (value === null) return undefined
  const ms = instant(Date.parse(value))
  check(new Date(ms).toISOString() === value)
  return ms
}

function filterQuery(url: URL, allowed: string[]) {
  decode(url.search)
  if (url.search) check(url.search.slice(1).split('&').every(Boolean))
  const args = url.searchParams, keys = new Set(allowed)
  for (const [key, value] of args) {
    check(keys.delete(key))
    text(value)
  }
  return args
}

function statusFilter<T extends string>(args: URLSearchParams, allowed: readonly T[]): T | undefined {
  const raw = args.get('status')
  if (raw === null) return undefined
  const state = allowed.find(value => value === raw)
  check(state !== undefined)
  return state
}

function projectPage<T extends {id: string}>(
  key: string, rows: T[], limit: number, view: (row: T) => unknown, time: (row: T) => number,
) {
  const last = rows[limit - 1]
  return {
    [key]: rows.slice(0, limit).map(view),
    next_cursor: rows.length > limit && last ? encodeCursor(time(last), last.id) : undefined,
  }
}

async function jsonBody(request: Request, original?: { text: string }) {
  check(!request.headers.has('content-encoding'))
  const type = request.headers.get('content-type')
  check(!type || type.split(';')[0]!.trim().toLowerCase() === 'application/json')
  check(request.body && !request.bodyUsed)
  const source = request.body.getReader()
  try {
    const bytes = new Uint8Array(65536)
    let used = 0
    for (;;) {
      const part = await source.read()
      if (part.done) break
      if (used + part.value.byteLength > bytes.length) {
        void source.cancel().catch(() => {})
        throw new JobLoomError('invalid_argument')
      }
      bytes.set(part.value, used)
      used += part.value.byteLength
    }
    const raw = decoder.decode(bytes.subarray(0, used))
    // Each object member contributes one colon outside string literals.
    // JSON.parse collapses duplicates, including escaped spellings of a key.
    let fields = 0
    const body: unknown = JSON.parse(raw, (_, value: unknown) => {
      if (configObject(value)) fields += Object.keys(value).length
      return value
    })
    let quoted = false, separators = 0
    for (let i = 0; i < raw.length; i++) {
      if (quoted && raw[i] === '\\') i++
      else if (raw[i] === '"') quoted = !quoted
      else if (!quoted && raw[i] === ':') separators++
    }
    check(configObject(body) && separators === fields)
    if (original) original.text = raw
    return body
  } catch {
    throw new JobLoomError('invalid_argument')
  } finally {
    source.releaseLock()
  }
}

async function selection(request: Request): Promise<string[]> {
  const body = await jsonBody(request)
  const ids = body.job_ids
  check(Object.keys(body).length === 1 && Array.isArray(ids) && ids.length > 0 && ids.length <= 100)
  check(new Set(ids).size === ids.length && ids.every((id): id is string =>
    typeof id === 'string' && [...resource(id)].length <= 255))
  return ids
}

function configName(value: unknown): string {
  check(typeof value === 'string' && [...text(value)].length <= 255)
  return value
}

type Reader = OpsReader & Partial<GovernanceReader & DispatchReader>

function mount(reader: Reader, health: () => Awaitable<HealthSnapshot>, options: FetchOptions,
  app?: JobLoom): FetchHandler {
  const { authorize } = options
  const writes = options.writes === true
  const prefix = opsPrefix(options.mount)
  const labels = new Set(options.publicLabels?.map(phaseLabel))

  return async request => {
    try {
      const url = new URL(request.url)
      check(url.pathname.startsWith(prefix), 'not_found')
      const parts = url.pathname.slice(prefix.length).split('/')
      const path = parts.length === 3 ? parts[0] + '/:id/' + parts[2] : parts.join('/')
      const permission = routes.get(request.method + ' ' + path)
      check(permission, 'not_found')
      if (permission !== 'ops:read') check(app && writes && authorize, 'forbidden')
      if (authorize) await requireGrant(request, permission, authorize)
      const id = parts.length === 3 ? resource(decode(parts[1]!)) : ''
      if (permission === 'ops:read') {
        switch (path) {
          case 'schedules/definitions': {
            const value = filterQuery(url, ['id']).get('id')
            const selected = value === null ? undefined : resource(value)
            check(reader.listScheduleDefinitions, 'not_found')
            return respond(dispatch.definitions(await reader.listScheduleDefinitions(selected), selected))
          }
          case 'schedules/:id/deliveries': {
            const { page, limit } = query(url)
            check(reader.listScheduleDeliveries, 'not_found')
            const rows = await reader.listScheduleDeliveries(id, page)
            const views = dispatch.deliveries(rows, id, limit + 1)
            return respond(projectPage('deliveries', views, limit, row => row, row => Date.parse(row.started_at)))
          }
          case 'runs/:id/finishes': {
            check(!url.search)
            check(reader.listRunFinishes, 'not_found')
            return respond(dispatch.finishes(await reader.listRunFinishes(id), id))
          }
          case 'queues/pauses': {
            const { page, limit, args } = query(url, ['queue'])
            check(reader.listQueuePauses, 'not_found')
            const rows = await reader.listQueuePauses({ ...page, queue: args.get('queue') ?? undefined })
            return respond(projectPage('pauses', rows, limit, pauseView, p => p.pausedAt))
          }
          case 'jobs/dead': {
            const { page, limit, args } = query(url, ['queue', 'job_type', 'error_code', 'finished_from', 'finished_before'])
            const errorCode = args.get('error_code') ?? undefined
            check(limit <= 100 && (errorCode === undefined || labels.has(errorCode)))
            const filter = deadFilter({
              ...page, errorCode, queue: args.get('queue') ?? undefined, jobType: args.get('job_type') ?? undefined,
              finishedFrom: wireInstant(args.get('finished_from')), finishedBefore: wireInstant(args.get('finished_before')),
            })
            check(reader.previewDeadJobs, 'not_found')
            const rows = await reader.previewDeadJobs(filter)
            return respond(projectPage('jobs', rows, limit, j => deadView(j, labels), j => j.finishedAt))
          }
          case 'jobs': {
            const { page, args, limit } = query(url, ['queue', 'job_type', 'status', 'run_id'])
            const rows = await reader.listJobs({
              ...page, queue: args.get('queue') ?? undefined, jobType: args.get('job_type') ?? undefined,
              runId: args.get('run_id') ?? undefined, status: statusFilter(args, jobStatuses),
            })
            return respond(projectPage('jobs', rows, limit, j => jobView(j, labels), j => j.createdAt))
          }
          case 'jobs/:id/attempts': {
            const { page, limit } = query(url)
            return respond(projectPage('attempts', await reader.listAttempts(id, page), limit,
              a => attemptView(a, labels), a => a.startedAt))
          }
          case 'runs': {
            const { page, args, limit } = query(url, ['status'])
            const rows = await reader.listRuns({ ...page, status: statusFilter(args, runStatuses) })
            return respond(projectPage('runs', rows, limit, runView, r => r.createdAt))
          }
          case 'schedules/:id/runs': {
            const { page, limit } = query(url)
            return respond(projectPage('runs', await reader.listScheduleRuns(id, page), limit, executionView, r => r.startedAt))
          }
          case 'workers': {
            const args = filterQuery(url, ['status', 'queue', 'job_type'])
            const rows = await reader.listWorkers({
              status: statusFilter(args, workerStatuses),
              queue: args.get('queue') ?? undefined,
              jobType: args.get('job_type') ?? undefined,
            })
            return respond({ workers: rows.map(workerView) })
          }
          case 'configs': {
            const args = filterQuery(url, ['namespace', 'scope_type', 'scope_id'])
            const cfgReader = reader as Partial<ConfigStore>
            check(typeof cfgReader.listConfigs === 'function', 'backend_unavailable')
            const ns = args.get('namespace') ?? undefined
            if (ns !== undefined) check(validConfigNamespace(ns))
            const st = args.get('scope_type') ?? undefined
            check(st === undefined || validScopeType(st))
            const rows = await cfgReader.listConfigs({
              namespace: ns,
              scopeType: st,
              scopeId: args.get('scope_id') ?? undefined,
            })
            return respond({ configs: rows.map(configView) })
          }
        }
        check(!url.search)
        if (path === 'health') return respond(healthView(await health()))
        if (path === 'queues/stats') return respond({ queues: (await reader.queueStats()).map(statsView) })
        if (path === 'schedules') return respond({ schedules: (await reader.listSchedules()).map(scheduleView) })
        if (path === 'config-schemas') {
          const cfgReader = reader as Partial<ConfigStore>
          check(typeof cfgReader.listConfigSchemas === 'function', 'backend_unavailable')
          const stored = await cfgReader.listConfigSchemas()
          const byNs = new Map(stored.map(s => [s.namespace, s]))
          byNs.set(RUNTIME_NAMESPACE, builtinRuntimeConfigSchema())
          const schemas = [...byNs.values()].sort((a, b) => compare(a.namespace, b.namespace))
          return respond({ schemas: schemas.map(configSchemaView) })
        }
        throw new JobLoomError('not_found')
      }

      check(app, 'forbidden')
      check(!url.search)
      const store = app.backend
      check(!store.readOnly, 'forbidden')
      if (permission === 'ops:dispatch') {
        const raw = { text: '' }
        const body = await jsonBody(request, raw)
        return respond(await dispatch.write(app, parts[1]!, body, raw.text))
      }
      if (path === 'queues/pause' || path === 'queues/resume') {
        const body = await jsonBody(request)
        const { queue, job_type: type } = body
        check(Object.keys(body).every(k => k === 'queue' || k === 'job_type') && typeof queue === 'string')
        check(type === undefined || typeof type === 'string')
        text(queue)
        if (type !== undefined) text(type)
        const pause = path === 'queues/pause'
        const state = type === undefined
          ? await (pause ? app.pauseQueue(queue) : app.resumeQueue(queue))
          : await (pause ? app.pauseJobType(queue, type) : app.resumeJobType(queue, type))
        check(state?.queue === queue && state.jobType === type && state.paused === pause, 'outcome_unknown')
        return respond({ queue: state.queue, job_type: state.jobType, paused: state.paused })
      }
      if (path === 'maintenance/expire') {
        const body = await jsonBody(request)
        check(Object.keys(body).every(k => k === 'limit'))
        check(body.limit === undefined || typeof body.limit === 'number')
        const limit = integer(body.limit === undefined ? 16 : body.limit, 1, 64)
        const expired = await app.expireJobs(limit)
        check(Number.isInteger(expired) && expired >= 0 && expired <= limit, 'outcome_unknown')
        return respond({ expired })
      }
      if (path === 'jobs/replay') {
        const body = await jsonBody(request)
        check(Object.keys(body).every(k => k === 'targets' || k === 'max_per_second') && Array.isArray(body.targets))
        const maxPerSecond = body.max_per_second
        check(maxPerSecond === undefined || typeof maxPerSecond === 'number')
        const selection = body.targets.map(target => {
          check(configObject(target) && Object.keys(target).every(k => k === 'id' || k === 'fencing_token'))
          check(typeof target.id === 'string' && typeof target.fencing_token === 'string')
          return { id: target.id, fencingToken: target.fencing_token }
        })
        const { targets } = replaySelection({ targets: selection, maxPerSecond })
        const outcomes = await app.replayDeadJobs({ targets, maxPerSecond, signal: request.signal })
        check(outcomes.length === targets.length, 'outcome_unknown')
        const results = outcomes.map((item, index) => {
          check(item.id === targets[index]!.id && typeof item.ok === 'boolean', 'outcome_unknown')
          if (item.ok) return { id: item.id, ok: true }
          check(item.error && errorCodes.includes(item.error.code), 'outcome_unknown')
          return { id: item.id, ok: false, error: problem(new JobLoomError(item.error.code)) }
        })
        return respond({ results })
      }
      if (path === 'configs' || path === 'configs/delete') {
        const obj = await jsonBody(request)
        const { scope_type: scopeType, namespace, expected_revision: expectedRevision } = obj
        const scopeId = configName(obj.scope_id)
        check(validScopeType(scopeType) && (namespace === undefined || validConfigNamespace(namespace)))
        const allowed = new Set(['scope_type', 'scope_id', 'namespace'])
        if (path === 'configs/delete') {
          check(Object.keys(obj).every(k => allowed.has(k)))
          return respond({ deleted: await app.deleteConfig(scopeType, scopeId, namespace) })
        }
        allowed.add('config').add('expected_revision').add('updated_by')
        check(Object.keys(obj).every(k => allowed.has(k)) && configObject(obj.config))
        check(expectedRevision === undefined || typeof expectedRevision === 'number')
        const entry = await app.upsertConfig({
          scopeType, scopeId, namespace, config: obj.config, expectedRevision,
          updatedBy: obj.updated_by === undefined ? undefined : configName(obj.updated_by),
        })
        return respond(configView(entry))
      }
      if (path === 'jobs/retry-batch') {
        const ids = await selection(request)
        const results: BatchRetryItem[] = []
        for (const job of ids) {
          try {
            await store.retryDeadJob(job)
            results.push({ id: job, ok: true })
          } catch (error) {
            results.push({ id: job, ok: false, error: problem(error) })
          }
        }
        return respond({ results })
      }
      check(request.body === null)
      switch (path) {
        case 'schedules/:id/run': return respond(executionView(await app.acceptScheduleNow(id)), 202)
        case 'schedules/:id/pause': return respond(scheduleView(await store.pauseSchedule(id)))
        case 'schedules/:id/resume': return respond(scheduleView(await store.resumeSchedule(id)))
        case 'runs/:id/pause': return respond(runView(await store.pauseRun(id)))
        case 'runs/:id/resume': return respond(runView(await store.resumeRun(id)))
        case 'runs/:id/cancel': return respond(runView(await store.cancelRun(id)))
        case 'runs/:id/rerun-failed': return respond(runView(await store.rerunFailed(id)), 201)
        case 'runs/:id/clone': return respond(runView(await store.cloneRun(id)), 201)
        case 'jobs/:id/retry': return respond(jobView(await store.retryDeadJob(id), labels))
        case 'jobs/:id/cancel': return respond(jobView(await store.cancelJob(id), labels))
        default: throw new JobLoomError('not_found')
      }
    } catch (error) { return errorResponse(error) }
  }
}

/** Mount v1 operations. Reads are trusted-local by default; remote
 * hosts must authenticate them too. Cookie-based writes require host CSRF protection. */
export function createFetchHandler(app: JobLoom, options: FetchOptions = {}): FetchHandler {
  return mount(app.backend, () => app.health(), options, app)
}

/** Mount an inspection-only source. An authorizer cannot turn this into a controller. */
export function createReadOnlyHandler(reader: Reader, health: () => Awaitable<HealthSnapshot>,
  options: Omit<FetchOptions, 'writes'> = {}): FetchHandler {
  return mount(reader, health, options)
}
