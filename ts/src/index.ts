import {
  exact, matchesDefinition, matchesIntent, name, time, validDefinitions, validDeliveries, validFinishes, validWrite,
} from './dispatch-wire.js'
import type { DispatchWrite } from './dispatch-wire.js'
import { isOrdinal } from './ordinal.js'
import { validJobSteps } from './step-wire.js'
import { readStepJson } from './strict-json.js'
import { calendarView, normalizeTimezone } from './timezone.js'
import { errorCodes } from './types.js'
import type {
  DeclareScheduleRequest, DispatchScheduleRequest, RunFinishHistory, ScheduleDefinition, ScheduleDefinitionQuery,
  ScheduleDefinitions, ScheduleDelivery, ScheduleDeliveryPage, SetSchedulePausedRequest, UnregisterScheduleRequest,
  AttemptView, BatchRetryItem, ConfigList, ConfigQuery, ConfigSchemaList, ConfigView,
  DeadJobQuery, DeadJobView, ExpireJobsRequest, JobSteps, QueuePauseQuery, QueuePauseState, QueuePauseTarget,
  QueuePauseView, ReplayDeadJobsRequest,
  DeleteConfigRequest, DeleteConfigResponse, ErrorCode, HealthSnapshot, JobQuery, JobView,
  Page, PageQuery, QueueStatsView, RunQuery, RunView, ScheduleRunView, ScheduleView,
  UpsertConfigRequest, WorkerList, WorkerQuery,
} from './types.js'

export * from './types.js'
export { normalizeTimezone, scheduleTimezones } from './timezone.js'
export { validCronExpression } from './cron.js'
export { validDispatchInputShape } from './dispatch-wire.js'
export { validJobSteps } from './step-wire.js'

/** An API or transport failure without the upstream's untrusted response body. */
export class JobLoomApiError extends Error {
  constructor(readonly code: ErrorCode | 'invalid_response', readonly status: number) {
    super(`JobLoom Ops: ${code} (HTTP ${status})`)
    this.name = 'JobLoomApiError'
  }
}

/** Construct a separate client per service; never reuse a bearer token across services. */
export interface ClientOptions {
  token?: string
  fetch?: typeof fetch
  signal?: AbortSignal
}

function segment(id: string): string {
  if (!id || id === '.' || id === '..' || /[\/\\\x00-\x1f\x7f]/.test(id)) {
    throw new TypeError('Expected one nonempty resource ID')
  }
  return encodeURIComponent(id)
}

function search<T extends PageQuery>(query: T, filters: (keyof T & string)[] = []): string {
  const { limit, cursor } = query
  if (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 200)) {
    throw new RangeError('limit must be between 1 and 200')
  }
  if (cursor !== undefined && !/^[A-Za-z0-9_-]{1,1024}$/.test(cursor)) {
    throw new TypeError('Invalid cursor')
  }
  return queryString(query, [...filters, 'limit', 'cursor'])
}

function queryString<T>(query: T, keys: (keyof T & string)[]): string {
  const params = new URLSearchParams()
  for (const key of keys) {
    const value = query[key]
    if (value !== undefined) params.set(key, String(value))
  }
  return params.size ? '?' + params.toString() : ''
}

// JSON.stringify would turn nonfinite numbers and array holes into null,
// which means deletion in a merge patch. Top-level options may be omitted.
function configBody(input: UpsertConfigRequest | DeleteConfigRequest): string {
  const body = JSON.stringify(input, function (_, value: unknown) {
    if (value === undefined && this === input) return undefined
    if (value === undefined || typeof value === 'function' || typeof value === 'symbol' ||
        (typeof value === 'number' && !Number.isFinite(value))) throw new TypeError('Expected JSON config')
    return value
  })
  if (new TextEncoder().encode(body).length > 65536) throw new RangeError('Config body too large')
  return body
}

function knownCode(value: unknown): value is ErrorCode {
  return errorCodes.some(code => code === value)
}

function dispatchBody(path: string, input: DispatchWrite) {
  if (!validWrite(path, input)) throw new TypeError('Invalid schedule request')
  if ('input' in input) {
    const raw = JSON.stringify(input.input, (_key, value: unknown) => {
      if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('Invalid JSON number')
      if (['function', 'symbol', 'undefined'].includes(typeof value)) throw new TypeError('Expected JSON data')
      return value
    })
    if (new TextEncoder().encode(raw).length > 16384) throw new RangeError('Input exceeds 16 KiB')
    if (input.timezone !== undefined) return boundedBody({ ...input, timezone: normalizeTimezone(input.timezone) })
  }
  return boundedBody(input)
}

function definitionView(row: ScheduleDefinition) {
  return row.schedule ? { ...row, schedule: calendarView(row.schedule) } : row
}

function validScope(target: QueuePauseTarget) {
  return name(target.queue) && (target.job_type === undefined || name(target.job_type))
}

function boundedBody(value: object) {
  const body = JSON.stringify(value)
  if (new TextEncoder().encode(body).length > 65536) throw new RangeError('Request too large')
  return body
}

function validPage(page: { next_cursor?: string }, key: string) {
  return exact(page, [key, 'next_cursor']) &&
    (page.next_cursor === undefined || /^[A-Za-z0-9_-]{1,1024}$/.test(page.next_cursor))
}

/** Zero-runtime-dependency Fetch client. baseUrl includes the host mount, not /api/v1. */
export class JobLoomOpsClient {
  readonly #base: string
  readonly #options: ClientOptions

  constructor(baseUrl: string, options: ClientOptions | string = {}) {
    if (/[?#\\\s]/.test(baseUrl) || baseUrl.startsWith('//')) {
      throw new TypeError('Invalid service base URL')
    }
    if (baseUrl && !baseUrl.startsWith('/')) {
      const url = new URL(baseUrl)
      if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) {
        throw new TypeError('Expected an HTTP(S) service URL without credentials')
      }
    }
    this.#base = baseUrl.replace(/\/+$/, '') + '/api/v1'
    this.#options = typeof options === 'string' ? { token: options } : { ...options }
  }

  async #request<T>(path: string, method: 'GET' | 'POST' = 'GET', body?: string,
    validate?: (reply: T) => boolean, decode?: (response: Response) => Promise<unknown>): Promise<T> {
    const headers: Record<string, string> = { Accept: 'application/json' }
    if (this.#options.token) headers.Authorization = 'Bearer ' + this.#options.token
    if (body !== undefined) headers['Content-Type'] = 'application/json'
    const send = this.#options.fetch ?? globalThis.fetch
    let response: Response
    try {
      response = await send(this.#base + path, {
        method, headers, body, signal: this.#options.signal, redirect: 'error',
        cache: 'no-store', credentials: 'same-origin',
      })
    } catch {
      // A failed write response never proves non-admission, including on abort.
      throw new JobLoomApiError(method === 'POST' ? 'outcome_unknown' : 'backend_unavailable', 0)
    }
    const invalid = () => new JobLoomApiError(
      method === 'POST' ? 'outcome_unknown' : 'invalid_response', response.status,
    )
    let value: unknown
    try {
      value = await (decode ? decode(response) : response.json())
    } catch {
      throw invalid()
    }
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw invalid()
    if (!response.ok) {
      if ('code' in value && knownCode(value.code)) {
        throw new JobLoomApiError(value.code, response.status)
      }
      throw invalid()
    }
    // Fail closed on old services that return their storage rows, including in lists.
    const rows: unknown[] = [value, ...Object.values(value).filter(Array.isArray).flat()]
    for (const row of rows) {
      if (!row || typeof row !== 'object') throw invalid()
      for (const [key, val] of Object.entries(row)) {
        if (['payload_json', 'result_json', 'metadata_json', 'config_json', 'schema_json', 'dedup_key', 'item_key',
          'active_attempt_id', 'last_error_message', 'error_message', 'last_error',
          'trace_parent', 'cache_key', 'submission_id', 'locked_by', 'locked_until', 'concurrency_key',
          'resource_key', 'execution_deadline'].includes(key)) throw invalid()
        if ((key === 'fencing_token' || key === 'attempt_no') && !isOrdinal(val)) throw invalid()
      }
    }
    if (validate) {
      try { if (response.status !== 200 || !validate(value as T)) throw invalid() }
      catch { throw invalid() }
    }
    return value as T
  }

  /** Read service and backend health without a worker registry. */
  health(): Promise<HealthSnapshot> {
    return this.#request('/health')
  }

  /** List schedules in stable identifier order. */
  async listSchedules(): Promise<{ schedules: ScheduleView[] }> {
    const result = await this.#request<{ schedules: ScheduleView[] }>('/schedules')
    return { ...result, schedules: result.schedules?.map(calendarView) }
  }

  /** Accept a manual run; poll listScheduleRuns for its outcome. */
  triggerScheduleNow(id: string): Promise<ScheduleRunView> {
    return this.#request(`/schedules/${segment(id)}/run`, 'POST')
  }

  /** Suspend automatic firing. */
  pauseSchedule(id: string): Promise<ScheduleView> {
    return this.#request<ScheduleView>(`/schedules/${segment(id)}/pause`, 'POST').then(calendarView)
  }

  /** Re-enable automatic firing. */
  resumeSchedule(id: string): Promise<ScheduleView> {
    return this.#request<ScheduleView>(`/schedules/${segment(id)}/resume`, 'POST').then(calendarView)
  }

  /** Page through retained executions, newest first. */
  listScheduleRuns(id: string, query: PageQuery = {}): Promise<Page<'runs', ScheduleRunView>> {
    return this.#request(`/schedules/${segment(id)}/runs` + search(query))
  }

  /** Live definitions, or one exact identity including its tombstone. */
  listScheduleDefinitions(query: ScheduleDefinitionQuery = {}): Promise<ScheduleDefinitions> {
    if (!exact(query, ['id'])) throw new TypeError('Unexpected schedule filter')
    const { id } = query
    if (id !== undefined) segment(id)
    return this.#request<ScheduleDefinitions>('/schedules/definitions' + queryString(query, ['id']), 'GET',
      undefined, value => validDefinitions(value, id))
      .then(({ definitions }) => ({ definitions: definitions.map(definitionView) }))
  }

  /** Send a full approved Enqueue definition. Never resubmit a stale revision. */
  declareSchedule(input: DeclareScheduleRequest): Promise<ScheduleDefinition> {
    return this.#definition('declare', input)
  }

  /** Pause or resume only the observed Enqueue revision. */
  setSchedulePaused(input: SetSchedulePausedRequest): Promise<ScheduleDefinition> {
    return this.#definition('set-paused', input)
  }

  /** Retire one revision without cancelling its previously admitted Jobs. */
  unregisterSchedule(input: UnregisterScheduleRequest): Promise<ScheduleDefinition> {
    return this.#definition('unregister', input)
  }

  #definition(path: string, input: DispatchWrite) {
    const body = dispatchBody(path, input)
    const sent = JSON.parse(body) as DispatchWrite
    return this.#request<ScheduleDefinition>('/schedules/' + path, 'POST', body,
      row => matchesDefinition(row, sent)).then(definitionView)
  }

  /** Confirm just this manual intent. A lost response never generates a new ID. */
  dispatchScheduleNow(input: DispatchScheduleRequest): Promise<ScheduleDelivery> {
    const body = dispatchBody('dispatch', input)
    const sent = JSON.parse(body) as DispatchScheduleRequest
    return this.#request<ScheduleDelivery>('/schedules/dispatch', 'POST', body, row => matchesIntent(row, sent))
  }

  /** Page retained Enqueue deliveries, not callback executions. */
  listScheduleDeliveries(id: string, query: PageQuery = {}): Promise<ScheduleDeliveryPage> {
    const limit = query.limit ?? 50
    return this.#request<ScheduleDeliveryPage>('/schedules/' + segment(id) + '/deliveries' + search(query),
      'GET', undefined, value => validPage(value, 'deliveries') && validDeliveries(value.deliveries, id, limit))
  }

  /** The last 16 terminal decisions of this source Run, newest generation first. */
  listRunFinishes(id: string): Promise<RunFinishHistory> {
    return this.#request<RunFinishHistory>('/runs/' + segment(id) + '/finishes', 'GET', undefined,
      value => validFinishes(value, id))
  }

  /** Page through batch runs. */
  listRuns(query: RunQuery = {}): Promise<Page<'runs', RunView>> {
    return this.#request('/runs' + search(query, ['status']))
  }

  /** Prevent new claims while allowing in-flight jobs to finish. */
  pauseRun(id: string): Promise<RunView> {
    return this.#request(`/runs/${segment(id)}/pause`, 'POST')
  }

  /** Resume a paused batch. */
  resumeRun(id: string): Promise<RunView> {
    return this.#request(`/runs/${segment(id)}/resume`, 'POST')
  }

  /** Invalidate nonterminal work in the named batch. */
  cancelRun(id: string): Promise<RunView> {
    return this.#request(`/runs/${segment(id)}/cancel`, 'POST')
  }

  /** Create an independent child containing only dead items. */
  rerunFailed(id: string): Promise<RunView> {
    return this.#request(`/runs/${segment(id)}/rerun-failed`, 'POST')
  }

  /** Copy all inputs into a new batch. */
  cloneRun(id: string): Promise<RunView> {
    return this.#request(`/runs/${segment(id)}/clone`, 'POST')
  }

  /** Page through the public Job projection. */
  listJobs(query: JobQuery = {}): Promise<Page<'jobs', JobView>> {
    return this.#request('/jobs' + search(query, ['queue', 'status', 'job_type', 'run_id']))
  }

  /** Inspect the retained attempt history without result or payload data. */
  listAttempts(id: string, query: PageQuery = {}): Promise<Page<'attempts', AttemptView>> {
    return this.#request(`/jobs/${segment(id)}/attempts` + search(query))
  }

  /** Inspect up to 32 checkpoint decisions, never their private keys or results. */
  listJobSteps(id: string): Promise<JobSteps> {
    return this.#request<JobSteps>('/jobs/' + segment(id) + '/steps', 'GET', undefined,
      timeline => validJobSteps(timeline, id), readStepJson)
  }

  /** Reset the retry budget of a dead job. */
  retryJob(id: string): Promise<JobView> {
    return this.#request(`/jobs/${segment(id)}/retry`, 'POST')
  }

  /** Requeue each selected dead job independently. A 200 may contain item errors. */
  retryJobs(ids: readonly string[]): Promise<{ results: BatchRetryItem[] }> {
    if (!ids.length || ids.length > 100 || new Set(ids).size !== ids.length ||
        ids.some(id => !id || [...id].length > 255)) throw new TypeError('Invalid job selection')
    const body = JSON.stringify({ job_ids: ids })
    ids.forEach(segment)
    if (new TextEncoder().encode(body).length > 65536) throw new RangeError('Batch too large')
    return this.#request('/jobs/retry-batch', 'POST', body)
  }

  /** Cancel a nonterminal job. */
  cancelJob(id: string): Promise<JobView> {
    return this.#request(`/jobs/${segment(id)}/cancel`, 'POST')
  }

  /** Read counts for every retained queue. */
  queueStats(): Promise<{ queues: QueueStatsView[] }> {
    return this.#request('/queues/stats')
  }

  /** List active queue and queue-local type pauses, including empty queues. */
  listQueuePauses(query: QueuePauseQuery = {}): Promise<Page<'pauses', QueuePauseView>> {
    if (query.queue !== undefined && !name(query.queue)) throw new TypeError('Invalid queue')
    return this.#request<Page<'pauses', QueuePauseView>>('/queues/pauses' + search(query, ['queue']), 'GET', undefined,
      page => validPage(page, 'pauses') && Array.isArray(page.pauses) && page.pauses.length <= (query.limit ?? 50) &&
        page.pauses.every(p => exact(p, ['id', 'queue', 'job_type', 'paused_at']) && name(p.id) &&
          validScope(p) && time(p.paused_at)))
  }

  #pause(target: QueuePauseTarget, paused: boolean) {
    if (!exact(target, ['queue', 'job_type']) || !validScope(target)) throw new TypeError('Invalid pause target')
    const { queue, job_type } = target
    return this.#request<QueuePauseState>(paused ? '/queues/pause' : '/queues/resume', 'POST',
      boundedBody({ queue, job_type }), state => exact(state, ['queue', 'job_type', 'paused']) &&
        state.paused === paused && state.queue === queue && state.job_type === job_type)
  }

  /** Stop new claims in exactly the supplied scope. */
  pauseClaims(target: QueuePauseTarget): Promise<QueuePauseState> { return this.#pause(target, true) }

  /** Remove just this pause; this does not override other gates. */
  resumeClaims(target: QueuePauseTarget): Promise<QueuePauseState> { return this.#pause(target, false) }

  /** Review standalone dead Jobs without reserving any of them. */
  previewDeadJobs(query: DeadJobQuery = {}): Promise<Page<'jobs', DeadJobView>> {
    const { finished_from: from, finished_before: before, error_code: code, queue, job_type: type } = query
    if ((query.limit !== undefined && query.limit > 100) || (from !== undefined && !time(from)) ||
      (before !== undefined && !time(before)) || (from && before && from >= before) ||
      (queue !== undefined && !name(queue)) || (type !== undefined && !name(type)) ||
      (code !== undefined && (!name(code) || !/^[a-z][a-z0-9_.-]{0,63}$/.test(code)))) {
      throw new TypeError('Invalid preview filter')
    }
    const path = '/jobs/dead' + search(query, ['queue', 'job_type', 'error_code', 'finished_from', 'finished_before'])
    return this.#request<Page<'jobs', DeadJobView>>(path, 'GET', undefined, page =>
      validPage(page, 'jobs') && Array.isArray(page.jobs) && page.jobs.length <= (query.limit ?? 50) &&
      page.jobs.every(j => exact(j, ['id', 'queue', 'job_type', 'finished_at', 'last_error_code', 'fencing_token']) &&
        name(j.id) && name(j.queue) && name(j.job_type) && isOrdinal(j.fencing_token) && time(j.finished_at) &&
        (j.last_error_code == null || name(j.last_error_code))))
  }

  /** Requeue a reviewed selection only; never substitute the legacy batch endpoint. */
  replayDeadJobs(input: ReplayDeadJobsRequest): Promise<{ results: BatchRetryItem[] }> {
    if (!exact(input, ['targets', 'max_per_second']) || !Array.isArray(input.targets) ||
      !input.targets.length || input.targets.length > 100) throw new TypeError('Invalid replay request')
    const rate = input.max_per_second
    if (rate !== undefined && (!Number.isInteger(rate) || rate < 1 || rate > 100)) throw new RangeError('Invalid rate')
    const seen = new Set<string>()
    const targets = Array.from(input.targets, target => {
      if (!exact(target, ['id', 'fencing_token']) || !name(target.id) || [...target.id].length > 255 ||
        seen.has(target.id) || !isOrdinal(target.fencing_token)) throw new TypeError('Invalid replay target')
      segment(target.id)
      seen.add(target.id)
      return { id: target.id, fencing_token: target.fencing_token }
    })
    return this.#request<{ results: BatchRetryItem[] }>('/jobs/replay', 'POST',
      boundedBody({ targets, max_per_second: rate }), reply => exact(reply, ['results']) &&
      Array.isArray(reply.results) && reply.results.length === targets.length && reply.results.every((item, index) =>
        item.id === targets[index]!.id && (item.ok === true ? exact(item, ['id', 'ok']) :
          item.ok === false && exact(item, ['id', 'ok', 'error']) && exact(item.error, ['code', 'message']) &&
          knownCode(item.error.code) && typeof item.error.message === 'string'))).then(reply => {
      // Even an otherwise valid batch may contain an upstream exception
      // string. Return reviewed machine codes with local, fixed explanations.
      for (const item of reply.results) if (!item.ok) item.error.message = item.error.code.replaceAll('_', ' ')
      return reply
    })
  }

  /** Settle one bounded page of expired waiting Jobs. Never deletes history. */
  expireJobs(input: ExpireJobsRequest = {}): Promise<{ expired: number }> {
    if (!exact(input, ['limit'])) throw new TypeError('Invalid expiry request')
    const limit = input.limit
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 64)) throw new RangeError('Invalid limit')
    return this.#request<{ expired: number }>('/maintenance/expire', 'POST', boundedBody({ limit }),
      reply => exact(reply, ['expired']) && Number.isInteger(reply.expired) &&
        reply.expired >= 0 && reply.expired <= (limit ?? 16))
  }

  /** List registered workers in ascending worker_id order. Expired online/draining rows project as offline. */
  listWorkers(query: WorkerQuery = {}): Promise<WorkerList> {
    return this.#request('/workers' + queryString(query, ['status', 'queue', 'job_type']))
  }

  /** List dynamic config entries ordered by (namespace, scope_type, scope_id) ascending. */
  listConfigs(query: ConfigQuery = {}): Promise<ConfigList> {
    return this.#request('/configs' + queryString(query, ['namespace', 'scope_type', 'scope_id']))
  }

  /** Create or update a dynamic config entry (requires ops:control permission). */
  upsertConfig(req: UpsertConfigRequest): Promise<ConfigView> {
    return this.#request('/configs', 'POST', configBody(req))
  }

  /** Delete a dynamic config entry (requires ops:control permission). */
  deleteConfig(req: DeleteConfigRequest): Promise<DeleteConfigResponse> {
    return this.#request('/configs/delete', 'POST', configBody(req))
  }

  /** List registered config schemas (including the built-in runtime schema). */
  listConfigSchemas(): Promise<ConfigSchemaList> {
    return this.#request('/config-schemas')
  }
}
