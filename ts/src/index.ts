import { isOrdinal } from './ordinal.js'
import { errorCodes } from './types.js'
import type {
  AttemptView, BatchRetryItem, ConfigList, ConfigQuery, ConfigSchemaList, ConfigView,
  DeleteConfigRequest, DeleteConfigResponse, ErrorCode, HealthSnapshot, JobQuery, JobView,
  Page, PageQuery, QueueStatsView, RunQuery, RunView, ScheduleRunView, ScheduleView,
  UpsertConfigRequest, WorkerList, WorkerQuery,
} from './types.js'

export * from './types.js'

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

  async #request<T>(path: string, method: 'GET' | 'POST' = 'GET', body?: string): Promise<T> {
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
      value = await response.json()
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
          'trace_parent', 'cache_key', 'submission_id', 'locked_by', 'locked_until'].includes(key)) throw invalid()
        if ((key === 'fencing_token' || key === 'attempt_no') && !isOrdinal(val)) throw invalid()
      }
    }
    return value as T
  }

  /** Read service and backend health without a worker registry. */
  health(): Promise<HealthSnapshot> {
    return this.#request('/health')
  }

  /** List schedules in stable identifier order. */
  listSchedules(): Promise<{ schedules: ScheduleView[] }> {
    return this.#request('/schedules')
  }

  /** Accept a manual run; poll listScheduleRuns for its outcome. */
  triggerScheduleNow(id: string): Promise<ScheduleRunView> {
    return this.#request(`/schedules/${segment(id)}/run`, 'POST')
  }

  /** Suspend automatic firing. */
  pauseSchedule(id: string): Promise<ScheduleView> {
    return this.#request(`/schedules/${segment(id)}/pause`, 'POST')
  }

  /** Re-enable automatic firing. */
  resumeSchedule(id: string): Promise<ScheduleView> {
    return this.#request(`/schedules/${segment(id)}/resume`, 'POST')
  }

  /** Page through retained executions, newest first. */
  listScheduleRuns(id: string, query: PageQuery = {}): Promise<Page<'runs', ScheduleRunView>> {
    return this.#request(`/schedules/${segment(id)}/runs` + search(query))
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
