import { isOrdinal } from '../ordinal.js'
import { calendarView } from '../timezone.js'
import type { JobStep } from '../worker/steps.js'
import type { ConfigScopeType } from '../types.js'
import { validConfigNamespace, validScopeType } from '../worker/config.js'
import type {
  Attempt, ClaimedJob, ConfigEntry, ConfigSchema, EnqueueOutcome, Job, JobOwner, JsonObject,
  JsonValue, LeaderGuard, QueueStats, ResourceLimit, Run, ScheduleOwner, ScheduleRun, ScheduleState,
  PauseState, QueuePause, StorePage, Worker,
} from '../worker/domain.js'
import { definitionOf, publicState } from '../worker/dispatch.js'
import type { RunFinish, ScheduleDefinition, ScheduleDelivery, StoredSchedule, StoredTarget } from '../worker/dispatch.js'
import type { CleanupReport } from '../worker/retention.js'
import { check, instant, integer, jobStatuses, newId, page, runStatuses, text, workerStatuses } from '../worker/validation.js'
import type { Input } from '../worker/validation.js'

const ordinals = new Set(['fencing_token', 'attempt_no', 'generation', 'terminal_generation', 'committed_attempt', 'reused_attempt'])
const numbers = new Set([
  'ordinal', 'size_bytes',
  'attempts', 'max_attempts', 'running_items', 'total_items', 'completed_items', 'failed_items',
  'cancelled_items', 'run_concurrency', 'interval_seconds', 'revision', 'last_duration_ms',
  'consecutive_failures', 'duration_ms', 'concurrency', 'max_concurrency', 'min_interval_ms', 'execution_timeout_ms',
])
const flags = new Set(['allow_concurrent', 'paused', 'enabled', 'deleted', 'retired_once'])

function object(value: unknown) {
  check(value && typeof value === 'object' && !Array.isArray(value))
  return value as Record<string, unknown>
}

function ordinal(value: unknown) {
  check(isOrdinal(value))
  return value
}

export function jsonText(value?: JsonValue) {
  return value === undefined ? undefined : JSON.stringify(value)
}

function readJson(raw: unknown): JsonValue {
  check(typeof raw === 'string')
  return JSON.parse(raw)
}

export function cached(raw: unknown) { return raw === null ? undefined : readJson(raw) }

/** Decode only flat contract columns. Redis never re-encodes the nested
 * business JSON. Missing optional columns differ from a JSON null value. */
function record<T>(value: unknown, required: string, optional = ''): T {
  const row = object(value), out: Record<string, unknown> = {}
  for (const key of required.split(' ')) check(row[key] !== undefined && row[key] !== null)
  for (const key of (required + ' ' + optional).split(' ')) {
    const raw = row[key]
    if (!key || raw === undefined || raw === null) continue
    const field = key.replace(/_json$/, '').replace(/_([a-z])/g, (_, ch: string) => ch.toUpperCase())
    if (ordinals.has(key)) out[field] = ordinal(raw)
    else if (key.endsWith('_json')) out[field] = readJson(raw)
    else if (key.endsWith('_at') || key.endsWith('_until') || key === 'execution_deadline' || key.endsWith('scheduled_for')) {
      check(typeof raw === 'number')
      out[field] = instant(raw)
    } else if (numbers.has(key) || key === 'priority') {
      check(typeof raw === 'number')
      out[field] = key === 'priority' ? integer(raw, -2147483648) : integer(raw, 0, Number.MAX_SAFE_INTEGER)
    } else if (flags.has(key)) {
      check(typeof raw === 'boolean')
      out[field] = raw
    } else {
      check(typeof raw === 'string')
      out[field] = raw
    }
  }
  return out as T
}

export function job(value: unknown) {
  const j = record<Job>(value,
    'id queue job_type priority status payload_json attempts max_attempts fencing_token run_at created_at updated_at',
    'run_id item_key dedup_key concurrency_key submission_id trace_parent cache_key result_json phase active_attempt_id ' +
    'locked_by locked_until last_error_code last_error_message started_at finished_at execution_timeout_ms expires_at')
  check(j.id && jobStatuses.includes(j.status) && j.maxAttempts > 0 && j.attempts <= j.maxAttempts)
  if (j.status === 'running') check(j.activeAttemptId && j.lockedBy && j.lockedUntil !== undefined)
  return j
}

export function step(value: unknown) {
  return record<JobStep>(value, 'ordinal size_bytes committed_attempt committed_at', 'label reused_attempt reused_at')
}

export function attempt(value: unknown) {
  const a = record<Attempt>(value, 'id job_id attempt_no fencing_token worker_id status started_at',
    'phase error_code error_message result_json finished_at execution_deadline')
  check(a.id && a.jobId && a.attemptNo !== '0' && a.fencingToken !== '0' &&
    ['running', 'completed', 'failed', 'lost', 'retry'].includes(a.status))
  return a
}

export function run(value: unknown) {
  const r = record<Run>(value,
    'id task_type queue status control_status run_concurrency running_items total_items completed_items failed_items ' +
    'cancelled_items created_at updated_at', 'parent_run_id rerun_kind rerun_reason metadata_json started_at finished_at terminal_generation')
  check(r.id && runStatuses.includes(r.status) && r.totalItems > 0 && r.runningItems <= r.runConcurrency)
  return r
}

export function privateSchedule(value: unknown) {
  const s = record<StoredSchedule>(value,
    'id name mode timezone allow_concurrent enabled paused revision consecutive_failures updated_at target_kind deleted retired_once',
    'description cron_expr interval_seconds running_run_id next_run_at last_run_at last_status last_duration_ms last_summary last_error last_scheduled_for')
  check(s.id && s.revision > 0 && (s.mode === 'cas' || s.mode === 'leader'))
  check(s.targetKind === 'callback' || s.targetKind === 'enqueue')
  if (s.targetKind === 'enqueue' && !s.deleted) {
    const target = object(object(value).target)
    check(typeof target.queue === 'string' && typeof target.job_type === 'string' && typeof target.payload_json === 'string')
    s.target = target as unknown as StoredTarget
  }
  return calendarView(s)
}

export function schedule(value: unknown): ScheduleState { return publicState(privateSchedule(value)) }
export function updatedDefinition(value: unknown) { return definitionOf(privateSchedule(value)) }

export function definition(value: unknown): ScheduleDefinition {
  const r = record<ScheduleDefinition>(value, 'id revision kind deleted', 'queue job_type')
  check(r.revision > 0 && (r.kind === 'callback' || r.kind === 'enqueue'))
  if (!r.deleted) {
    const nested = record<ScheduleState>(object(value).schedule,
      'id name mode timezone allow_concurrent enabled paused consecutive_failures',
      'cron_expr interval_seconds running_run_id next_run_at last_run_at last_status last_duration_ms')
    check(nested.id === r.id)
    r.schedule = calendarView({ ...nested, revision: r.revision })
  }
  return r
}

function status(value: unknown) {
  if (value === null) return null
  const result = jobStatuses.find(s => s === value)
  check(result)
  return result
}

export function delivery(value: unknown) {
  const r = record<ScheduleDelivery>(value, 'id schedule_id revision trigger_source started_at outcome job_id', 'scheduled_for')
  check(r.outcome === 'enqueued' || r.outcome === 'deduplicated')
  r.jobStatus = status(object(value).job_status)
  return r
}

export function finish(value: unknown) {
  const r = record<RunFinish>(value,
    'run_id terminal_generation status total_items completed_items failed_items cancelled_items finished_at outcome', 'job_id')
  check(r.terminalGeneration !== '0' && (r.outcome === 'enqueued' ? !!r.jobId : r.outcome === 'skipped' && !r.jobId))
  if (r.jobId) r.jobStatus = status(object(value).job_status)
  return r
}

export function execution(value: unknown) {
  const r = record<ScheduleRun>(value, 'id schedule_id instance_id status trigger_source started_at',
    'summary error_message scheduled_for locked_until finished_at duration_ms')
  check(r.id && r.scheduleId && ['running', 'completed', 'failed', 'skipped'].includes(r.status))
  return r
}

export function guard(value: unknown) {
  if (value === null) return undefined
  const g = record<Omit<LeaderGuard, 'lost'>>(value, 'lock_name holder_id generation expires_at')
  check(g.generation !== '0' && g.lockName && g.holderId)
  return g
}

export function worker(value: unknown): Worker {
  const w = record<Worker>(value,
    'worker_id service_name queues_json job_types_json concurrency status started_at last_heartbeat_at expires_at updated_at',
    'metadata_json')
  check(w.workerId && w.serviceName && workerStatuses.includes(w.status) && w.concurrency >= 1 &&
    Array.isArray(w.queues) && w.queues.every(v => typeof v === 'string') &&
    Array.isArray(w.jobTypes) && w.jobTypes.every(v => typeof v === 'string'))
  return w
}

export function resourceLimit(value: unknown): ResourceLimit {
  const rl = record<ResourceLimit>(value, 'resource_key updated_at', 'max_concurrency min_interval_ms next_allowed_at cooldown_until')
  check(rl.resourceKey && (rl.maxConcurrency !== undefined || rl.minIntervalMs !== undefined))
  return rl
}

export const pause = (value: unknown) => record<QueuePause>(value, 'id queue paused_at', 'job_type')
export const pauseState = (value: unknown) => record<PauseState>(value, 'queue paused', 'job_type')

export function optionalResourceLimit(value: unknown): ResourceLimit | undefined {
  return value === null ? undefined : resourceLimit(value)
}

export function stats(value: unknown) {
  const row = object(value)
  check(typeof row.queue === 'string')
  const counts: QueueStats = { queue: row.queue, pending: 0, running: 0, retry_wait: 0, completed: 0, dead: 0, cancelled: 0 }
  for (const name of jobStatuses) {
    const n = row[name]
    check(typeof n === 'number')
    counts[name] = integer(n, 0, Number.MAX_SAFE_INTEGER)
  }
  return counts
}

export function cleanup(value: unknown): CleanupReport {
  const row = object(value)
  const count = (n: unknown, max: number) => {
    check(typeof n === 'number')
    return integer(n, 0, max)
  }
  return {
    jobs: count(row.jobs, 1024 + 64), runs: count(row.runs, 64),
    scheduleRuns: count(row.schedule_runs, 64), workers: count(row.workers, 64),
  }
}

export function outcome(value: unknown): EnqueueOutcome {
  const row = object(value)
  check(typeof row.deduplicated === 'boolean' && typeof row.priority_bumped === 'boolean')
  return { job: job(row.job), deduplicated: row.deduplicated, priorityBumped: row.priority_bumped }
}

export function claimed(value: unknown): ClaimedJob {
  const row = object(value), j = job(row.job), a = attempt(row.attempt)
  check(j.status === 'running' && a.status === 'running' && j.activeAttemptId === a.id &&
    j.id === a.jobId && j.fencingToken === a.fencingToken)
  return { job: j, attempt: a, owner: { jobId: j.id, attemptId: a.id, fencingToken: j.fencingToken } }
}

export function list<T>(item: (row: unknown) => T) {
  return (value: unknown) => {
    check(Array.isArray(value))
    return value.map(item)
  }
}

export function boolean(value: unknown) {
  check(typeof value === 'boolean')
  return value
}

export function configEntry(value: unknown): ConfigEntry {
  const r = object(value)
  const scopeType = String(r.scope_type) as ConfigScopeType
  check(validScopeType(scopeType), 'internal_error')
  check(typeof r.scope_id === 'string', 'internal_error')
  const scopeId = text(r.scope_id)
  const namespace = String(r.namespace)
  check(validConfigNamespace(namespace), 'internal_error')
  const rawCfg = typeof r.config_json === 'string' ? JSON.parse(r.config_json) : r.config_json
  check(rawCfg !== null && typeof rawCfg === 'object' && !Array.isArray(rawCfg), 'internal_error')
  const rev = integer(Number(r.revision), 1, Number.MAX_SAFE_INTEGER)
  let updatedBy: string | undefined
  if (r.updated_by !== undefined && r.updated_by !== null) {
    check(typeof r.updated_by === 'string', 'internal_error')
    updatedBy = text(r.updated_by)
  }
  return {
    scopeType,
    scopeId,
    namespace,
    config: rawCfg as JsonObject,
    revision: rev,
    updatedBy,
    updatedAt: instant(Number(r.updated_at)),
  }
}

export function optionalConfigEntry(value: unknown): ConfigEntry | undefined {
  return value === null || value === undefined ? undefined : configEntry(value)
}

export function configSchema(value: unknown): ConfigSchema {
  const r = object(value)
  const namespace = String(r.namespace)
  check(validConfigNamespace(namespace), 'internal_error')
  const rawSchema = typeof r.schema_json === 'string' ? JSON.parse(r.schema_json) : r.schema_json
  check(rawSchema !== null && typeof rawSchema === 'object' && !Array.isArray(rawSchema), 'internal_error')
  let description: string | undefined
  if (r.description !== undefined && r.description !== null) {
    check(typeof r.description === 'string', 'internal_error')
    description = text(r.description)
  }
  return {
    namespace,
    schema: rawSchema as JsonObject,
    description,
    updatedAt: instant(Number(r.updated_at)),
  }
}

export function optionalConfigSchema(value: unknown): ConfigSchema | undefined {
  return value === null || value === undefined ? undefined : configSchema(value)
}
export function ack(value: unknown) { check(value === true) }
export function id(value: unknown) { check(typeof value === 'string'); return text(value) }

export function item(r: Input) {
  return {
    item_key: r.itemKey, dedup_key: r.dedupKey, concurrency_key: r.concurrencyKey, trace_parent: r.traceParent,
    cache_key: r.cacheKey, priority: r.priority, payload_json: jsonText(r.payload),
    execution_timeout_ms: r.executionTimeoutMs, expires_at: r.expiresAt,
  }
}
export function input(r: Input) {
  return {
    ...item(r), id: newId('job'), queue: r.queue, job_type: r.jobType, run_at: r.runAt,
    submission_id: r.submissionId, max_attempts: r.maxAttempts,
  }
}
export function owner(o: JobOwner) {
  return { job_id: o.jobId, attempt_id: o.attemptId, fencing_token: ordinal(o.fencingToken) }
}
export function scheduleOwner(o: ScheduleOwner) {
  return { schedule_id: o.scheduleId, run_id: o.runId, instance_id: o.instanceId }
}
export function cursor(p: StorePage) {
  const { limit, before } = page(p)
  return { limit, before_ms: before?.ms, before_id: before?.id }
}
