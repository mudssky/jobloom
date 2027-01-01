import { isOrdinal } from '../ordinal.js'
import { calendarView } from '../timezone.js'
import { JobLoomError } from '../worker/domain.js'
import type { Attempt, Job, JsonValue, ResourceLimit, Run, ScheduleRun, Worker } from '../worker/domain.js'
import type { RunFinish, ScheduleDelivery, StoredSchedule } from '../worker/dispatch.js'
import { check, instant } from '../worker/validation.js'
import type { Row } from './driver.js'

const fields = {
  jobs: 'id run_id queue job_type item_key dedup_key concurrency_key submission_id cache_key trace_parent priority status payload_json ' +
    'result_json phase attempts max_attempts fencing_token active_attempt_id locked_by locked_until run_at ' +
    'last_error_code last_error_message created_at started_at finished_at updated_at execution_timeout_ms expires_at',
  attempts: 'id job_id attempt_no fencing_token worker_id status phase error_code error_message result_json started_at finished_at execution_deadline',
  runs: 'id task_type queue status control_status parent_run_id rerun_kind rerun_reason run_concurrency running_items ' +
    'total_items completed_items failed_items cancelled_items metadata_json created_at started_at finished_at updated_at terminal_generation',
  schedules: 'id name description cron_expr interval_seconds timezone mode allow_concurrent enabled paused revision running_run_id ' +
    'next_run_at last_run_at last_status last_duration_ms last_summary last_error consecutive_failures updated_at ' +
    'target_kind target_json retired_once last_scheduled_for deleted',
  schedule_runs: 'id schedule_id scheduled_for locked_until trigger_source instance_id status summary error_message started_at finished_at duration_ms',
  leader_leases: 'lock_name holder_id generation expires_at updated_at',
  workers: 'worker_id service_name queues_json job_types_json concurrency metadata_json status started_at last_heartbeat_at expires_at updated_at',
  resource_limits: 'resource_key max_concurrency min_interval_ms next_allowed_at cooldown_until updated_at',
}
const ordinals = new Set(['attempt_no', 'fencing_token', 'generation', 'terminal_generation'])
const flags = new Set(['enabled', 'paused', 'allow_concurrent', 'deleted', 'retired_once'])
const numeric = new Set([
  'priority', 'attempts', 'max_attempts', 'run_concurrency', 'total_items', 'running_items', 'completed_items',
  'failed_items', 'cancelled_items', 'interval_seconds', 'revision', 'last_duration_ms', 'duration_ms', 'consecutive_failures',
  'concurrency', 'max_concurrency', 'min_interval_ms', 'execution_timeout_ms',
])

/** Cast ordinals before any driver can parse them as a Number. JSON text
 * also distinguishes a stored JSON null from an absent SQL column. */
function columns(list: string) {
  return list.split(' ').map(k =>
    (ordinals.has(k) || k.endsWith('_json')) ? 'CAST(' + k + ' AS TEXT) AS ' + k : k).join(',')
}

export const jobs = columns(fields.jobs)
export const runs = columns(fields.runs).replace('CAST(terminal_generation AS TEXT)',
  'CASE WHEN on_finish_json IS NOT NULL THEN CAST(terminal_generation AS TEXT) END')
export const attempts = columns(fields.attempts)
export const schedules = columns(fields.schedules)
export const executions = columns(fields.schedule_runs)
export const leaders = columns(fields.leader_leases)
export const workers = columns(fields.workers)
export const resourceLimits = columns(fields.resource_limits)

export function jsonText(value?: JsonValue) {
  return value === undefined ? null : JSON.stringify(value)
}

export function readJson(raw: unknown): JsonValue {
  check(typeof raw === 'string', 'internal_error')
  try { return JSON.parse(raw) } catch { throw new JobLoomError('internal_error') }
}

export function time(value: unknown) {
  return instant(value instanceof Date ? value.getTime() : Number(value))
}

function decode<T>(row: Row, list: string): T {
  const out: Row = {}
  for (const k of list.split(' ')) {
    const raw = row[k]
    const field = k.replace(/_json$/, '').replace(/_([a-z])/g, (_, ch: string) => ch.toUpperCase())
    if (raw === null) continue
    check(raw !== undefined, 'internal_error')
    if (ordinals.has(k)) {
      check(isOrdinal(raw), 'internal_error')
      out[field] = raw
    } else if (k.endsWith('_json')) out[field] = readJson(raw)
    else if (k.endsWith('_at') || k.endsWith('_until') || k === 'execution_deadline' || k.endsWith('scheduled_for')) out[field] = time(raw)
    else if (flags.has(k)) out[field] = raw === true || raw === 1 || raw === 1n
    else if (numeric.has(k)) {
      const n = Number(raw)
      check(Number.isSafeInteger(n), 'internal_error')
      out[field] = n
    } else out[field] = raw
  }
  return out as T
}

export const job = (row: Row) => decode<Job>(row, fields.jobs)
export const attempt = (row: Row) => decode<Attempt>(row, fields.attempts)
export const run = (row: Row) => decode<Run>(row, fields.runs)
export const schedule = (row: Row) => calendarView(decode<StoredSchedule>(row, fields.schedules))
export function delivery(row: Row): ScheduleDelivery {
  const item = decode<ScheduleDelivery>(row, 'id schedule_id revision trigger_source scheduled_for started_at outcome job_id')
  return { ...item, jobStatus: row.job_status as ScheduleDelivery['jobStatus'] }
}

export function finish(row: Row): RunFinish {
  const item = decode<RunFinish>(row,
    'run_id terminal_generation status total_items completed_items failed_items cancelled_items finished_at job_id')
  if (!item.jobId) return { ...item, outcome: 'skipped' }
  return { ...item, outcome: 'enqueued', jobStatus: row.job_status as RunFinish['jobStatus'] }
}
export const execution = (row: Row) => decode<ScheduleRun>(row, fields.schedule_runs)
export const leader = (row: Row) => decode<{
  lockName: string; holderId: string; generation: string; expiresAt: number; updatedAt: number
}>(row, fields.leader_leases)
export const worker = (row: Row) => decode<Worker>(row, fields.workers)
export const resourceLimit = (row: Row) => decode<ResourceLimit>(row, fields.resource_limits)
