import { isOrdinal } from './ordinal.js'
import { validCronExpression } from './cron.js'
import { normalizeTimezone } from './timezone.js'
import type {
  DeclareScheduleRequest, DispatchScheduleRequest, RunFinishHistory, ScheduleDefinition, ScheduleDefinitions,
  ScheduleDelivery, ScheduleView, SetSchedulePausedRequest, UnregisterScheduleRequest,
} from './types.js'

export function exact(row: object, keys: string[]) {
  return !!row && typeof row === 'object' && !Array.isArray(row) && Object.keys(row).every(k => keys.includes(k))
}

export function name(value: unknown): value is string {
  return typeof value === 'string' && !!value.trim() && !/[\p{Cc}\p{Cs}]/u.test(value)
}

export function time(value: string) {
  const ms = Date.parse(value)
  return Number.isSafeInteger(ms) && ms >= 0 && ms <= 99_999_999_999_999 && new Date(ms).toISOString() === value
}

const id = (s: unknown): s is string => name(s) && s !== '.' && s !== '..' && !/[\\/]/.test(s)
const revision = (n: number, min = 1) => Number.isInteger(n) && n >= min && n <= 2147483647
const count = (n: number) => Number.isSafeInteger(n) && n >= 0
const status = (s: unknown) => s === null || (typeof s === 'string' &&
  ['pending', 'running', 'retry_wait', 'completed', 'dead', 'cancelled'].includes(s))
const intent = (s: unknown) => typeof s === 'string' && /^[a-f0-9]{32}$/.test(s)

export type DispatchWrite = DeclareScheduleRequest | UnregisterScheduleRequest | DispatchScheduleRequest | SetSchedulePausedRequest

/** Check a parsed declaration's input object, not the outer request. Each
 * object has at most 128 members. The input starts at depth 1, and every
 * nested value including array elements and null must be at depth ≤8.
 * Raw byte limits, duplicate keys and sensitive content are separate checks. */
export function validDispatchInputShape(value: unknown): boolean {
  function valid(item: unknown, depth: number): boolean {
    if (depth > 8) return false
    if (item === null || typeof item === 'string' || typeof item === 'boolean') return true
    if (typeof item === 'number') return Number.isFinite(item)
    if (typeof item !== 'object') return false
    if (Array.isArray(item)) {
      for (const child of item) if (!valid(child, depth + 1)) return false
      return true
    }
    const prototype = Object.getPrototypeOf(item)
    if (prototype !== Object.prototype && prototype !== null) return false
    const children = Object.values(item)
    return children.length <= 128 && children.every(child => valid(child, depth + 1))
  }
  return !!value && typeof value === 'object' && !Array.isArray(value) && valid(value, 1)
}

export function validWrite(path: string, request: DispatchWrite) {
  if (!request || !id(request.id) || !revision(request.expected_revision, path === 'declare' ? 0 : 1)) return false
  const keys = ['id', 'expected_revision']
  switch (path) {
    case 'set-paused':
      return exact(request, [...keys, 'paused']) && 'paused' in request && typeof request.paused === 'boolean'
    case 'unregister':
      return exact(request, keys)
    case 'dispatch':
      return exact(request, [...keys, 'request_id']) && 'request_id' in request && intent(request.request_id)
    case 'declare': {
      const r = request as DeclareScheduleRequest
      return exact(r, [...keys, 'name', 'queue', 'job_type', 'input', 'mode', 'timezone', 'interval_seconds', 'cron_expr']) &&
        name(r.queue) && name(r.job_type) && validDispatchInputShape(r.input) &&
        (r.name === undefined || name(r.name)) && (r.timezone === undefined || !!normalizeTimezone(r.timezone)) &&
        (r.mode === undefined || r.mode === 'cas' || r.mode === 'leader') &&
        (r.cron_expr === undefined ? revision(r.interval_seconds!) : validCronExpression(r.cron_expr) && r.interval_seconds === undefined)
    }
    default: return false
  }
}

function validSchedule(s: ScheduleView, parent: string) {
  return exact(s, ['id', 'name', 'cron_expr', 'interval_seconds', 'timezone', 'mode', 'allow_concurrent',
    'enabled', 'paused', 'running_run_id', 'next_run_at', 'last_run_at', 'last_status', 'last_duration_ms',
    'consecutive_failures']) && s.id === parent && name(s.name) && name(s.timezone) &&
    (s.mode === 'cas' || s.mode === 'leader') && (s.cron_expr == null ? revision(s.interval_seconds!) :
      name(s.cron_expr) && s.interval_seconds == null) && typeof s.paused === 'boolean' &&
    typeof s.enabled === 'boolean' && typeof s.allow_concurrent === 'boolean' &&
    (s.running_run_id == null || id(s.running_run_id)) && (s.next_run_at == null || time(s.next_run_at)) &&
    (s.last_run_at == null || time(s.last_run_at)) && (s.last_duration_ms == null || count(s.last_duration_ms)) &&
    (s.last_status == null || ['completed', 'failed', 'skipped'].includes(s.last_status)) && count(s.consecutive_failures)
}

export function validDefinition(row: ScheduleDefinition) {
  if (!exact(row, ['id', 'kind', 'revision', 'deleted', 'schedule', 'queue', 'job_type']) ||
    !id(row.id) || !revision(row.revision) || !['callback', 'enqueue'].includes(row.kind)) return false
  if (row.deleted === true) return row.schedule === undefined && row.queue === undefined && row.job_type === undefined
  if (row.deleted !== false || !row.schedule || !validSchedule(row.schedule, row.id)) return false
  if (row.kind === 'callback') return row.queue === undefined && row.job_type === undefined
  return !row.schedule.allow_concurrent && row.schedule.running_run_id == null && name(row.queue) && name(row.job_type)
}

function byteBefore(a: string, b: string) {
  const encoder = new TextEncoder(), left = encoder.encode(a), right = encoder.encode(b)
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    if (left[i] !== right[i]) return left[i]! < right[i]!
  }
  return left.length < right.length
}

export function validDefinitions(value: ScheduleDefinitions, selected?: string) {
  return exact(value, ['definitions']) && Array.isArray(value.definitions) && value.definitions.every((row, i, rows) =>
    validDefinition(row) && (selected === undefined ? !row.deleted : row.id === selected) &&
    (i === 0 || byteBefore(rows[i - 1]!.id, row.id)))
}

export function matchesDefinition(row: ScheduleDefinition, request: DispatchWrite) {
  if (!validDefinition(row) || row.kind !== 'enqueue' || row.id !== request.id) return false
  const expected = request.expected_revision
  if ('paused' in request) return !row.deleted && row.schedule?.paused === request.paused &&
    (row.revision === expected || row.revision === expected + 1)
  if (row.revision !== expected + 1) return false
  if (!('input' in request)) return row.deleted
  const s = row.schedule
  const timezone = s && normalizeTimezone(s.timezone)
  return !!s && !!timezone && !row.deleted && row.queue === request.queue && row.job_type === request.job_type &&
    s.name === (request.name ?? request.id) && s.mode === (request.mode ?? 'cas') &&
    timezone === normalizeTimezone(request.timezone ?? 'UTC') && (s.interval_seconds ?? undefined) === request.interval_seconds &&
    (s.cron_expr ?? undefined) === request.cron_expr
}

export function validDelivery(row: ScheduleDelivery, parent: string) {
  if (!exact(row, ['id', 'schedule_id', 'revision', 'trigger_source', 'scheduled_for', 'started_at',
    'outcome', 'job_id', 'job_status']) || row.schedule_id !== parent || !id(row.id) ||
    !revision(row.revision) || !time(row.started_at) || !id(row.job_id) || !status(row.job_status) ||
    (row.outcome !== 'enqueued' && row.outcome !== 'deduplicated')) return false
  return row.trigger_source === 'manual' ? row.scheduled_for === null && /^srun_[0-9a-f]{32}$/.test(row.id) :
    row.trigger_source === 'schedule' && !!row.scheduled_for && time(row.scheduled_for) && row.scheduled_for <= row.started_at
}

export function validDeliveries(rows: ScheduleDelivery[], parent: string, limit: number) {
  return Array.isArray(rows) && rows.length <= limit && rows.every((row, i) => {
    const prior = rows[i - 1]
    return validDelivery(row, parent) && (!prior || row.started_at < prior.started_at ||
      (row.started_at === prior.started_at && byteBefore(row.id, prior.id)))
  })
}

export function matchesIntent(row: ScheduleDelivery, request: DispatchScheduleRequest) {
  return validDelivery(row, request.id) && row.trigger_source === 'manual' &&
    row.id === 'srun_' + request.request_id && row.revision === request.expected_revision
}

/** Reject gaps, rounded/int64-overflowing generations and inconsistent terminal counts. */
export function validFinishes(history: RunFinishHistory, parent: string) {
  if (!exact(history, ['finishes', 'truncated']) || !Array.isArray(history.finishes) || history.finishes.length > 16) return false
  const newest = history.finishes[0]?.terminal_generation ?? '0'
  if (!isOrdinal(newest) || history.truncated !== (BigInt(newest) > 16n) ||
    (history.truncated ? history.finishes.length !== 16 : BigInt(history.finishes.length) !== BigInt(newest))) return false
  return history.finishes.every((r, i) => {
    if (!exact(r, ['run_id', 'terminal_generation', 'status', 'total_items', 'completed_items', 'failed_items',
      'cancelled_items', 'finished_at', 'outcome', 'job_id', 'job_status']) || r.run_id !== parent ||
      !isOrdinal(r.terminal_generation) || BigInt(r.terminal_generation) !== BigInt(newest) - BigInt(i) ||
      !time(r.finished_at) || ![r.total_items, r.completed_items, r.failed_items, r.cancelled_items].every(count) ||
      !r.total_items || r.total_items !== r.completed_items + r.failed_items + r.cancelled_items) return false
    const expected = r.completed_items === r.total_items ? 'completed' : r.completed_items ? 'partial_failed' : 'failed'
    if (r.status === 'cancelled' ? !r.cancelled_items : r.status !== expected) return false
    return r.outcome === 'skipped' ? r.job_id === undefined && r.job_status === undefined :
      r.outcome === 'enqueued' && id(r.job_id) && status(r.job_status)
  })
}
