import {
  matchesDefinition, matchesIntent, validDefinitions, validDeliveries, validFinishes, validWrite,
} from '../dispatch-wire.js'
import type { DispatchWrite } from '../dispatch-wire.js'
import type {
  DeclareScheduleRequest, DispatchScheduleRequest, RunFinishHistory, ScheduleDefinition, ScheduleDelivery,
  SetSchedulePausedRequest,
} from '../types.js'
import { rejectSensitiveConfig } from './config.js'
import type {
  RunFinishHistory as FinishHistory, ScheduleDefinition as Definition, ScheduleDelivery as Delivery,
} from './dispatch.js'
import type { JobLoom } from './runtime.js'
import { check, instant } from './validation.js'
import { scheduleView } from './views.js'

const stamp = (value: number) => new Date(instant(value)).toISOString()

function definition(row: Definition): ScheduleDefinition {
  const { id, kind, revision, deleted, schedule, queue, jobType } = row
  return { id, kind, revision, deleted, ...(schedule && { schedule: scheduleView(schedule) }),
    ...(queue !== undefined && { queue }), ...(jobType !== undefined && { job_type: jobType }) }
}

function delivery(row: Delivery): ScheduleDelivery {
  return {
    id: row.id, schedule_id: row.scheduleId, revision: row.revision, trigger_source: row.triggerSource,
    scheduled_for: row.scheduledFor === undefined ? null : stamp(row.scheduledFor),
    started_at: stamp(row.startedAt), outcome: row.outcome, job_id: row.jobId, job_status: row.jobStatus,
  }
}

export function definitions(rows: Definition[], selected?: string) {
  const reply = { definitions: rows.map(definition) }
  check(validDefinitions(reply, selected), 'internal_error')
  return reply
}

export function deliveries(rows: Delivery[], parent: string, limit: number) {
  const values = rows.map(delivery)
  check(validDeliveries(values, parent, limit), 'internal_error')
  return values
}

export function finishes(history: FinishHistory, id: string) {
  const result: RunFinishHistory = {
    truncated: history.truncated,
    finishes: history.finishes.map(r => ({
      run_id: r.runId, terminal_generation: r.terminalGeneration, status: r.status, total_items: r.totalItems,
      completed_items: r.completedItems, failed_items: r.failedItems, cancelled_items: r.cancelledItems,
      finished_at: stamp(r.finishedAt), outcome: r.outcome, job_id: r.jobId, job_status: r.jobStatus,
    })),
  }
  check(validFinishes(result, id), 'internal_error')
  return result
}

/** The body was already parsed and checked for duplicate fields. Find the
 * original object token, respecting escapes and nested strings. Re-encoding
 * it would silently round integers and undercount whitespace or escapes. */
function privateInput(raw: string) {
  let depth = 0, start = -1
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i]
    if (ch === '"') {
      const begin = i
      while (++i < raw.length && raw[i] !== '"') if (raw[i] === '\\') i++
      if (depth !== 1 || JSON.parse(raw.slice(begin, i + 1)) !== 'input') continue
      let pos = i + 1
      while (/\s/.test(raw[pos]!)) pos++
      if (raw[pos] !== ':') continue
      pos++
      while (/\s/.test(raw[pos]!)) pos++
      start = pos
    } else if (ch === '{' || ch === '[') depth++
    else if (ch === '}' || ch === ']') {
      depth--
      if (depth === 1 && start >= 0) return raw.slice(start, i + 1)
    }
  }
  check(false)
}

const reservedFields = new Set([
  'command', 'exec', 'executable', 'script', 'shell', 'url', 'endpoint', 'destination', 'jobid',
  'lease', 'leaseid', 'leasems', 'dedupkey', 'concurrencykey', 'resourcekey', 'businesskey',
  'submissionid', 'credentials',
])

function safeInput(value: unknown) {
  if (typeof value === 'string') check(!value.includes('://'))
  if (!value || typeof value !== 'object') return
  for (const [field, nested] of Object.entries(value)) {
    // Fold only ASCII letter case and the two allowed spelling separators.
    const normalized = field.replace(/[-_]/g, '').replace(/[A-Z]/g, c => c.toLowerCase())
    check(!reservedFields.has(normalized))
    safeInput(nested)
  }
}

/** Validate the closed command before inspecting the current definition.
 * The runtime separately authorizes the immutable target under host policy. */
export async function write(app: JobLoom, path: string, value: unknown, raw: string) {
  const request = value as DispatchWrite
  check(validWrite(path, request))
  const { id, expected_revision: expected } = request
  let state: Definition
  if (path === 'dispatch') {
    const manual = request as DispatchScheduleRequest
    const reply = delivery(await app.dispatchScheduleNow(id, expected, manual.request_id))
    check(matchesIntent(reply, manual), 'outcome_unknown')
    return reply
  } else if (path === 'declare') {
    const d = request as DeclareScheduleRequest
    rejectSensitiveConfig(d.input)
    safeInput(d.input)
    state = await app.declareSchedule({
      id, expectedRevision: expected, name: d.name, intervalSeconds: d.interval_seconds, cronExpr: d.cron_expr,
      timezone: d.timezone, mode: d.mode,
      target: { queue: d.queue, jobType: d.job_type, payloadJson: privateInput(raw) },
    }, { fromOps: true })
  } else if (path === 'set-paused') {
    state = await app.setSchedulePaused(id, expected, (request as SetSchedulePausedRequest).paused)
  } else {
    state = await app.unregisterSchedule(id, expected, { enqueueOnly: true })
  }
  const reply = definition(state)
  check(matchesDefinition(reply, request), 'outcome_unknown')
  return reply
}
