import type { JobStatus, RunStatus } from '../types.js'
import { calendarView } from '../timezone.js'
import { normalizeSchedule } from './calendar.js'
import { JobLoomError } from './domain.js'
import type { JsonValue, LeaderGuard, Run, ScheduleDef, ScheduleState, StorePage } from './domain.js'
import { check, instant, integer, json, resource, text, TOKEN_MAX } from './validation.js'

/** A reusable private input. Supply payload or exact UTF-8 JSON text, not both. */
export interface JobTarget {
  queue: string
  jobType: string
  payload?: JsonValue
  payloadJson?: string
  concurrencyKey?: string
}

/** Enqueue may bind a compatible active standalone Job without changing it. */
export interface ScheduleTarget extends JobTarget {
  dedupKey?: string
}

/** Terminal edges of an ordinary Run. A cancelled member need not cancel its Run. */
export type TerminalStatus = Exclude<RunStatus, 'pending' | 'running'>

/** One independent Job per matching generation. Omitted when selects every terminal state. */
export interface FinishTarget extends JobTarget {
  when?: readonly TerminalStatus[]
}

/** Full Enqueue replacement. Zero is create-only, never a tombstone wildcard. */
export interface ScheduleDeclaration extends Omit<ScheduleDef, 'allowConcurrent'> {
  expectedRevision: number
  target: ScheduleTarget
}

/** Current public definition or immutable-kind tombstone. No private inputs. */
export interface ScheduleDefinition {
  id: string
  kind: 'callback' | 'enqueue'
  revision: number
  deleted: boolean
  schedule?: Omit<ScheduleState, 'description' | 'lastError' | 'lastSummary' | 'updatedAt'>
  queue?: string
  jobType?: string
}

/** An immutable delivery with the current status of its independent Job, if retained. */
export interface ScheduleDelivery {
  id: string
  scheduleId: string
  revision: number
  triggerSource: 'schedule' | 'manual'
  scheduledFor?: number
  startedAt: number
  outcome: 'enqueued' | 'deduplicated'
  jobId: string
  jobStatus: JobStatus | null
}

/** Frozen terminal counts. Only enqueued entries have a Job association. */
export interface RunFinish {
  runId: string
  terminalGeneration: string
  status: TerminalStatus
  totalItems: number
  completedItems: number
  failedItems: number
  cancelledItems: number
  finishedAt: number
  outcome: 'skipped' | 'enqueued'
  jobId?: string
  jobStatus?: JobStatus | null
}

/** Up to the newest 16 terminal generations of a retained source Run. */
export interface RunFinishHistory {
  finishes: RunFinish[]
  truncated: boolean
}

/** A bounded private discovery page. Reuse the same cutoff while seeking. */
export interface DueQuery {
  cutoff: number
  limit?: number
  after?: { ms: number; id: string }
}

/** The only fields a dispatcher may submit at fire time; no replaceable target. */
export interface DispatchRequest {
  scheduleId: string
  expectedRevision: number
  instanceId: string
  triggerSource: 'schedule' | 'manual'
  requestId?: string
  scheduledFor?: number
  nextRunAt?: number
  leader?: LeaderGuard
}

/** Optional inspection capability; the 29 pre-dispatch operations stay unchanged. */
export interface DispatchReader {
  /** List live definitions or look up one ID including a tombstone. */
  listScheduleDefinitions(id?: string): Promise<ScheduleDefinition[]>
  /** Page retained Enqueue receipts, newest first. */
  listScheduleDeliveries(id: string, page?: StorePage): Promise<ScheduleDelivery[]>
  /** Read terminal history without loading Job payloads. */
  listRunFinishes(id: string): Promise<RunFinishHistory>
}

/** Private durable representation shared by the four SDKs. */
export interface StoredTarget {
  queue: string
  job_type: string
  payload_json: string
  concurrency_key?: string
  dedup_key?: string
  when?: TerminalStatus[]
}

/** Private scheduler record. Only available to the trusted dispatch capability. */
export interface StoredSchedule extends ScheduleState {
  targetKind: ScheduleDefinition['kind']
  deleted: boolean
  retiredOnce: boolean
  lastScheduledFor?: number
  target?: StoredTarget
}

/** Optional trusted authority. Public controllers must authorize the exact
 * definition outside the store, then write against the observed revision. */
export interface DispatchStore extends DispatchReader {
  /** True only when submitRun and every terminal transition persist an
   * onFinish policy atomically. A history projection alone is not proof. */
  readonly supportsRunFinish: boolean
  /** Read a detached private definition for policy evaluation, never for Ops. */
  getDispatchState(id: string): Promise<StoredSchedule | undefined>
  /** Seek at most one ordered due page; returned records include private inputs. */
  listDueSchedules(query: DueQuery): Promise<StoredSchedule[]>
  /** Conditionally create or replace an Enqueue definition. */
  declareSchedule(input: ScheduleDeclaration, initialNext?: number): Promise<ScheduleDefinition>
  /** Change one exact Enqueue revision, advancing it only on change. */
  setSchedulePaused(id: string, expectedRevision: number, paused: boolean): Promise<ScheduleDefinition>
  /** Retire a live callback or Enqueue, preserving its history and high water mark. */
  unregisterSchedule(id: string, expectedRevision: number): Promise<ScheduleDefinition>
  /** Atomically consume an occurrence or manual intent and admit its target. */
  dispatchSchedule(request: DispatchRequest): Promise<ScheduleDelivery>
}

/** Explicit application policy context. No connection URLs, handler objects or secrets. */
export interface DispatchAuthorization extends ScheduleDef {
  namespace: string
  serviceName: string
  action: 'declare' | 'set_paused' | 'unregister' | 'manual' | 'schedule'
  subject: 'current' | 'proposed'
  revision: number
  paused: boolean
  target: ScheduleTarget & { payload: JsonValue; payloadJson: string }
}

/** Authorize once at Run submission; later terminal writes do not call the host. */
export interface FinishAuthorization {
  namespace: string
  serviceName: string
  taskType: string
  queue: string
  target: FinishTarget & { payload: JsonValue; payloadJson: string }
}

/** Host-owned, fail-closed policy for this authority. */
export interface DispatchOptions {
  /** Non-sensitive identity for policy decisions. Defaults to the service name. */
  dispatchNamespace?: string
  authorizeDispatch?: (input: DispatchAuthorization) => boolean | PromiseLike<boolean>
  authorizeFinish?: (input: FinishAuthorization) => boolean | PromiseLike<boolean>
  /** Participate in scheduler leadership even with no local leader callbacks. */
  dispatchLeader?: boolean
  /** Bounded schedule seek, 1–64 (default 64). */
  schedulePageSize?: number
}

export const terminalStatuses: readonly TerminalStatus[] = ['completed', 'failed', 'partial_failed', 'cancelled']

function parsePayload(raw: string): JsonValue {
  try { return json(JSON.parse(raw)) } catch { throw new JobLoomError('invalid_argument') }
}

/** Validate once, retaining the exact nested text across language boundaries. */
export function targetFields(input: ScheduleTarget | FinishTarget, finish: boolean): StoredTarget {
  check(input && typeof input === 'object' && !Array.isArray(input))
  const keys = ['queue', 'jobType', 'payload', 'payloadJson', 'concurrencyKey', finish ? 'when' : 'dedupKey']
  check(Object.keys(input).every(k => keys.includes(k)))
  let payload = input.payloadJson
  if (payload === undefined) payload = JSON.stringify(json(input.payload === undefined ? {} : input.payload))
  else {
    check(input.payload === undefined && typeof payload === 'string')
    parsePayload(payload)
  }
  check(new TextEncoder().encode(payload).length <= 16384)
  const result: StoredTarget = { queue: text(input.queue), job_type: text(input.jobType), payload_json: payload }
  if (input.concurrencyKey !== undefined) result.concurrency_key = text(input.concurrencyKey)
  if ('dedupKey' in input && input.dedupKey !== undefined) {
    check(!finish)
    result.dedup_key = text(input.dedupKey)
  }
  if ('when' in input && input.when !== undefined) {
    check(finish && Array.isArray(input.when) && input.when.length >= 1 && input.when.length <= 4)
    const when = Array.from(input.when)
    check(new Set(when).size === when.length && when.every(s => terminalStatuses.includes(s)))
    result.when = when
  }
  return result
}

/** Keep the raw text for storage even when the policy also inspects JS JSON values. */
export function targetInput(t: StoredTarget) {
  return {
    queue: t.queue, jobType: t.job_type, payloadJson: t.payload_json,
    ...(t.concurrency_key !== undefined && { concurrencyKey: t.concurrency_key }),
    ...(t.dedup_key !== undefined && { dedupKey: t.dedup_key }),
    ...(t.when && { when: [...t.when] }),
  }
}

export function policyTarget(t: StoredTarget) {
  return { ...targetInput(t), payload: parsePayload(t.payload_json) }
}

export function declaration(input: ScheduleDeclaration) {
  check(input && typeof input === 'object' && Object.keys(input).every(k => [
    'id', 'name', 'description', 'mode', 'cronExpr', 'intervalSeconds', 'timezone', 'expectedRevision', 'target',
  ].includes(k)))
  check(input.name !== null && input.timezone !== null && input.mode !== null)
  const { allowConcurrent: _, ...calendar } = normalizeSchedule(input)
  const expectedRevision = integer(input.expectedRevision, 0)
  const target = targetFields(input.target, false)
  return { calendar, expectedRevision, target }
}

export function intent(id: string) {
  check(typeof id === 'string' && /^[a-f0-9]{32}$/.test(id))
  return id
}

export function dispatchRequest(input: DispatchRequest) {
  check(input && typeof input === 'object' && Object.keys(input).every(k => [
    'scheduleId', 'expectedRevision', 'instanceId', 'triggerSource', 'scheduledFor', 'nextRunAt', 'leader', 'requestId',
  ].includes(k)))
  resource(input.scheduleId)
  text(input.instanceId)
  integer(input.expectedRevision)
  if (input.triggerSource === 'schedule') {
    check(input.requestId === undefined)
    instant(input.scheduledFor!)
    instant(input.nextRunAt!)
  } else {
    check(input.triggerSource === 'manual' && input.scheduledFor === undefined &&
      input.nextRunAt === undefined && input.leader === undefined)
    intent(input.requestId!)
  }
  return { ...input, leader: input.leader && { ...input.leader } }
}

export function dueQuery(query: DueQuery) {
  check(query && typeof query === 'object')
  const cutoff = instant(query.cutoff)
  const limit = integer(query.limit === undefined ? 64 : query.limit, 1, 64)
  if (query.after === undefined) return { cutoff, limit }
  check(query.after && typeof query.after === 'object')
  return { cutoff, limit, after: { ms: instant(query.after.ms), id: resource(query.after.id) } }
}

export function publicState({ target: _, ...state }: StoredSchedule): ScheduleState {
  return calendarView(state)
}

export function definitionOf(s: StoredSchedule): ScheduleDefinition {
  const { id, revision, targetKind: kind, deleted } = s
  if (deleted) return { id, kind, revision, deleted }
  const schedule = {
    id, name: s.name, cronExpr: s.cronExpr, intervalSeconds: s.intervalSeconds, mode: s.mode, timezone: s.timezone,
    allowConcurrent: s.allowConcurrent, enabled: s.enabled, paused: s.paused, runningRunId: s.runningRunId,
    nextRunAt: s.nextRunAt, lastRunAt: s.lastRunAt, lastDurationMs: s.lastDurationMs, lastStatus: s.lastStatus,
    consecutiveFailures: s.consecutiveFailures,
  }
  return {
    id, revision, kind, deleted,
    schedule: calendarView({ ...schedule, revision }),
    ...(s.target && { queue: s.target.queue, jobType: s.target.job_type }),
  }
}

export function observed(s: StoredSchedule, revision: number, kind?: ScheduleDefinition['kind']) {
  check(!s.deleted && s.revision === revision && (!kind || s.targetKind === kind), 'invalid_state_transition')
}

/** Freeze the complete snapshot before independently enqueuing or recording a skip. */
export function finishPlan(r: Run, target: StoredTarget) {
  const previous = BigInt(r.terminalGeneration ?? '0')
  check(previous < TOKEN_MAX && r.finishedAt !== undefined && terminalStatuses.includes(r.status as TerminalStatus),
    'invalid_state_transition')
  const generation = (previous + 1n).toString(), status = r.status as TerminalStatus
  const snapshot = {
    run_id: r.id, terminal_generation: generation, status, total_items: r.totalItems,
    completed_items: r.completedItems, failed_items: r.failedItems, cancelled_items: r.cancelledItems,
    finished_at_ms: r.finishedAt,
  }
  const selected = !target.when || target.when.includes(status)
  const summary: RunFinish = {
    runId: r.id, terminalGeneration: generation, status, totalItems: r.totalItems,
    completedItems: r.completedItems, failedItems: r.failedItems, cancelledItems: r.cancelledItems,
    finishedAt: r.finishedAt, outcome: selected ? 'enqueued' : 'skipped',
  }
  // Never re-encode business input: e.g. an integer written by Go may not fit in Number.
  const payload = '{"input":' + target.payload_json + ',"run":' + JSON.stringify(snapshot) + '}'
  return { summary, payload }
}

export function finishHistory(finishes: RunFinish[]): RunFinishHistory {
  return { finishes, truncated: BigInt(finishes[0]?.terminalGeneration ?? '0') > 16n }
}
