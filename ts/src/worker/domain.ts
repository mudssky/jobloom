import type { BackendMode, BatchRetryItem, ConfigScopeType, ErrorCode, JobStatus, QueueStatsView, RunStatus, WorkerStatus } from '../types.js'
import type { DispatchStore, FinishTarget } from './dispatch.js'
import type { StepReader, StepStore } from './steps.js'

/** Values accepted by the durable JSON boundary. Use strings for large identifiers. */
export type JsonValue = null | string | number | boolean | JsonValue[] | { [key: string]: JsonValue }
export type JsonObject = { [key: string]: JsonValue }

/** All domain instants are integral UTC Unix milliseconds, not client-authorized write times. */
export type Instant = number
/** Unsigned notation for a nonnegative signed 64-bit ordinal, never a JS Number. */
export type Ordinal = string

/** Machine-readable store failure. Never includes a raw driver exception. */
export class JobLoomError extends Error {
  constructor(readonly code: ErrorCode) {
    super('JobLoom: ' + code)
    this.name = 'JobLoomError'
  }
}

/** Expiry gates new starts only; the timeout applies to each individual Attempt. */
export interface TimeBounds {
  /** Integer 1–86400000 ms from reservation, including local waits. */
  executionTimeoutMs?: number
  /** Absolute UTC ms, strictly after admission and runAt. */
  expiresAt?: Instant
}

export interface EnqueueOptions extends TimeBounds {
  queue?: string
  priority?: number
  runAt?: Instant
  maxAttempts?: number
  itemKey?: string
  dedupKey?: string
  concurrencyKey?: string
  submissionId?: string
  traceParent?: string
  cacheKey?: string
  /** Only a never-sent standalone request may use an explicitly enabled local fallback. */
  disposable?: boolean
}

export interface EnqueueRequest extends EnqueueOptions {
  jobType: string
  payload?: JsonValue
}

/** Private storage snapshot, not an Ops projection. */
export interface Job extends TimeBounds {
  id: string
  queue: string
  jobType: string
  runId?: string
  itemKey?: string
  dedupKey?: string
  concurrencyKey?: string
  submissionId?: string
  traceParent?: string
  cacheKey?: string
  priority: number
  status: JobStatus
  payload: JsonValue
  result?: JsonValue
  attempts: number
  maxAttempts: number
  phase?: string
  lastErrorCode?: string
  lastErrorMessage?: string
  fencingToken: Ordinal
  activeAttemptId?: string
  lockedBy?: string
  lockedUntil?: Instant
  createdAt: Instant
  updatedAt: Instant
  runAt: Instant
  startedAt?: Instant
  finishedAt?: Instant
}

export interface Attempt {
  id: string
  jobId: string
  workerId: string
  attemptNo: Ordinal
  fencingToken: Ordinal
  status: 'running' | 'completed' | 'retry' | 'failed' | 'lost'
  startedAt: Instant
  /** Immutable per-attempt cutoff, independent of the renewable lease. */
  executionDeadline?: Instant
  finishedAt?: Instant
  phase?: string
  result?: JsonValue
  errorCode?: string
  errorMessage?: string
}

export interface EnqueueOutcome {
  job: Job
  deduplicated: boolean
  priorityBumped: boolean
}

export interface ClaimRequest {
  workerId: string
  queue?: string
  limit?: number
  leaseMs?: number
  /** Omission is a low-level wildcard; an empty list accepts nothing. */
  acceptedJobTypes?: readonly string[]
}

/** Retain the original tuple. Do not reconstruct it from a later getJob. */
export interface JobOwner {
  readonly jobId: string
  readonly attemptId: string
  readonly fencingToken: Ordinal
}

export interface ClaimedJob {
  job: Job
  attempt: Attempt
  owner: JobOwner
}

export interface Failure {
  code?: string
  message: string
  /** Omit for permanent failure. Exhausting the budget overrides this deadline. */
  retryAt?: Instant
}

export interface SubmitRunItem extends TimeBounds {
  itemKey?: string
  dedupKey?: string
  concurrencyKey?: string
  priority?: number
  payload?: JsonValue
  traceParent?: string
  cacheKey?: string
}

export interface SubmitRunRequest {
  taskType: string
  items: readonly SubmitRunItem[]
  queue?: string
  runConcurrency?: number
  maxAttempts?: number
  metadata?: JsonValue
  /** Optional independent Job on each selected terminal generation. */
  onFinish?: FinishTarget
}

export interface Run {
  id: string
  taskType: string
  queue: string
  status: RunStatus
  controlStatus: 'active' | 'paused' | 'cancelled'
  parentRunId?: string
  rerunKind?: 'clone' | 'failed'
  rerunReason?: string
  metadata?: JsonValue
  runConcurrency: number
  totalItems: number
  runningItems: number
  completedItems: number
  failedItems: number
  cancelledItems: number
  /** Exact generation, starting at "0" for configured Runs. */
  terminalGeneration?: Ordinal
  createdAt: Instant
  updatedAt: Instant
  startedAt?: Instant
  finishedAt?: Instant
}

export interface ScheduleDef {
  id: string
  name?: string
  description?: string
  /** Exactly one of cronExpr (5 or 6 numeric fields) and intervalSeconds is required. */
  cronExpr?: string
  intervalSeconds?: number
  /** Name or alias from the pinned IANA catalog. Only omission defaults to UTC. */
  timezone?: string
  mode?: 'cas' | 'leader'
  allowConcurrent?: boolean
}

export type ScheduleOutcome = 'completed' | 'failed' | 'skipped'
export interface ScheduleState extends ScheduleDef {
  /** Legacy store adapters may omit these dispatch-specific fields. */
  targetKind?: 'callback' | 'enqueue'
  deleted?: boolean
  retiredOnce?: boolean
  lastScheduledFor?: Instant
  name: string
  timezone: string
  mode: 'cas' | 'leader'
  allowConcurrent: boolean
  enabled: boolean
  paused: boolean
  revision: number
  runningRunId?: string
  nextRunAt?: Instant
  lastRunAt?: Instant
  lastDurationMs?: number
  lastStatus?: ScheduleOutcome
  lastSummary?: string
  lastError?: string
  consecutiveFailures: number
  updatedAt: Instant
}

export interface ScheduleClaim {
  scheduleId: string
  instanceId: string
  triggerSource: 'schedule' | 'manual' | 'event'
  leaseMs?: number
  expectedRevision?: number
  scheduledFor?: Instant
  nextRunAt?: Instant
  leader?: LeaderGuard
}

export interface ScheduleRun {
  id: string
  scheduleId: string
  instanceId: string
  triggerSource: ScheduleClaim['triggerSource']
  status: 'running' | ScheduleOutcome
  scheduledFor?: Instant
  lockedUntil?: Instant
  startedAt: Instant
  finishedAt?: Instant
  durationMs?: number
  summary?: string
  errorMessage?: string
}

export interface ScheduleOwner {
  readonly scheduleId: string
  readonly runId: string
  readonly instanceId: string
}

/** Snapshot the execution identity independently of the mutable schedule definition. */
export function scheduleOwner(run: ScheduleRun): ScheduleOwner {
  return { scheduleId: run.scheduleId, runId: run.id, instanceId: run.instanceId }
}

export interface ScheduleResult {
  status: ScheduleOutcome
  summary?: string
  errorMessage?: string
}

/** Descending, exclusive cursor after exact filters; one extra row is allowed for Ops. */
export interface StorePage {
  limit?: number
  before?: { ms: Instant; id: string }
}
export interface JobFilter extends StorePage {
  queue?: string
  jobType?: string
  runId?: string
  status?: JobStatus
}
export interface RunFilter extends StorePage {
  status?: RunStatus
}
export type QueueStats = QueueStatsView

export interface Worker {
  workerId: string
  serviceName: string
  queues: string[]
  jobTypes: string[]
  concurrency: number
  metadata?: JsonValue
  status: WorkerStatus
  startedAt: Instant
  lastHeartbeatAt: Instant
  expiresAt: Instant
  updatedAt: Instant
}

export interface WorkerRegistration {
  workerId: string
  serviceName?: string
  queues?: readonly string[]
  jobTypes?: readonly string[]
  concurrency?: number
  metadata?: JsonValue
  status?: WorkerStatus
  ttlMs?: number
}

export interface WorkerHeartbeat {
  workerId: string
  status?: WorkerStatus
  ttlMs?: number
  queues?: readonly string[]
  jobTypes?: readonly string[]
  concurrency?: number
  metadata?: JsonValue
}

export interface WorkerFilter {
  status?: WorkerStatus
  queue?: string
  jobType?: string
}

export interface ResourceLimit {
  resourceKey: string
  maxConcurrency?: number
  minIntervalMs?: number
  nextAllowedAt?: Instant
  /** Explicit shared cooldown survives ordinary limit replacements. */
  cooldownUntil?: Instant
  updatedAt: Instant
}

export interface ResourceLimitInput {
  resourceKey: string
  maxConcurrency?: number
  minIntervalMs?: number
}

/** A queue-wide pause omits jobType. Empty strings are never wildcards. */
export interface PauseTarget {
  queue: string
  jobType?: string
}

/** The state of the exact scope, not overall claimability. */
export interface PauseState extends PauseTarget {
  paused: boolean
}

/** One retained, active pause. */
export interface QueuePause extends PauseTarget {
  id: string
  pausedAt: Instant
}

/** Active pauses ordered by descending (pausedAt, id). */
export interface PauseFilter extends StorePage {
  queue?: string
}

/** Standalone deaths ordered by descending (finishedAt, id). */
export interface DeadJobFilter extends PauseFilter {
  jobType?: string
  errorCode?: string
  /** Inclusive lower bound. */
  finishedFrom?: Instant
  /** Exclusive upper bound. */
  finishedBefore?: Instant
}

/** A selection identifies a particular death, not just its Job. */
export interface ReplayTarget {
  readonly id: string
  readonly fencingToken: Ordinal
}

/** Preview does not lock or authorize a future replay. */
export interface DeadJob extends ReplayTarget {
  queue: string
  jobType: string
  finishedAt: Instant
  lastErrorCode?: string
}

/** At most 100 unique targets. Cancellation stops future starts, not submitted writes. */
export interface ReplayRequest {
  targets: readonly ReplayTarget[]
  maxPerSecond?: number
  signal?: AbortSignal
}

/** Additional read capability; custom Ops readers need not implement it. */
export interface GovernanceReader {
  /** List exact active scopes, including empty queues. */
  listQueuePauses(filter?: PauseFilter): Promise<QueuePause[]>
  /** Inspect retained standalone dead Jobs without accessing their payloads. */
  previewDeadJobs(filter?: DeadJobFilter): Promise<DeadJob[]>
}

/** Optional storage capability. Never emulate it with an unconditional legacy write. */
export interface GovernanceStore extends GovernanceReader {
  /** Pause new reservations without interrupting work. */
  pauseQueue(queue: string): Promise<PauseState>
  /** Remove just the queue pause. */
  resumeQueue(queue: string): Promise<PauseState>
  /** Pause a type only within this queue. */
  pauseJobType(queue: string, jobType: string): Promise<PauseState>
  /** Remove just this type pause. */
  resumeJobType(queue: string, jobType: string): Promise<PauseState>
  /** Extend an existing limit's cooldown using authority time, returning its new deadline. */
  cooldownResource(resourceKey: string, delayMs: number): Promise<Instant>
  /** Resolve an active binding, including a waiting Job not yet settled by expiry. */
  getJobByDedupKey(queue: string, dedupKey: string): Promise<Job | undefined>
  /** Cancel only the exact observed binding and token. */
  cancelByDedupKey(queue: string, dedupKey: string, expectedJobId: string, expectedFencingToken: Ordinal): Promise<Job>
  /** Pace confirmed, independent transitions in selection order. */
  replayDeadJobs(request: ReplayRequest): Promise<BatchRetryItem[]>
  /** Settle one due page (default 16, maximum 64); never delete history. */
  expireJobs(limit?: number): Promise<number>
}

export interface ConfigEntry {
  scopeType: ConfigScopeType
  scopeId: string
  namespace: string
  config: JsonObject
  revision: number
  updatedBy?: string
  updatedAt: Instant
}

export interface ConfigFilter {
  namespace?: string
  scopeType?: ConfigScopeType
  scopeId?: string
}

export interface UpsertConfigInput {
  scopeType: ConfigScopeType
  scopeId?: string
  namespace?: string
  config: JsonObject
  expectedRevision?: number
  updatedBy?: string
}

export interface ConfigSchema {
  namespace: string
  schema: JsonObject
  description?: string
  updatedAt: Instant
}

export interface EffectiveConfig {
  namespace: string
  config: JsonObject
  revision: number
}

export interface ConfigStore {
  upsertConfig(input: UpsertConfigInput): Promise<ConfigEntry>
  deleteConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<boolean>
  getConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<ConfigEntry | undefined>
  listConfigs(filter?: ConfigFilter): Promise<ConfigEntry[]>
  upsertConfigSchema(namespace: string, schema: JsonObject, description?: string): Promise<ConfigSchema>
  getConfigSchema(namespace: string): Promise<ConfigSchema | undefined>
  listConfigSchemas(): Promise<ConfigSchema[]>
}

/** A read-only mount needs no claim API, business registry or driver-specific methods. */
export interface OpsReader {
  listJobs(filter?: JobFilter): Promise<Job[]>
  listAttempts(id: string, page?: StorePage): Promise<Attempt[]>
  listRuns(filter?: RunFilter): Promise<Run[]>
  listSchedules(): Promise<ScheduleState[]>
  listScheduleRuns(id: string, page?: StorePage): Promise<ScheduleRun[]>
  queueStats(): Promise<QueueStats[]>
  listWorkers(filter?: WorkerFilter): Promise<Worker[]>
}

export interface WorkerStore {
  upsertWorker(registration: WorkerRegistration): Promise<Worker>
  heartbeatWorker(heartbeat: WorkerHeartbeat): Promise<Worker>
  deregisterWorker(workerId: string): Promise<boolean>
  listWorkers(filter?: WorkerFilter): Promise<Worker[]>
}

export interface ResourceLimitStore {
  setResourceLimit(limit: ResourceLimitInput): Promise<ResourceLimit>
  deleteResourceLimit(resourceKey: string): Promise<boolean>
  getResourceLimit(resourceKey: string): Promise<ResourceLimit | undefined>
  listResourceLimits(): Promise<ResourceLimit[]>
}

export interface QueueStore {
  enqueue(request: EnqueueRequest): Promise<EnqueueOutcome>
  getJob(id: string): Promise<Job>
  claim(request: ClaimRequest): Promise<ClaimedJob[]>
  heartbeat(owner: JobOwner, leaseMs?: number, phase?: string): Promise<void>
  complete(owner: JobOwner, result?: JsonValue): Promise<Job>
  failOrRetry(owner: JobOwner, failure: Failure): Promise<Job>
  rescueExpiredLeases(): Promise<string[]>
  cancelJob(id: string): Promise<Job>
  retryDeadJob(id: string): Promise<Job>
}

export interface BatchEnqueuer {
  /** Atomic, strict batch. Never emulate this with multiple single admissions. */
  enqueueBatch(items: readonly EnqueueRequest[]): Promise<Job[]>
}

export interface RunStore {
  submitRun(request: SubmitRunRequest): Promise<Run>
  getRun(id: string): Promise<Run>
  pauseRun(id: string): Promise<Run>
  resumeRun(id: string): Promise<Run>
  cancelRun(id: string): Promise<Run>
  rerunFailed(id: string, reason?: string): Promise<Run>
  cloneRun(id: string, reason?: string): Promise<Run>
}

export interface ScheduleStore {
  upsertSchedule(definition: ScheduleDef, initialNext?: Instant, expectedRevision?: number): Promise<ScheduleState>
  getSchedule(id: string): Promise<ScheduleState>
  pauseSchedule(id: string): Promise<ScheduleState>
  resumeSchedule(id: string): Promise<ScheduleState>
  claimScheduleRun(request: ScheduleClaim): Promise<ScheduleRun>
  heartbeatScheduleRun(owner: ScheduleOwner, leaseMs?: number): Promise<void>
  finishScheduleRun(owner: ScheduleOwner, result: ScheduleResult): Promise<ScheduleRun>
  rescueScheduleLeases(): Promise<string[]>
}

export interface LeaderGuard {
  readonly lockName: string
  readonly holderId: string
  readonly generation: Ordinal
  readonly expiresAt: Instant
  /** A cancellation hint; the store must still validate the generation at dispatch. */
  readonly lost: AbortSignal
}
export interface LeaderLock {
  tryAcquire(name: string, holder: string, ttlMs: number): Promise<LeaderGuard | undefined>
  renew(guard: LeaderGuard, ttlMs: number): Promise<LeaderGuard | undefined>
  release(guard: LeaderGuard): Promise<boolean>
}

export interface CacheStore {
  /** undefined means a miss. JSON null is a cache hit. */
  cacheGet(key: string): Promise<JsonValue | undefined>
  cacheSet(key: string, value: JsonValue, expiresAt?: Instant): Promise<void>
}

export interface BackendInfo {
  /** Non-sensitive namespace identity supplied only to host policy code. */
  readonly dispatchNamespace?: string
  readonly mode: BackendMode
  readonly degraded: boolean
  /** Inspection handles cannot supervise a Worker or maintenance loop. */
  readonly readOnly?: boolean
  /** Explicit support for bounded admissions and guarded automatic maintenance.
   * An older adapter may still serve ungoverned work without opting in. */
  readonly governanceEnabled?: boolean
  now(): Promise<Instant>
  /** Recovery of the original authority is independent of the local backlog. */
  readonly scheduleAvailable?: boolean
  jobNow?(jobId: string): Promise<Instant>
  jobCache?(jobId: string): CacheStore | null
}

/** Required storage capabilities. A host owns its adapter's lifetime. */
export interface Backend extends BackendInfo, OpsReader, QueueStore, RunStore, ScheduleStore, WorkerStore, ResourceLimitStore,
  Partial<GovernanceStore>, Partial<DispatchStore>, Partial<StepReader>, Partial<StepStore> {
  enqueueBatch?: BatchEnqueuer['enqueueBatch']
  cache?: CacheStore
  leader?: LeaderLock
}
