import { errorCodes } from '../types.js'
import type { ConfigScopeType, ErrorCode, HealthSnapshot, JobStatus, LeadershipState } from '../types.js'
import {
  builtinRuntimeConfigSchema, GLOBAL_SCOPE_ID, mergeConfigPatch,
  normalizeConfigObject, normalizeScope, RUNTIME_NAMESPACE, validConfigNamespace,
  rejectSensitiveConfig, validateConfigWrite, validateConfigSchema,
} from './config.js'
import { JobLoomError } from './domain.js'
import type {
  Backend, ClaimedJob, ConfigEntry, ConfigFilter, ConfigSchema, ConfigStore, EffectiveConfig,
  DeadJobFilter, GovernanceStore, LeaderGuard, PauseFilter, ReplayRequest, TimeBounds,
  EnqueueOptions, EnqueueRequest, Job, JsonObject, JsonValue, ResourceLimit, ResourceLimitInput,
  ScheduleDef, ScheduleOutcome, ScheduleRun, StorePage, SubmitRunRequest, UpsertConfigInput, Worker, WorkerFilter,
} from './domain.js'
import { Dispatcher } from './dispatcher.js'
import type { DispatchOptions, ScheduleDeclaration } from './dispatch.js'
import { QueueSelector } from './queue-policy.js'
import type { QueuePolicy } from './queue-policy.js'
import { leased } from './lease.js'
import { invokeHandler, StepStorageError } from './step-context.js'
import { MemoryBackend } from './memory.js'
import { registry } from './monitor.js'
import type { Monitor } from './monitor.js'
import { abortable, CacheFills, normalizeRetry, PermanentFailure, ResourceGate, RetryAfter, retryDelay, wait } from './policy.js'
import type { Awaitable, JobHandler, JobOptions, RetryPolicy, ScheduleHandler } from './policy.js'
import { retention } from './retention.js'
import type { MaintenanceOptions, RetentionStore } from './retention.js'
import { Scheduler, scheduleAvailable } from './scheduler.js'
import type { ScanProgress } from './scheduler.js'
import { localWakeups, Wakeup } from './wakeup.js'
import { check, compare, DEFAULT_LEASE, instant, integer, json, newId, normalizeEnqueue, text } from './validation.js'

/** Best-effort postcommit notifications. No application identifiers or error text. */
export type Observation =
  | { kind: 'job_settled'; status: JobStatus; cacheHit: boolean; waitMs: number; durationMs: number }
  | { kind: 'schedule_settled'; status: ScheduleOutcome }
  | { kind: 'rescued'; jobs: number; schedules: number }
  | { kind: 'leadership'; leadership: LeadershipState }
  | { kind: 'error'; code: ErrorCode }

export interface JobLoomOptions extends DispatchOptions {
  backend?: Backend
  serviceName?: string
  instanceId?: string
  queue?: string
  /** Opt in to rotating 1–64 distinct queues instead of a single queue. */
  fairQueues?: readonly string[]
  /** Explicit local selection policy; exclusive with queue and fairQueues. */
  queuePolicy?: QueuePolicy
  concurrency?: number
  schedulerOnly?: boolean
  leaseMs?: number
  leaderTtlMs?: number
  pollIntervalMs?: number
  schedulerIntervalMs?: number
  rescueIntervalMs?: number
  /** Opt-in automatic history/Worker deletion. Expiry recovery is independent. */
  maintenance?: MaintenanceOptions
  shutdownTimeoutMs?: number
  /** Optional non-sensitive worker metadata persisted in the durable worker registry. */
  workerMetadata?: JsonValue
  observe?: (event: Observation) => Awaitable<void>
}

export interface RunOnceOptions {
  limit?: number
  queue?: string
  signal?: AbortSignal
}

export interface ChunkOptions {
  /** 1–1024 standalone requests per independently acknowledged atomic batch. */
  chunkSize: number
  signal?: AbortSignal
}

type ConfigTarget = { serviceName?: string; queue?: string; workerId?: string }

interface Registration {
  handler: JobHandler
  retry: Required<RetryPolicy>
  gate?: ResourceGate
  ttlMs?: number
  coalesce?: boolean
}

class Group {
  readonly admission = new AbortController()
  readonly work = new AbortController()
  readonly workersChanged = new Wakeup()
  readonly scheduleChanged = new Wakeup()
  readonly scan: ScanProgress = { failures: 0, partial: false }
  slotAvailable?: Wakeup
  readonly tasks = new Set<Promise<unknown>>()
  done!: Promise<void>

  track<T>(task: Promise<T>, onError?: (error: unknown) => void): Promise<T> {
    this.tasks.add(task)
    void task.then(
      () => this.tasks.delete(task),
      error => { this.tasks.delete(task); onError?.(error) },
    )
    return task
  }

  async drain() {
    // An in-flight admission may publish another task during the join.
    while (this.tasks.size) await Promise.allSettled([...this.tasks])
  }
}

function bounded(ms: number) { return integer(ms, 1, 86400000) }

function backendDefaultIntervals(backend: Backend): { pollIntervalMs: number; schedulerIntervalMs: number } {
  switch (backend.mode) {
    case 'sqlite':
      return { pollIntervalMs: 750, schedulerIntervalMs: 2000 }
    case 'postgres':
      return { pollIntervalMs: localWakeups.has(backend) ? 2000 : 1000, schedulerIntervalMs: 2000 }
    case 'redis':
    case 'redis_memory_fallback':
      return { pollIntervalMs: 500, schedulerIntervalMs: 2000 }
    default:
      return { pollIntervalMs: 250, schedulerIntervalMs: 1000 }
  }
}

async function* requests(source: AsyncIterable<EnqueueRequest> | Iterable<EnqueueRequest>, signal?: AbortSignal) {
  if (!signal || !(Symbol.asyncIterator in source)) { yield* source; return }
  const producer = source[Symbol.asyncIterator]()
  let ended = false
  try {
    for (;;) {
      const item = await abortable(signal, () => producer.next())
      if (item.done) { ended = true; return }
      yield item.value
    }
  } finally {
    if (!ended && producer.return) {
      // A generator's return() may queue behind its blocked next(). Signal
      // cancellation must not wait indefinitely for that host-owned read.
      const closing = Promise.resolve().then(() => producer.return!())
      if (signal.aborted) void closing.catch(() => {})
      else await closing
    }
  }
}

/** An embedded producer, worker and scheduler. Construction is inert: the
 * caller chooses when to register, start, shut down and close its backend. */
export class JobLoom {
  readonly backend: Backend
  readonly serviceName: string
  readonly instanceId: string
  readonly #options: Required<Omit<JobLoomOptions, keyof DispatchOptions | 'queuePolicy' | 'serviceName' | 'instanceId' | 'backend' | 'observe' | 'fairQueues' | 'queue' | 'workerMetadata' | 'maintenance'>>
  readonly #maintenance?: Required<MaintenanceOptions>
  readonly #workerMetadata?: JsonValue
  readonly #observer: JobLoomOptions['observe']
  readonly #handlers = new Map<string, Registration>()
  readonly #gates = new Map<string, ResourceGate>()
  readonly #fills = new CacheFills()
  readonly #queues: readonly string[]
  readonly #selector: QueueSelector
  readonly #explicitPolicy: boolean
  readonly #dispatcher: Dispatcher
  readonly #scheduler: Scheduler
  #registry?: ReturnType<typeof registry>
  #group?: Group
  #ticking?: AbortController
  readonly #configSubscribers = new Map<string, Array<(effective: EffectiveConfig) => Awaitable<void>>>()
  #localLimit: number
  #inFlight = 0
  #draining = false
  #dynPollMs: number
  #dynSchedMs: number
  #spawnedWorkers = 0

  constructor(options: JobLoomOptions = {}) {
    this.backend = options.backend ?? new MemoryBackend()
    this.serviceName = text(options.serviceName ?? 'default')
    this.instanceId = text(options.instanceId ?? newId('inst'))
    this.#workerMetadata = options.workerMetadata === undefined ? undefined : json(options.workerMetadata)
    this.#observer = options.observe
    if (options.maintenance !== undefined) {
      check(options.maintenance && this.backend.leader && !this.backend.readOnly &&
        this.backend.governanceEnabled === true && typeof (this.backend as Partial<RetentionStore>).cleanup === 'function')
      const intervalMs = bounded(options.maintenance.intervalMs)
      const ttlMs = integer(options.maintenance.ttlMs ?? Math.max(intervalMs * 3, 30000), intervalMs * 3)
      this.#maintenance = { intervalMs, policy: retention(options.maintenance.policy), ttlMs }
    }
    this.#explicitPolicy = options.queuePolicy !== undefined
    if (this.#explicitPolicy) check(options.queue === undefined && options.fairQueues === undefined && options.queuePolicy)
    if (options.fairQueues !== undefined) check(options.queue === undefined && Array.isArray(options.fairQueues))
    this.#selector = new QueueSelector(options.queuePolicy ?? {
      strategy: options.fairQueues ? 'round_robin' : 'strict',
      queues: options.fairQueues ?? [text(options.queue ?? 'default')],
    })
    this.#queues = this.#selector.queues
    this.#dispatcher = new Dispatcher(this.backend, this.serviceName, this.instanceId, options)
    const defaults = backendDefaultIntervals(this.backend)
    this.#options = {
      concurrency: integer(options.concurrency ?? 1, 1, 4096),
      schedulerOnly: options.schedulerOnly ?? false, leaseMs: bounded(options.leaseMs ?? DEFAULT_LEASE),
      pollIntervalMs: bounded(options.pollIntervalMs ?? defaults.pollIntervalMs),
      leaderTtlMs: bounded(options.leaderTtlMs ?? 15000),
      schedulerIntervalMs: bounded(options.schedulerIntervalMs ?? defaults.schedulerIntervalMs),
      rescueIntervalMs: bounded(options.rescueIntervalMs ?? 5000),
      shutdownTimeoutMs: bounded(options.shutdownTimeoutMs ?? 30000),
    }
    this.#localLimit = this.#options.concurrency
    this.#dynPollMs = this.#options.pollIntervalMs
    this.#dynSchedMs = this.#options.schedulerIntervalMs
    const { leaseMs, leaderTtlMs, schedulerIntervalMs, schedulerOnly } = this.#options
    check(typeof schedulerOnly === 'boolean' && leaseMs >= 3)
    if (leaderTtlMs < 3 * schedulerIntervalMs) {
      const error = new JobLoomError('invalid_argument')
      error.message += `: leaderTtlMs must be at least ${3 * schedulerIntervalMs} (3 × schedulerIntervalMs ${schedulerIntervalMs})`
      throw error
    }
    this.#scheduler = new Scheduler(this.backend, this.instanceId, leaseMs, leaderTtlMs, this.#dispatcher,
      leadership => this.#emit({ kind: 'leadership', leadership }),
      status => this.#emit({ kind: 'schedule_settled', status }),
      this.#error)
  }

  #emit(event: Observation) {
    // A monitor failure must not turn a committed acknowledgement into an error.
    try { this.#registry?.observe(event) } catch { /* best-effort telemetry */ }
    const observer = this.#observer
    if (observer) void Promise.resolve().then(() => observer(event)).catch(() => {})
  }

  /** Enable local collection from now on. Repeated calls share the same
   * counters, subscriber capacity and optional Webhook supervisor. */
  monitor(): Monitor {
    this.#registry ??= registry(this, () => {
      const group = this.#group
      return group && !group.admission.signal.aborted && this.#scheduler.enabled ? group.scan : undefined
    })
    return this.#registry.monitor
  }

  readonly #error = (error: unknown) => {
    const code = error instanceof JobLoomError && errorCodes.includes(error.code) ? error.code : 'internal_error'
    this.#emit({ kind: 'error', code })
  }

  /** No network I/O or business registry is needed for local health. */
  health(): HealthSnapshot {
    const mode = this.backend.mode, fallback = mode === 'redis_memory_fallback'
    const degraded = fallback || this.backend.degraded
    return {
      service_name: this.serviceName, instance_id: this.instanceId, backend_mode: mode, degraded,
      degraded_reason: degraded ? (fallback ? 'local memory fallback' : 'backend degraded') : undefined,
      leadership: this.#scheduler.leadership, spec_version: 'v1', timestamp: new Date().toISOString(),
    }
  }

  /** Register before starting. Identical resource names share one capacity and pacing gate. */
  registerJob(jobType: string, handler: JobHandler, options: JobOptions = {}): void {
    check(!this.#group, 'invalid_state_transition')
    check(!this.#handlers.has(text(jobType)), 'already_exists')
    check(typeof handler === 'function')
    const registration: Registration = { handler, retry: normalizeRetry(options.retry) }
    if (options.cache) {
      check(this.backend.cache || this.backend.jobCache)
      registration.ttlMs = integer(options.cache.ttlMs, 1, Number.MAX_SAFE_INTEGER)
      check(options.cache.coalesce === undefined || typeof options.cache.coalesce === 'boolean')
      registration.coalesce = options.cache.coalesce
    }
    if (options.rateLimit) {
      const gate = new ResourceGate(options.rateLimit), current = this.#gates.get(gate.resource)
      check(!current || current.capacity === gate.capacity && current.interval === gate.interval)
      registration.gate = current ?? gate
      this.#gates.set(gate.resource, registration.gate)
    }
    this.#handlers.set(jobType, registration)
  }

  /** Persist one definition, retaining the cursor when it is unchanged. */
  async registerSchedule(definition: ScheduleDef, handler: ScheduleHandler, options: { expectedRevision?: number } = {}) {
    check(!this.#group, 'invalid_state_transition')
    return this.#scheduler.register(definition, handler, options.expectedRevision)
  }

  /** Authorize a new Enqueue definition or an exact full replacement. */
  async declareSchedule(input: ScheduleDeclaration, options: { fromOps?: boolean } = {}) {
    return this.#dispatcher.declare(input, options.fromOps === true)
  }

  /** Change one observed Enqueue revision without moving its automatic cursor. */
  async setSchedulePaused(id: string, expectedRevision: number, paused: boolean) {
    return this.#dispatcher.pause(id, expectedRevision, paused)
  }

  /** Retire a drained definition without cancelling Jobs or deleting receipts. */
  async unregisterSchedule(id: string, expectedRevision: number, options: { enqueueOnly?: boolean } = {}) {
    const row = await this.#dispatcher.unregister(id, expectedRevision, options.enqueueOnly === true)
    await this.#scheduler.unbind(id, expectedRevision)
    return row
  }

  /** Submit one manual Enqueue intent. This confirms admission, not execution. */
  async dispatchScheduleNow(id: string, expectedRevision: number, requestId: string) {
    const receipt = await this.#dispatcher.manual(id, expectedRevision, requestId)
    this.#emit({ kind: 'schedule_settled', status: 'completed' })
    return receipt
  }

  /** Look up live definitions, or one exact ID including a tombstone. */
  async listScheduleDefinitions(id?: string) {
    check(this.backend.listScheduleDefinitions, 'backend_unavailable')
    return this.backend.listScheduleDefinitions(id)
  }

  /** Read retained delivery receipts and current independent Job status. */
  async listScheduleDeliveries(id: string, page?: StorePage) {
    check(this.backend.listScheduleDeliveries, 'backend_unavailable')
    return this.backend.listScheduleDeliveries(id, page)
  }

  /** Read the newest 16 terminal generation snapshots. */
  async listRunFinishes(id: string) {
    check(this.backend.listRunFinishes, 'backend_unavailable')
    return this.backend.listRunFinishes(id)
  }

  /** Inspect committed step metadata without loading keys or private output. */
  async listJobSteps(id: string) {
    check(this.backend.listJobSteps, 'backend_unavailable')
    return this.backend.listJobSteps(id)
  }

  #budget(type: string, override?: number) {
    return override ?? this.#handlers.get(type)?.retry.maxAttempts ?? 3
  }

  #checkBounds(input: TimeBounds) {
    // Extra object properties are silently ignored by many older adapters.
    // Never send a time-bounded request without explicit storage support.
    check(input && typeof input === 'object')
    check(this.backend.governanceEnabled === true ||
      (input.executionTimeoutMs === undefined && input.expiresAt === undefined), 'invalid_state_transition')
  }

  /** Admit a standalone job, applying submission overrides before registered defaults. */
  async enqueue(jobType: string, payload: JsonValue = {}, options: EnqueueOptions = {}) {
    this.#checkBounds(options)
    return this.backend.enqueue({ ...options, jobType, payload, maxAttempts: this.#budget(jobType, options.maxAttempts) })
  }

  /** Strict atomic admission, never a sequence of network submissions. */
  async enqueueBatch(items: readonly EnqueueRequest[]) {
    check(this.backend.enqueueBatch, 'backend_unavailable')
    check(Array.isArray(items) && items.length)
    for (const item of items) this.#checkBounds(item)
    return this.backend.enqueueBatch(items.map(r => ({ ...r, maxAttempts: this.#budget(r.jobType, r.maxAttempts) })))
  }

  /** Yield one confirmed chunk at a time. A failure or early consumer return
   * stops input consumption; no failed or ambiguous chunk is retried. */
  async *enqueueChunks(source: AsyncIterable<EnqueueRequest> | Iterable<EnqueueRequest>,
    options: ChunkOptions): AsyncGenerator<Job[]> {
    const chunkSize = integer(options?.chunkSize, 1, 1024), signal = options.signal
    check(this.backend.enqueueBatch, 'backend_unavailable')
    signal?.throwIfAborted()
    let items: EnqueueRequest[] = []
    for await (const item of requests(source, signal)) {
      signal?.throwIfAborted()
      // Snapshot before pulling another value: producers may reuse a buffer.
      check(item && typeof item === 'object')
      this.#checkBounds(item)
      items.push(normalizeEnqueue({ ...item, maxAttempts: this.#budget(item.jobType, item.maxAttempts) }))
      if (items.length === chunkSize) {
        yield await this.backend.enqueueBatch(items)
        items = []
        signal?.throwIfAborted()
      }
    }
    signal?.throwIfAborted()
    if (items.length) yield await this.backend.enqueueBatch(items)
  }

  /** Submit a nonempty homogeneous Run. */
  async submitRun(request: SubmitRunRequest) {
    check(request && Array.isArray(request.items))
    for (const item of request.items) this.#checkBounds(item)
    const input = { ...request, maxAttempts: this.#budget(request.taskType, request.maxAttempts) }
    return input.onFinish === undefined ? this.backend.submitRun(input) : this.#dispatcher.submit(input)
  }

  /** Create a new Run from failed members without changing the parent. */
  async rerunFailed(id: string, reason?: string) { return this.backend.rerunFailed(id, reason) }

  /** List registered workers, projecting expired online/draining rows as offline. */
  async listWorkers(filter?: WorkerFilter): Promise<Worker[]> {
    return this.backend.listWorkers(filter)
  }

  /** Configure or update a shared cross-worker resource limit. */
  async setResourceLimit(limit: ResourceLimitInput): Promise<ResourceLimit> {
    return this.backend.setResourceLimit(limit)
  }

  /** Remove a shared cross-worker resource limit. */
  async deleteResourceLimit(resourceKey: string): Promise<boolean> {
    return this.backend.deleteResourceLimit(resourceKey)
  }

  /** Read one shared resource limit if configured. */
  async getResourceLimit(resourceKey: string): Promise<ResourceLimit | undefined> {
    return this.backend.getResourceLimit(resourceKey)
  }

  /** List all shared resource limits ordered by resourceKey ascending. */
  async listResourceLimits(): Promise<ResourceLimit[]> {
    return this.backend.listResourceLimits()
  }

  #governance<K extends keyof GovernanceStore>(verb: K): GovernanceStore[K] {
    const method = this.backend[verb]
    check(typeof method === 'function', 'backend_unavailable')
    return method.bind(this.backend) as GovernanceStore[K]
  }

  /** Pause new reservations for this queue. */
  async pauseQueue(queue: string) { return this.#governance('pauseQueue')(queue) }
  /** Clear only this queue's pause. */
  async resumeQueue(queue: string) { return this.#governance('resumeQueue')(queue) }
  /** Pause this type in the named queue only. */
  async pauseJobType(queue: string, jobType: string) { return this.#governance('pauseJobType')(queue, jobType) }
  /** Clear just the requested queue-local type pause. */
  async resumeJobType(queue: string, jobType: string) { return this.#governance('resumeJobType')(queue, jobType) }
  /** Page active pauses, including empty queues. */
  async listQueuePauses(filter?: PauseFilter) { return this.#governance('listQueuePauses')(filter) }
  /** Explicitly extend a shared cooldown; a Job RetryAfter never does this. */
  async cooldownResource(key: string, delayMs: number) { return this.#governance('cooldownResource')(key, delayMs) }
  /** Observe an active private dedup binding. */
  async getJobByDedupKey(queue: string, key: string) { return this.#governance('getJobByDedupKey')(queue, key) }
  /** Revoke only the previously observed proof, never a new owner. */
  async cancelByDedupKey(queue: string, key: string, id: string, token: string) {
    return this.#governance('cancelByDedupKey')(queue, key, id, token)
  }
  /** Inspect standalone deaths without reserving them. */
  async previewDeadJobs(filter?: DeadJobFilter) { return this.#governance('previewDeadJobs')(filter) }
  /** Requeue a confirmed selection with independent outcomes, never a live query. */
  async replayDeadJobs(request: ReplayRequest) { return this.#governance('replayDeadJobs')(request) }
  /** Settle one bounded page of elapsed starts without deleting history. */
  async expireJobs(limit?: number) { return this.#governance('expireJobs')(limit) }

  #jobNow(id: string) {
    return this.backend.jobNow ? this.backend.jobNow(id) : this.backend.now()
  }

  async #execute(claim: ClaimedJob, parent: AbortSignal) {
    const { job, owner, attempt } = claim
    this.#registry?.claimed(attempt.startedAt - job.runAt)
    const registration = this.#handlers.get(job.jobType)
    check(registration, 'registry_not_configured')
    const { retry, gate, ttlMs, handler } = registration
    // The handler may freely change its copy. Capture identity, timing, key
    // and budget before any host code runs, including the optional cache.
    const { id, attempts, cacheKey, runAt } = job
    const cache = ttlMs && cacheKey
      ? (this.backend.jobCache ? this.backend.jobCache(id) : this.backend.cache)
      : undefined
    let release: (() => void) | undefined, releaseFill: (() => void) | undefined, hit = false
    let result: JsonValue | undefined, failure: { error: unknown } | undefined
    const leaseMs = this.#options.leaseMs
    try {
      // The hard deadline began at reservation, not when JS received the
      // claim. Never let a permit wait, cache miss or late callback reset it.
      const remaining = attempt.executionDeadline === undefined ? undefined :
        attempt.executionDeadline - await this.#jobNow(id)
      await leased(parent, leaseMs, phase => this.backend.heartbeat(owner, leaseMs, phase), async context => {
        if (cache && cacheKey && registration.coalesce) {
          releaseFill = await this.#fills.enter(cache, cacheKey, context.signal)
        }
        if (gate) release = await gate.enter(context.signal)
        context.signal.throwIfAborted()
        if (cache && cacheKey) {
          result = await cache.cacheGet(cacheKey)
          if (result !== undefined) { hit = true; return }
        }
        context.signal.throwIfAborted()
        try {
          const run = () => invokeHandler(this.backend, owner, context, handler, job)
          const value = await (gate ? gate.invoke(context.signal, run) : run())
          if (value !== undefined) {
            try { result = json(value) } catch { throw new PermanentFailure('invalid result') }
          }
        } catch (error) {
          if (error instanceof StepStorageError) {
            if (error.operation !== 'commit' || error.code !== 'invalid_state_transition') throw error
            error = new PermanentFailure('step commit rejected', { code: error.code })
          }
          failure = { error }
        }
      }, remaining, this.backend.mode === 'postgres' ? localWakeups.get(this.backend) : undefined)
      parent.throwIfAborted()
      // Never catch an acknowledgement failure as a handler failure: the
      // write may already have committed on its original authority.
      let settled: Job
      if (failure) {
        const delay = retryDelay(retry, attempts, failure.error)
        const retryAt = delay === undefined ? undefined : instant(await this.#jobNow(id) + delay)
        parent.throwIfAborted()
        const code = failure.error instanceof PermanentFailure && failure.error.code
          ? failure.error.code
          : 'handler_error'
        const message = (failure.error instanceof PermanentFailure || failure.error instanceof RetryAfter) &&
          failure.error.message
          ? failure.error.message
          : 'handler failed'
        settled = await this.backend.failOrRetry(owner, { code, message, retryAt })
      } else {
        settled = await this.backend.complete(owner, result)
      }
      this.#emit({
        kind: 'job_settled', status: settled.status, cacheHit: hit,
        waitMs: Math.max(0, attempt.startedAt - runAt), durationMs: Math.max(0, settled.updatedAt - attempt.startedAt),
      })
      if (!hit && cache && cacheKey && ttlMs && settled.status === 'completed' && settled.result !== undefined) {
        try {
          const expires = instant(await this.#jobNow(id) + ttlMs)
          if (!parent.aborted) await cache.cacheSet(cacheKey, settled.result, expires)
        } catch (error) { this.#error(error) }
      }
    } finally {
      release?.()
      releaseFill?.()
    }
  }

  #acceptedJobTypes() {
    check(this.#handlers.size, 'registry_not_configured')
    return [...this.#handlers.keys()]
  }

  async #claim(queue: string | undefined, acceptedJobTypes: string[], admission: AbortSignal) {
    admission.throwIfAborted()
    if (this.#draining || (this.#explicitPolicy && this.#inFlight > this.#localLimit)) return
    const { queues, start, won } = this.#selector.reserve(queue)
    for (let i = 0; i < queues.length; i++) {
      admission.throwIfAborted()
      if (this.#draining || (this.#explicitPolicy && this.#inFlight > this.#localLimit)) return
      const index = (start + i) % queues.length
      const [claim] = await this.backend.claim({
        queue: queues[index], workerId: this.instanceId, limit: 1, leaseMs: this.#options.leaseMs, acceptedJobTypes,
      })
      if (!claim) continue
      won(index)
      return claim
    }
  }

  async #pass(queue: string | undefined, limit: number, admission: AbortSignal, work: AbortSignal): Promise<number> {
    const acceptedJobTypes = this.#acceptedJobTypes()
    for (let n = 0; n < limit; n++) {
      const claim = await this.#claim(queue, acceptedJobTypes, admission)
      if (!claim) return n
      await this.#execute(claim, work)
    }
    return limit
  }

  /** One execution slot. Count acknowledged attempts, including retries, not
   * ambiguous commits. A missing registry can never claim another type. */
  async runOnce(options: RunOnceOptions = {}): Promise<number> {
    const signal = options.signal ?? new AbortController().signal
    try {
      const queue = options.queue === undefined ? undefined : text(options.queue)
      const limit = integer(options.limit ?? 1)
      if (!this.#explicitPolicy) return await this.#pass(queue, limit, signal, signal)
      const group = this.#group
      if (this.#inFlight >= this.#localLimit || this.#draining || group?.admission.signal.aborted) return 0
      this.#inFlight++
      try {
        if (!group) return await this.#pass(queue, limit, signal, signal)
        // A manual slot shares the running Worker's admission stop and drain.
        const admission = AbortSignal.any([signal, group.admission.signal])
        const work = AbortSignal.any([signal, group.work.signal])
        return await group.track(this.#pass(queue, limit, admission, work))
      } finally { this.#inFlight--; group?.slotAvailable?.notify() }
    } catch (error) {
      if (!signal.aborted) this.#error(error)
      throw error
    }
  }

  #manual(id: string, accepted: boolean) {
    const group = this.#group
    check(!group?.admission.signal.aborted, 'backend_unavailable')
    const admission = this.#scheduler.manual(id)
    const completion = admission.then(async ({ run, handler }) => {
      // Let a Fetch host send the initial running snapshot independently.
      if (accepted) await wait(0)
      return this.#scheduler.execute(run, handler, group?.work.signal ?? new AbortController().signal)
    })
    if (group) group.track(completion, this.#error)
    else void completion.catch(this.#error)
    return accepted ? admission.then(({ run }) => structuredClone(run)) : completion
  }

  /** Await a manual execution's terminal state. Does not advance the automatic cursor. */
  async triggerScheduleNow(id: string): Promise<ScheduleRun> { return this.#manual(id, false) }

  /** Return the running row after admission. A host must keep the event loop alive. */
  async acceptScheduleNow(id: string): Promise<ScheduleRun> { return this.#manual(id, true) }

  /** Execute a single scheduler pass outside the background loop. */
  async tick(signal = new AbortController().signal): Promise<number> {
    check(!this.#group && !this.#ticking, 'invalid_state_transition')
    this.#ticking = new AbortController()
    // stop() ends this pass without revoking callbacks already admitted.
    const admission = AbortSignal.any([signal, this.#ticking.signal])
    const tasks: Promise<ScheduleRun>[] = []
    const stopRenewal = this.#scheduler.keepAlive(admission, () => this.#dynSchedMs)
    try {
      const count = await this.#scheduler.tick(admission, signal, task => {
        void task.catch(this.#error)
        tasks.push(task)
      })
      await Promise.all(tasks)
      return count
    } finally {
      await stopRenewal()
      if (admission.aborted) await this.#scheduler.release()
      this.#ticking = undefined
    }
  }

  async #rescue(signal: AbortSignal) {
    const jobs = await this.backend.rescueExpiredLeases()
    let schedules = 0
    try {
      if (!signal.aborted && this.backend.governanceEnabled !== false && this.backend.expireJobs) await this.backend.expireJobs()
      if (!signal.aborted && scheduleAvailable(this.backend)) schedules = (await this.backend.rescueScheduleLeases()).length
    } finally {
      if (jobs.length || schedules) this.#emit({ kind: 'rescued', jobs: jobs.length, schedules })
    }
  }

  async #maintain(group: Group, options: Required<MaintenanceOptions>) {
    const leader = this.backend.leader!, store = this.backend as Backend & RetentionStore
    const signal = group.admission.signal
    let guard: LeaderGuard | undefined
    try {
      while (!signal.aborted) {
        try {
          guard = guard ? await leader.renew(guard, options.ttlMs) :
            await leader.tryAcquire('maintenance', this.instanceId, options.ttlMs)
          if (guard && !signal.aborted && !guard.lost.aborted) await store.cleanup(options.policy, guard)
        } catch (error) {
          if (!signal.aborted) this.#error(error)
          // A lost acknowledgement requires operator reconciliation before
          // another deletion pass. A stale term must not be reused either.
          if (error instanceof JobLoomError && error.code === 'outcome_unknown') return
          guard = undefined
        }
        await wait(options.intervalMs, signal)
      }
    } finally {
      if (guard) await leader.release(guard)
    }
  }

  get pollIntervalMs(): number { return this.#options.pollIntervalMs }
  get schedulerIntervalMs(): number { return this.#options.schedulerIntervalMs }

  #configStore(): ConfigStore {
    const store = this.backend as Partial<ConfigStore>
    check(typeof store.upsertConfig === 'function' && typeof store.getConfig === 'function', 'backend_unavailable')
    return store as ConfigStore
  }

  /** Validate against secret guard and built-in/registered schema, then persist. */
  async upsertConfig(input: UpsertConfigInput): Promise<ConfigEntry> {
    const store = this.#configStore()
    const s = normalizeScope(input.scopeType, input.scopeId, input.namespace)
    const canonical = normalizeConfigObject(input.config)
    const schema = s.namespace === RUNTIME_NAMESPACE ? undefined : await store.getConfigSchema(s.namespace)
    validateConfigWrite(s, canonical, schema, input.expectedRevision, input.updatedBy)
    return store.upsertConfig({
      scopeType: s.scopeType,
      scopeId: s.scopeId,
      namespace: s.namespace,
      config: canonical,
      expectedRevision: input.expectedRevision,
      updatedBy: input.updatedBy,
    })
  }

  /** Delete a dynamic config entry. */
  async deleteConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<boolean> {
    return this.#configStore().deleteConfig(scopeType, scopeId, namespace)
  }

  /** List matching dynamic config entries. */
  async listConfigs(filter: ConfigFilter = {}): Promise<ConfigEntry[]> {
    return this.#configStore().listConfigs(filter)
  }

  /** Resolve global < service < queue < worker config using RFC 7396 merge. */
  async getEffectiveConfig(namespace = RUNTIME_NAMESPACE, opts: ConfigTarget = {}): Promise<EffectiveConfig> {
    return this.#effectiveConfig(namespace, opts)
  }

  async #effectiveConfig(namespace: string, opts: ConfigTarget, signal?: AbortSignal) {
    check(validConfigNamespace(namespace))
    const store = this.#configStore()
    const svc = opts.serviceName ?? this.serviceName
    const q = opts.queue ?? this.#queues[0]!
    const wid = opts.workerId ?? this.instanceId
    let merged: JsonObject = {}
    let revSum = 0
    for (const [st, sid] of [
      ['global', GLOBAL_SCOPE_ID],
      ['service', svc],
      ['queue', q],
      ['worker', wid],
    ] as const) {
      if (!sid) continue
      const entry = await store.getConfig(st, sid, namespace)
      signal?.throwIfAborted()
      if (entry) {
        merged = mergeConfigPatch(merged, entry.config)
        revSum += entry.revision
      }
    }
    return { namespace, config: merged, revision: revSum }
  }

  /** Register a JSON Schema for a custom business config namespace. */
  async registerConfigSchema(namespace: string, schema: JsonObject, description?: string): Promise<ConfigSchema> {
    check(validConfigNamespace(namespace) && namespace !== RUNTIME_NAMESPACE)
    rejectSensitiveConfig(description)
    const canonical = validateConfigSchema(schema)
    return this.#configStore().upsertConfigSchema(namespace, canonical, description)
  }

  /** List the built-in runtime schema alongside all registered custom schemas. */
  async listConfigSchemas(): Promise<ConfigSchema[]> {
    const stored = await this.#configStore().listConfigSchemas()
    const byNs = new Map(stored.map(s => [s.namespace, s]))
    byNs.set(RUNTIME_NAMESPACE, builtinRuntimeConfigSchema())
    return [...byNs.values()].sort((a, b) => compare(a.namespace, b.namespace))
  }

  /** Subscribe to hot-reloaded effective config updates for a namespace. */
  onConfigChange(namespace: string, callback: (effective: EffectiveConfig) => Awaitable<void>): () => void {
    check(validConfigNamespace(namespace) && typeof callback === 'function')
    const list = this.#configSubscribers.get(namespace) ?? []
    list.push(callback)
    this.#configSubscribers.set(namespace, list)
    let active = true
    return () => {
      if (!active) return
      active = false
      list.splice(list.indexOf(callback), 1)
      if (!list.length) this.#configSubscribers.delete(namespace)
    }
  }

  async #loop(group: Group, interval: () => number, step: () => Promise<void>, changed?: Wakeup) {
    const signal = group.admission.signal
    while (!signal.aborted) {
      const sleeping = changed ? AbortSignal.any([signal, changed.signal]) : signal
      try { await step() } catch (error) { if (!signal.aborted) this.#error(error) }
      await wait(interval(), sleeping)
    }
  }

  async #registerWorker(status?: 'online' | 'draining') {
    const resolvedStatus = status ?? (this.#draining ? 'draining' : 'online')
    await this.backend.upsertWorker({
      workerId: this.instanceId,
      serviceName: this.serviceName,
      queues: this.#queues,
      jobTypes: [...this.#handlers.keys()].sort(compare),
      concurrency: this.#localLimit,
      metadata: this.#workerMetadata,
      status: resolvedStatus,
      ttlMs: this.#options.leaseMs,
    })
  }

  #ensureWorkers(group: Group) {
    while (this.#spawnedWorkers < this.#localLimit && !group.admission.signal.aborted) {
      const slot = this.#spawnedWorkers++
      group.track(this.#workerLoop(group, slot), this.#error)
    }
  }

  #applyRuntimeConfig(group: Group, workersEnabled: boolean, cfg: JsonObject) {
    const positive = (value: JsonValue | undefined, max: number, fallback: number) =>
      typeof value === 'number' && Number.isInteger(value) && value >= 1 && value <= max ? value : fallback
    this.#localLimit = positive(cfg.local_limit, 4096, this.#options.concurrency)
    this.#draining = cfg.draining === true
    this.#dynPollMs = positive(cfg.poll_interval_ms, 86400000, this.#options.pollIntervalMs)
    const schedMs = positive(cfg.scheduler_interval_ms, this.#options.leaderTtlMs / 3, this.#options.schedulerIntervalMs)
    if (this.#dynSchedMs !== schedMs) {
      this.#dynSchedMs = schedMs
      group.scheduleChanged.notify()
    }
    group.workersChanged.notify()
    if (workersEnabled) this.#ensureWorkers(group)
  }

  async #syncConfigsOnce(group: Group, workersEnabled: boolean, previous: Map<string, string>) {
    const namespaces = [RUNTIME_NAMESPACE]
    for (const ns of this.#configSubscribers.keys()) {
      if (ns !== RUNTIME_NAMESPACE) namespaces.push(ns)
    }
    for (const ns of namespaces) {
      if (group.admission.signal.aborted) return
      try {
        const eff = await this.#effectiveConfig(ns, {}, group.admission.signal)
        if (group.admission.signal.aborted) return
        const snapshot = JSON.stringify(eff)
        if (previous.get(ns) === snapshot) continue
        previous.set(ns, snapshot)
        if (ns === RUNTIME_NAMESPACE) this.#applyRuntimeConfig(group, workersEnabled, eff.config)
        for (const cb of [...this.#configSubscribers.get(ns) ?? []]) {
          if (group.admission.signal.aborted || !this.#configSubscribers.get(ns)?.includes(cb)) continue
          try { await cb(structuredClone(eff)) } catch (error) { this.#error(error) }
        }
      } catch (error) {
        if (!group.admission.signal.aborted) this.#error(error)
      }
    }
  }

  async #workerLoop(group: Group, slot: number) {
    const admission = group.admission.signal, work = group.work.signal
    const wake = localWakeups.get(this.backend)
    let busy = 0
    while (!admission.aborted) {
      const changed = group.workersChanged.signal
      if (this.#draining || slot >= this.#localLimit) {
        busy = 0
        await wait(this.#dynPollMs, AbortSignal.any([admission, changed]))
        continue
      }
      if (this.#inFlight >= this.#localLimit) {
        // A job admitted before a shrink still owns its slot.
        const available = group.slotAvailable ??= new Wakeup()
        await wait(this.#dynPollMs, AbortSignal.any([admission, changed, available.signal]))
        continue
      }
      const hint = wake?.signal
      this.#inFlight++
      let more = false, claim: ClaimedJob | undefined
      try {
        claim = await this.#claim(undefined, this.#acceptedJobTypes(), admission)
        if (claim) {
          await this.#execute(claim, work)
          more = true
        }
      } catch (error) {
        // Stopping admission leaves accepted work active until the drain deadline.
        // Even after cancellation, a lost reply or stale proof needs reconciliation.
        const cancelled = claim ? work.aborted : admission.aborted
        if (!cancelled || (error instanceof JobLoomError &&
          (error.code === 'outcome_unknown' || error.code === 'fencing_mismatch'))) this.#error(error)
      } finally {
        this.#inFlight--
        group.slotAvailable?.notify()
        group.slotAvailable = undefined
      }
      // Yield periodically even when a memory queue is always ready.
      if (more && ++busy < 32) continue
      busy = 0
      const sleeping = AbortSignal.any(hint ? [admission, changed, hint] : [admission, changed])
      await wait(more ? 0 : this.#dynPollMs, sleeping)
    }
  }

  async #serve(group: Group, signal?: AbortSignal, onStarted?: () => Awaitable<void>) {
    const stop = () => group.admission.abort()
    signal?.addEventListener('abort', stop, { once: true })
    if (signal?.aborted) stop()
    const { concurrency, schedulerOnly, leaseMs, rescueIntervalMs, shutdownTimeoutMs } = this.#options
    const admission = group.admission.signal, work = group.work.signal
    try {
      await this.#scheduler.preflight(admission)
    } catch (error) {
      signal?.removeEventListener('abort', stop)
      this.#group = undefined
      if (admission.aborted) return
      throw error
    }
    this.#localLimit = concurrency
    this.#inFlight = 0
    this.#draining = false
    this.#dynPollMs = this.#options.pollIntervalMs
    this.#dynSchedMs = this.#options.schedulerIntervalMs
    this.#spawnedWorkers = 0
    const workersEnabled = !schedulerOnly && this.#handlers.size > 0
    if (!admission.aborted && typeof (this.backend as Partial<ConfigStore>).getConfig === 'function') {
      const previous = new Map<string, string>()
      const hints = this.backend.mode === 'postgres' ? localWakeups.get(this.backend) : undefined
      let hint = hints?.signal
      await this.#syncConfigsOnce(group, false, previous)
      const watchPeriod = Math.max(50, Math.min(Math.floor(leaseMs / 3), 5000))
      group.track((async () => {
        while (!admission.aborted) {
          await wait(watchPeriod, hint ? AbortSignal.any([admission, hint]) : admission)
          hint = hints?.signal
          if (!admission.aborted) await this.#syncConfigsOnce(group, workersEnabled, previous)
        }
      })(), this.#error)
    }
    let registered = false
    if (!admission.aborted) {
      try {
        await this.#registerWorker()
        registered = true
      } catch (error) {
        if (!admission.aborted && this.backend.mode !== 'redis_memory_fallback') this.#error(error)
      }
    }
    const heartbeatPeriod = Math.max(1, Math.floor(leaseMs / 3))
    const presence = group.track((async () => {
      while (!admission.aborted) {
        await wait(heartbeatPeriod, admission)
        if (admission.aborted) break
        try {
          const liveStatus = this.#draining ? 'draining' : 'online'
          if (!registered) {
            await this.#registerWorker(liveStatus)
            registered = true
          } else {
            try {
              await this.backend.heartbeatWorker({
                workerId: this.instanceId, status: liveStatus, ttlMs: leaseMs, concurrency: this.#localLimit,
              })
            } catch (error) {
              if (!admission.aborted && error instanceof JobLoomError && error.code === 'not_found') {
                await this.#registerWorker(liveStatus)
              } else throw error
            }
          }
        } catch (error) {
          if (!admission.aborted && this.backend.mode !== 'redis_memory_fallback') this.#error(error)
        }
      }
    })())
    if (workersEnabled) this.#ensureWorkers(group)
    this.#scheduler.resetSweep()
    const stopRenewal = this.#scheduler.keepAlive(admission, () => this.#dynSchedMs)
    group.track(this.#loop(group, () => this.#dynSchedMs, async () => {
      await this.#scheduler.tick(admission, work, task => group.track(task, this.#error), group.scan)
    }, group.scheduleChanged).finally(async () => {
      await stopRenewal()
      await this.#scheduler.release()
    }))
    group.track(this.#loop(group, () => rescueIntervalMs, () => this.#rescue(admission)))
    if (this.#maintenance) group.track(this.#maintain(group, this.#maintenance), this.#error)
    // A host notification must never delay shutdown or break the runtime.
    if (onStarted) void Promise.resolve().then(() => {
      if (!admission.aborted) return onStarted()
    }).catch(this.#error)
    if (!admission.aborted) await new Promise<void>(resolve => {
      admission.addEventListener('abort', () => resolve(), { once: true })
    })
    signal?.removeEventListener('abort', stop)
    // Serialize presence writes, but let the handler grace clock run even
    // while a heartbeat is blocked. Always join it before deregistering.
    const draining = presence.then(async () => {
      if (registered) await this.backend.heartbeatWorker({ workerId: this.instanceId, status: 'draining', ttlMs: leaseMs })
    }).catch(() => { /* best-effort status transition during shutdown */ })
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
      const timedOut = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new JobLoomError('backend_unavailable')), shutdownTimeoutMs)
      })
      await Promise.race([group.drain(), timedOut])
    } finally {
      clearTimeout(timer)
      group.work.abort()
      await draining
      if (registered) {
        try { await this.backend.deregisterWorker(this.instanceId) } catch { /* best-effort deregister */ }
      }
      // Do not let a previous scheduler release the next loop's guard if
      // a slow store call returns after our grace deadline has elapsed.
      if (group.tasks.size) {
        void group.drain().then(() => { if (this.#group === group) this.#group = undefined })
      } else this.#group = undefined
    }
  }

  /** Supervise workers, scheduler and lease recovery until signal or stop().
   * onStarted fires once after preflight and loop launch, not on startup
   * failure or early cancellation. It is not awaited; failures are observed.
   * Keep supervising the returned promise for exit.
   * The host owns cancellation; no process-global signal handlers are installed. */
  async start(signal?: AbortSignal, onStarted?: () => Awaitable<void>): Promise<void> {
    check(!this.backend.readOnly, 'forbidden')
    // Starting a new group must not reset outstanding manual reservations.
    check(!this.#group && !this.#ticking && (!this.#explicitPolicy || !this.#inFlight), 'already_exists')
    const group = this.#group = new Group()
    group.done = this.#serve(group, signal, onStarted)
    return group.done
  }

  /** Stop admission, then wait for callbacks until the configured grace deadline. */
  async stop(): Promise<void> {
    const group = this.#group
    if (group) {
      group.admission.abort()
      return group.done
    }
    this.#ticking?.abort()
    await this.#scheduler.release()
    this.#scheduler.resetSweep()
  }
}
