import type { ConfigScopeType, JobStatus } from '../types.js'
import {
  extractRuntimeGlobalLimit, GLOBAL_SCOPE_ID, normalizeConfigObject, normalizeScope,
  RUNTIME_NAMESPACE, validConfigNamespace, validScopeType, validateConfigSchema, validateConfigWrite, rejectSensitiveConfig,
} from './config.js'
import type {
  Attempt, Backend, BatchEnqueuer, CacheStore, ClaimedJob, ClaimRequest, ConfigEntry, ConfigFilter,
  ConfigSchema, ConfigStore, EnqueueOutcome, EnqueueRequest, Failure, Job, JobFilter, JobOwner,
  DeadJobFilter, GovernanceStore, JsonObject, JsonValue, LeaderGuard, PauseFilter, QueuePause, QueueStats,
  ReplayRequest, ResourceLimit, ResourceLimitInput, Run, RunFilter,
  StorePage, SubmitRunRequest, UpsertConfigInput, Worker, WorkerFilter, WorkerHeartbeat, WorkerRegistration,
} from './domain.js'
import { MemorySchedules } from './memory-schedules.js'
import { MemoryFinishes } from './memory-finishes.js'
import { MemorySteps } from './memory-steps.js'
import { stepIdentity, stepOwner, stepValue } from './steps.js'
import type { StepReader, StepStore } from './steps.js'
import { finishHistory } from './dispatch.js'
import type { DispatchStore, ScheduleDelivery, StoredTarget } from './dispatch.js'
import {
  deadFilter, death, executionDeadline, expired, lostAttempt, pauseFilter, replay, validateProof, validStart,
} from './governance.js'
import { Heap, ReadyQueues } from './ready.js'
import { memberBudget, removable, removableGroup, retention, TerminalIndex } from './retention.js'
import type { CleanupReport, RetentionPolicy, RetentionStore } from './retention.js'
import { applyRunTransition } from './run-state.js'
import {
  check, compare, deadline, instant, integer, jobsFilter, json, newId, normalizeClaim, normalizeEnqueue,
  normalizeResourceLimit, normalizeRun, normalizeWorkerHeartbeat, normalizeWorkerUpsert, optional, paginate,
  runsFilter, text, TOKEN_MAX, workersFilter,
} from './validation.js'
import type { Input } from './validation.js'

export interface MemoryOptions {
  /** Test clock only. Return milliseconds without calling the backend. */
  clock?: () => number
  /** Bound finished schedule history per definition, not live leases. */
  historyLimit?: number
}

const scoped = (queue: string, key: string) => queue + '\0' + key

/** Isolated volatile store. Each transition is one synchronous event-loop
 * turn: no awaits, handlers or observers between preflight and publication. */
export class MemoryBackend extends MemorySchedules implements Backend, CacheStore, BatchEnqueuer, RetentionStore,
  ConfigStore, GovernanceStore, DispatchStore, StepReader, StepStore {
  readonly mode = 'memory' as const
  readonly dispatchNamespace = newId('memory')
  readonly degraded = false
  readonly governanceEnabled = true
  readonly supportsRunFinish = true
  readonly cache: CacheStore = this
  readonly #values = new Map<string, { value: JsonValue; expiresAt?: number }>()
  readonly #jobs = new Map<string, Job>()
  readonly #queueRunning = new Map<string, number>()
  readonly #attempts = new Map<string, Attempt[]>()
  readonly #steps = new MemorySteps()
  readonly #receipts = new Map<string, Job>()
  readonly #active = new Map<string, Job>()
  readonly #runs = new Map<string, Run>()
  readonly #finishes = new Map<string, MemoryFinishes>()
  readonly #members = new Map<string, Job[]>()
  readonly #ready = new ReadyQueues()
  readonly #pauses = new Map<string, QueuePause>()
  readonly #expiry = new Heap<Job>((a, b) => a.expiresAt! < b.expiresAt! ||
    (a.expiresAt === b.expiresAt && compare(a.id, b.id) < 0))
  readonly #leases = new Heap<Job>((a, b) => a.lockedUntil! < b.lockedUntil! ||
    (a.lockedUntil === b.lockedUntil && compare(a.id, b.id) < 0))
  readonly #presence = new Heap<Worker>((a, b) => a.expiresAt < b.expiresAt ||
    (a.expiresAt === b.expiresAt && compare(a.workerId, b.workerId) < 0))
  readonly #finishedJobs = new TerminalIndex<Job>()
  readonly #finishedRuns = new TerminalIndex<Run>()
  readonly #workers = new Map<string, Worker>()
  readonly #resourceLimits = new Map<string, ResourceLimit>()
  readonly #concRunning = new Map<string, number>()
  readonly #configs = new Map<string, ConfigEntry>()
  readonly #configSchemas = new Map<string, ConfigSchema>()

  constructor(options: MemoryOptions = {}) {
    super(options.clock ?? Date.now, integer(options.historyLimit ?? 100, 1, 1000))
  }

  #job(id: string): Job {
    const job = this.#jobs.get(id)
    check(job, 'not_found')
    return job
  }

  #run(id: string): Run {
    const run = this.#runs.get(id)
    check(run, 'not_found')
    return run
  }

  #insert(input: Input, now: number, runId?: string, id = newId('job')): Job {
    const { disposable: _, ...fields } = input
    const j: Job = {
      ...fields, id, status: 'pending', attempts: 0, fencingToken: '0',
      runId, runAt: input.runAt ?? now, createdAt: now, updatedAt: now,
    }
    this.#jobs.set(j.id, j)
    this.#attempts.set(j.id, [])
    if (j.dedupKey) this.#active.set(scoped(j.queue, j.dedupKey), j)
    if (j.submissionId) this.#receipts.set(scoped(j.queue, j.submissionId), j)
    if (runId) this.#members.get(runId)!.push(j)
    if (j.expiresAt !== undefined) this.#expiry.add(j)
    this.#ready.push(j, now)
    return j
  }

  protected jobStatus(id: string) { return this.#jobs.get(id)?.status ?? null }

  #targetJob(t: StoredTarget, now: number, payload = t.payload_json, id?: string) {
    const input = normalizeEnqueue({
      queue: t.queue, jobType: t.job_type, concurrencyKey: t.concurrency_key, dedupKey: t.dedup_key,
    })
    input.payload = JSON.parse(payload)
    return this.#insert(input, now, undefined, id)
  }

  protected admitDelivery(target: StoredTarget, now: number): Pick<ScheduleDelivery, 'jobId' | 'outcome'> {
    const bound = target.dedup_key && this.#active.get(scoped(target.queue, target.dedup_key))
    if (bound) {
      check(!bound.runId && bound.jobType === target.job_type && !expired(bound, now), 'already_exists')
      return { jobId: bound.id, outcome: 'deduplicated' }
    }
    return { jobId: this.#targetJob(target, now).id, outcome: 'enqueued' }
  }

  async enqueue(request: EnqueueRequest): Promise<EnqueueOutcome> {
    const r = normalizeEnqueue(request), now = this.time()
    const receipt = r.submissionId && this.#receipts.get(scoped(r.queue, r.submissionId))
    if (receipt) return { job: structuredClone(receipt), deduplicated: true, priorityBumped: false }
    validStart(r, now)
    const active = r.dedupKey && this.#active.get(scoped(r.queue, r.dedupKey))
    if (!active) return { job: structuredClone(this.#insert(r, now)), deduplicated: false, priorityBumped: false }
    check(!r.submissionId, 'already_exists')
    const priorityBumped = active.status !== 'running' && !expired(active, now) && r.priority > active.priority
    if (priorityBumped) {
      this.#ready.remove(active)
      active.priority = r.priority
      if (active.status === 'pending') active.runAt = Math.min(active.runAt, r.runAt ?? now)
      active.updatedAt = now
      this.#ready.push(active, now)
    }
    return { job: structuredClone(active), deduplicated: true, priorityBumped }
  }

  #preflight(inputs: Input[]) {
    const active = new Set<string>(), receipts = new Set<string>()
    for (const item of inputs) {
      if (item.dedupKey) {
        const key = scoped(item.queue, item.dedupKey)
        check(!active.has(key) && !this.#active.has(key), 'already_exists')
        active.add(key)
      }
      if (item.submissionId) {
        const id = scoped(item.queue, item.submissionId)
        check(!receipts.has(id) && !this.#receipts.has(id), 'already_exists')
        receipts.add(id)
      }
    }
  }

  async enqueueBatch(items: readonly EnqueueRequest[]) {
    check(Array.isArray(items) && items.length > 0)
    const inputs = Array.from(items, normalizeEnqueue), now = this.time()
    for (const input of inputs) validStart(input, now)
    this.#preflight(inputs)
    return structuredClone(inputs.map(input => this.#insert(input, now)))
  }

  // Update exactly one set of counters and release the active key and slot
  // in the same transition as the Attempt. Manual replay may reopen a Run.
  #transition(job: Job, state: JobStatus, now: number) {
    const previous = job.status
    job.status = state
    job.updatedAt = now
    const delta = Number(state === 'running') - Number(previous === 'running')
    if (delta) {
      const change = (counts: Map<string, number>, key: string) => {
        const next = (counts.get(key) ?? 0) + delta
        if (next) counts.set(key, next)
        else counts.delete(key)
      }
      change(this.#queueRunning, job.queue)
      if (job.concurrencyKey) change(this.#concRunning, job.concurrencyKey)
    }
    if (previous === 'pending' || previous === 'retry_wait') this.#expiry.remove(job)
    if (state === 'pending' || state === 'retry_wait') {
      this.#ready.push(job, now)
      if (job.expiresAt !== undefined) this.#expiry.add(job)
    } else if (state !== 'running') {
      job.finishedAt = now
      if (!job.runId) this.#finishedJobs.add(job)
      if (job.dedupKey) this.#active.delete(scoped(job.queue, job.dedupKey))
    }
    if (!job.runId) return
    const run = this.#run(job.runId), wasTerminal = run.finishedAt !== undefined
    applyRunTransition(run, previous, state, now)
    run.updatedAt = now
    if (run.finishedAt === undefined) this.#finishedRuns.delete(run)
    else {
      this.#finishedRuns.add(run)
      const history = this.#finishes.get(run.id)
      if (!wasTerminal && history) {
        const { id, payload } = history.seal(run)
        if (id) this.#targetJob(history.target, now, payload, id)
      }
    }
  }

  async claim(request: ClaimRequest): Promise<ClaimedJob[]> {
    const r = normalizeClaim(request), now = this.time(), until = deadline(now, r.leaseMs)
    const limit = this.#clampGlobalLimit(r.queue, r.limit)
    if (limit <= 0 || this.#pauses.has(r.queue)) return []
    const { chosen: rows, keyNext } = this.#ready.take(
      r.queue, limit, r.acceptedJobTypes, now, this.#runs, this.#resourceLimits, this.#concRunning,
      type => this.#pauses.has(scoped(r.queue, type)),
    )
    const out = rows.map(job => {
      const token = (BigInt(job.fencingToken) + 1n).toString()
      const attempt: Attempt = {
        id: newId('att'), workerId: r.workerId, jobId: job.id, fencingToken: token,
        attemptNo: token, status: 'running', startedAt: now,
        executionDeadline: executionDeadline(job, now),
      }
      job.attempts++
      job.fencingToken = token
      job.startedAt ??= now
      job.activeAttemptId = attempt.id
      job.lockedBy = r.workerId
      job.lockedUntil = Math.min(until, attempt.executionDeadline ?? Infinity)
      job.phase = undefined
      this.#attempts.get(job.id)!.push(attempt)
      this.#leases.add(job)
      this.#transition(job, 'running', now)
      const owner = { jobId: job.id, attemptId: attempt.id, fencingToken: token }
      return structuredClone({ job, attempt, owner })
    })
    for (const [ck, nextAt] of keyNext) {
      const rl = this.#resourceLimits.get(ck)
      if (rl) {
        rl.nextAllowedAt = nextAt
        rl.updatedAt = now
      }
    }
    return out
  }

  #latest(j: Job) { return this.#attempts.get(j.id)!.at(-1)! }

  #owned(o: JobOwner, now: number) {
    const j = this.#job(o.jobId)
    check(j.status === 'running' && j.activeAttemptId === o.attemptId && j.fencingToken === o.fencingToken &&
      j.lockedUntil! > now, 'fencing_mismatch')
    return j
  }

  #stepProof(owner: JobOwner) {
    const proof = stepOwner(owner), now = this.time()
    const job = this.#owned(proof, now), attempt = this.#latest(job)
    check(attempt && attempt.id === proof.attemptId && attempt.jobId === job.id &&
      attempt.status === 'running' && attempt.fencingToken === proof.fencingToken &&
      (attempt.executionDeadline === undefined || attempt.executionDeadline > now), 'fencing_mismatch')
    return { id: job.id, attempt: attempt.attemptNo, now }
  }

  /** Authenticate even a miss; record reuse only once per later Attempt. */
  async loadStep(owner: JobOwner, key: string) {
    stepIdentity(key)
    const { id, attempt, now } = this.#stepProof(owner)
    return this.#steps.load(id, attempt, key, now)
  }

  /** Save the validated bytes without changing the owner's lease or retry count. */
  async commitStep(owner: JobOwner, key: string, resultJson: string, label?: string) {
    stepIdentity(key, label)
    const { sizeBytes } = stepValue(resultJson)
    const { id, attempt, now } = this.#stepProof(owner)
    this.#steps.commit(id, attempt, key, now, resultJson, sizeBytes, label)
  }

  /** Return a detached snapshot without exposing the private archive. */
  async listJobSteps(jobId: string) {
    text(jobId)
    return { jobId, present: this.#jobs.has(jobId), steps: this.#steps.list(jobId) }
  }

  async heartbeat(owner: JobOwner, leaseMs?: number, phase?: string) {
    const now = this.time(), j = this.#owned(owner, now)
    const label = optional(phase)
    const until = Math.min(Math.max(j.lockedUntil!, deadline(now, leaseMs)), this.#latest(j).executionDeadline ?? Infinity)
    this.#leases.remove(j)
    j.lockedUntil = until
    this.#leases.add(j)
    if (label) j.phase = this.#latest(j).phase = label
    j.updatedAt = now
  }

  #finish(j: Job, status: JobStatus, outcome: Attempt['status'], now: number) {
    const a = this.#latest(j)
    a.finishedAt = now
    a.status = outcome
    this.#leases.remove(j)
    j.activeAttemptId = j.lockedBy = undefined
    j.lockedUntil = undefined
    this.#transition(j, status, now)
  }

  async complete(owner: JobOwner, result?: JsonValue) {
    const value = result === undefined ? undefined : json(result)
    const now = this.time(), j = this.#owned(owner, now)
    j.result = this.#latest(j).result = value
    this.#finish(j, 'completed', 'completed', now)
    return structuredClone(j)
  }

  #failure(j: Job, f: Failure, now: number, lost = false) {
    const a = this.#latest(j)
    j.lastErrorCode = a.errorCode = f.code
    j.lastErrorMessage = a.errorMessage = f.message
    const retry = f.retryAt !== undefined && j.attempts < j.maxAttempts
    if (retry && expired(j, now)) {
      j.lastErrorCode = 'job_expired'
      j.lastErrorMessage = undefined
      return this.#finish(j, 'cancelled', lost ? 'lost' : 'failed', now)
    }
    if (retry) j.runAt = f.retryAt!
    this.#finish(j, retry ? 'retry_wait' : 'dead', lost ? 'lost' : retry ? 'retry' : 'failed', now)
  }

  async failOrRetry(owner: JobOwner, failure: Failure) {
    check(failure && typeof failure.message === 'string' && failure.message.length > 0)
    const code = optional(failure.code)
    const retryAt = failure.retryAt === undefined ? undefined : instant(failure.retryAt)
    const now = this.time(), j = this.#owned(owner, now)
    this.#failure(j, { code, retryAt, message: failure.message }, now)
    return structuredClone(j)
  }

  async rescueExpiredLeases() {
    const ids: string[] = [], now = this.time()
    while (ids.length < 256 && this.#leases.head && this.#leases.head.lockedUntil! <= now) {
      const job = this.#leases.head
      this.#failure(job, lostAttempt(job, this.#latest(job).executionDeadline, now), now, true)
      ids.push(job.id)
    }
    return ids.sort(compare)
  }

  /** Settle waiting Jobs in expiry order, even inside a paused Run. */
  async expireJobs(limit = 16) {
    integer(limit, 1, 64)
    const now = this.time()
    let count = 0
    while (count < limit && this.#expiry.head && expired(this.#expiry.head, now)) {
      const job = this.#expiry.head
      this.#ready.remove(job)
      job.lastErrorCode = 'job_expired'
      job.lastErrorMessage = undefined
      this.#transition(job, 'cancelled', now)
      count++
    }
    return count
  }

  /** Replay only confirmed standalone deaths. */
  replayDeadJobs(request: ReplayRequest) {
    return replay(request, target => this.#retry(target.id, target.fencingToken))
  }

  retryDeadJob(id: string) { return this.#retry(id) }

  async #retry(id: string, expected?: string) {
    const now = this.time(), j = this.#job(id)
    check(!expired(j, now) && (expected === undefined || (!j.runId && j.fencingToken === expected)), 'invalid_state_transition')
    check(j.status === 'dead' && (!j.runId || this.#run(j.runId).controlStatus !== 'cancelled'), 'invalid_state_transition')
    if (j.runId) check(BigInt(this.#run(j.runId).terminalGeneration ?? '0') < TOKEN_MAX, 'invalid_state_transition')
    if (j.dedupKey) {
      const key = scoped(j.queue, j.dedupKey)
      check(!this.#active.has(key), 'already_exists')
      this.#active.set(key, j)
    }
    j.attempts = 0
    this.#finishedJobs.delete(j)
    j.runAt = now
    j.finishedAt = undefined
    j.phase = j.lastErrorCode = j.lastErrorMessage = undefined
    this.#transition(j, 'pending', now)
    return structuredClone(j)
  }

  #cancel(j: Job, now: number) {
    const previous = BigInt(j.fencingToken)
    if (previous < TOKEN_MAX) j.fencingToken = (previous + 1n).toString()
    if (j.status === 'running') this.#finish(j, 'cancelled', 'lost', now)
    else {
      this.#ready.remove(j)
      this.#transition(j, 'cancelled', now)
    }
  }

  async cancelJob(id: string) {
    const now = this.time(), job = this.#job(id)
    check(job.finishedAt === undefined, 'invalid_state_transition')
    this.#cancel(job, now)
    return structuredClone(job)
  }

  async getJob(id: string) { return structuredClone(this.#job(id)) }

  /** Observe only the active owner of this queue's dedup key. */
  async getJobByDedupKey(queue: string, dedupKey: string) {
    return structuredClone(this.#active.get(scoped(text(queue), text(dedupKey))))
  }

  /** Compare the original binding and revoke it without yielding. */
  async cancelByDedupKey(queue: string, dedupKey: string, id: string, token: string) {
    validateProof(id, token)
    const job = this.#active.get(scoped(text(queue), text(dedupKey)))
    check(job, 'not_found')
    check(job.id === id && job.fencingToken === token && job.finishedAt === undefined, 'invalid_state_transition')
    this.#cancel(job, this.time())
    return structuredClone(job)
  }

  /** Page retained standalone deaths, filtering before the cursor and limit. */
  async previewDeadJobs(filter: DeadJobFilter = {}) {
    const f = deadFilter(filter)
    const dead = [...this.#finishedJobs].filter(j => j.status === 'dead' &&
      (!f.queue || j.queue === f.queue) && (!f.jobType || j.jobType === f.jobType) &&
      (!f.errorCode || j.lastErrorCode === f.errorCode) && j.finishedAt! >= (f.finishedFrom ?? 0) &&
      j.finishedAt! < (f.finishedBefore ?? Infinity))
    return paginate(dead.map(death), f, j => j.finishedAt)
  }

  #pause(queue: string, paused: boolean, jobType?: string) {
    const key = jobType === undefined ? text(queue) : scoped(text(queue), text(jobType))
    if (!paused) this.#pauses.delete(key)
    else if (!this.#pauses.has(key)) {
      this.#pauses.set(key, { id: newId('pause'), queue, jobType, pausedAt: this.time() })
    }
    return jobType === undefined ? { queue, paused } : { queue, jobType, paused }
  }

  /** Stop new reservations in the queue. */
  async pauseQueue(queue: string) { return this.#pause(queue, true) }
  /** Remove only the queue-wide pause. */
  async resumeQueue(queue: string) { return this.#pause(queue, false) }
  /** Pause this queue-local type. */
  async pauseJobType(queue: string, jobType: string) { return this.#pause(queue, true, text(jobType)) }
  /** Remove only this queue-local type pause. */
  async resumeJobType(queue: string, jobType: string) { return this.#pause(queue, false, text(jobType)) }

  /** Inspect active scopes, including empty queues. */
  async listQueuePauses(filter: PauseFilter = {}) {
    const f = pauseFilter(filter)
    return paginate([...this.#pauses.values()].filter(p => !f.queue || p.queue === f.queue), f, p => p.pausedAt)
  }

  async listJobs(filter: JobFilter = {}) {
    const f = jobsFilter(filter)
    return paginate([...this.#jobs.values()].filter(j =>
      (!f.queue || j.queue === f.queue) && (!f.jobType || j.jobType === f.jobType) &&
      (!f.runId || j.runId === f.runId) && (!f.status || j.status === f.status)), f, j => j.createdAt)
  }

  async listAttempts(id: string, p: StorePage = {}) {
    this.#job(id)
    return paginate(this.#attempts.get(id)!, p, attempt => attempt.startedAt)
  }

  async queueStats() {
    const stats = new Map<string, QueueStats>()
    for (const { queue, status } of this.#jobs.values()) {
      let row = stats.get(queue)
      if (!row) {
        row = { queue, pending: 0, running: 0, retry_wait: 0, completed: 0, dead: 0, cancelled: 0 }
        stats.set(queue, row)
      }
      row[status]++
    }
    return [...stats.values()].sort((a, b) => compare(a.queue, b.queue))
  }

  #createRun(input: ReturnType<typeof normalizeRun>, now: number, parentRunId?: string,
    rerunKind?: Run['rerunKind'], rerunReason?: string): Run {
    for (const item of input.items) validStart(item, now, parentRunId !== undefined)
    this.#preflight(input.items)
    const run: Run = {
      id: newId('run'), taskType: input.taskType, queue: input.queue, metadata: input.metadata,
      runConcurrency: input.runConcurrency, parentRunId, rerunKind, rerunReason,
      status: 'pending', controlStatus: 'active', totalItems: input.items.length,
      runningItems: 0, completedItems: 0, failedItems: 0, cancelledItems: 0, createdAt: now, updatedAt: now,
    }
    if (input.onFinish) {
      run.terminalGeneration = '0'
      this.#finishes.set(run.id, new MemoryFinishes(input.onFinish))
    }
    this.#runs.set(run.id, run)
    this.#members.set(run.id, [])
    for (const job of input.items) this.#insert(job, now, run.id)
    return structuredClone(run)
  }

  async submitRun(request: SubmitRunRequest) {
    return this.#createRun(normalizeRun(request), this.time())
  }

  async getRun(id: string) { return structuredClone(this.#run(id)) }

  /** Frozen snapshots outlive replay and do not own their independent Jobs. */
  async listRunFinishes(id: string) {
    this.#run(id)
    const history = this.#finishes.get(id)
    return finishHistory((history?.rows ?? []).map(row => row.jobId
      ? { ...row, jobStatus: this.jobStatus(row.jobId) } : { ...row }))
  }

  async listRuns(filter: RunFilter = {}) {
    const f = runsFilter(filter)
    return paginate([...this.#runs.values()].filter(r => !f.status || f.status === r.status), f, r => r.createdAt)
  }

  #control(id: string, state: Run['controlStatus']) {
    const now = this.time(), run = this.#run(id)
    check(run.finishedAt === undefined && state !== run.controlStatus, 'invalid_state_transition')
    run.controlStatus = state
    run.updatedAt = now
    if (state === 'cancelled') {
      for (const job of this.#members.get(id)!) if (job.finishedAt === undefined) this.#cancel(job, now)
    }
    return structuredClone(run)
  }

  async pauseRun(id: string) { return this.#control(id, 'paused') }
  async resumeRun(id: string) { return this.#control(id, 'active') }
  async cancelRun(id: string) { return this.#control(id, 'cancelled') }

  #copy(id: string, kind: Run['rerunKind'], reason?: string) {
    const now = this.time(), source = this.#run(id)
    const items = this.#members.get(id)!.filter(j => kind === 'clone' || j.status === 'dead')
    const fresh = normalizeRun({
      taskType: source.taskType, queue: source.queue, metadata: source.metadata, items,
      runConcurrency: source.runConcurrency, maxAttempts: items[0]?.maxAttempts,
    })
    return this.#createRun(fresh, now, id, kind, optional(reason))
  }

  async rerunFailed(id: string, reason?: string) { return this.#copy(id, 'failed', reason) }
  async cloneRun(id: string, reason?: string) { return this.#copy(id, 'clone', reason) }

  #forget(j: Job) {
    this.#jobs.delete(j.id)
    this.#attempts.delete(j.id)
    this.#steps.remove(j.id)
    this.#finishedJobs.delete(j)
    // The active dedup index may already point to a newer Job.
    if (j.submissionId) {
      const key = scoped(j.queue, j.submissionId)
      if (this.#receipts.get(key) === j) this.#receipts.delete(key)
    }
  }

  /** One synchronous pass. Never remove an individual Run member. */
  async cleanup(policy: RetentionPolicy = {}, guard?: LeaderGuard): Promise<CleanupReport> {
    const plan = retention(policy), now = this.time()
    this.checkMaintenance(guard, now)
    const report = { jobs: 0, runs: 0, scheduleRuns: 0, workers: 0 }
    if (plan.workersMs) {
      for (let i = 0; i < plan.limit; i++) {
        const w = this.#presence.head
        if (!w || w.expiresAt > now - plan.workersMs) break
        this.#presence.remove(w)
        if (this.#workers.get(w.workerId) === w && w.lastHeartbeatAt <= w.expiresAt) {
          this.#workers.delete(w.workerId)
          report.workers++
        }
      }
    }
    if (plan.jobsMs || plan.deadMs) {
      for (const job of this.#finishedJobs.page()) {
        if (!removable(job, now, plan)) continue
        this.#forget(job)
        if (++report.jobs === plan.limit) break
      }
    }
    if (plan.jobsMs) {
      let budget = memberBudget
      for (const run of this.#finishedRuns.page()) {
        const jobs = this.#members.get(run.id)!
        if (jobs.length > budget || !removableGroup(run, jobs, now, plan)) continue
        for (const job of jobs) this.#forget(job)
        this.#members.delete(run.id)
        this.#runs.delete(run.id)
        this.#finishes.delete(run.id)
        this.#finishedRuns.delete(run)
        report.jobs += jobs.length
        budget -= jobs.length
        if (++report.runs === plan.limit || !budget) break
      }
    }
    report.scheduleRuns = this.pruneHistory(now, plan)
    return report
  }

  async cacheGet(key: string) {
    const entry = this.#values.get(text(key))
    if (entry?.expiresAt !== undefined && entry.expiresAt <= this.time()) {
      this.#values.delete(key)
      return undefined
    }
    return structuredClone(entry?.value)
  }

  async cacheSet(key: string, value: JsonValue, expiresAt?: number) {
    const snapshot = json(value)
    text(key)
    if (expiresAt !== undefined && instant(expiresAt) <= this.time()) this.#values.delete(key)
    else this.#values.set(key, { value: snapshot, expiresAt })
  }

  async upsertWorker(registration: WorkerRegistration): Promise<Worker> {
    const r = normalizeWorkerUpsert(registration), now = this.time()
    const prev = this.#workers.get(r.workerId)
    const w: Worker = {
      workerId: r.workerId,
      serviceName: r.serviceName,
      queues: r.queues,
      jobTypes: r.jobTypes,
      concurrency: r.concurrency,
      metadata: r.metadata,
      status: r.status,
      startedAt: prev?.startedAt ?? now,
      lastHeartbeatAt: now,
      expiresAt: r.status === 'offline' ? now : deadline(now, r.ttlMs),
      updatedAt: now,
    }
    if (prev) this.#presence.remove(prev)
    this.#workers.set(w.workerId, w)
    this.#presence.add(w)
    return structuredClone(w)
  }

  async heartbeatWorker(heartbeat: WorkerHeartbeat): Promise<Worker> {
    const r = normalizeWorkerHeartbeat(heartbeat), now = this.time()
    const w = this.#workers.get(r.workerId)
    check(w, 'not_found')
    const status = r.status ?? w.status
    const until = status === 'offline' ? now : deadline(now, r.ttlMs)
    this.#presence.remove(w)
    w.status = status
    if (r.queues !== undefined) w.queues = r.queues
    if (r.jobTypes !== undefined) w.jobTypes = r.jobTypes
    if (r.concurrency !== undefined) w.concurrency = r.concurrency
    if (r.hasMetadata) w.metadata = r.metadata
    w.lastHeartbeatAt = now
    w.expiresAt = until
    w.updatedAt = now
    this.#presence.add(w)
    return structuredClone(w)
  }

  async deregisterWorker(workerId: string): Promise<boolean> {
    const id = text(workerId), now = this.time()
    const w = this.#workers.get(id)
    if (!w) return false
    this.#presence.remove(w)
    w.status = 'offline'
    w.expiresAt = now
    w.updatedAt = now
    this.#presence.add(w)
    return true
  }

  async listWorkers(filter: WorkerFilter = {}): Promise<Worker[]> {
    const f = workersFilter(filter), now = this.time()
    const out: Worker[] = []
    for (const raw of this.#workers.values()) {
      const w = structuredClone(raw)
      if (w.status !== 'offline' && w.expiresAt <= now) w.status = 'offline'
      if ((!f.status || w.status === f.status) &&
          (!f.queue || w.queues.includes(f.queue)) &&
          (!f.jobType || w.jobTypes.includes(f.jobType))) {
        out.push(w)
      }
    }
    return out.sort((a, b) => compare(a.workerId, b.workerId))
  }

  async setResourceLimit(limit: ResourceLimitInput): Promise<ResourceLimit> {
    const r = normalizeResourceLimit(limit), now = this.time()
    const prev = this.#resourceLimits.get(r.resourceKey)
    const entry: ResourceLimit = {
      resourceKey: r.resourceKey,
      maxConcurrency: r.maxConcurrency,
      minIntervalMs: r.minIntervalMs,
      nextAllowedAt: r.minIntervalMs ? prev?.nextAllowedAt : undefined,
      cooldownUntil: prev?.cooldownUntil,
      updatedAt: now,
    }
    this.#resourceLimits.set(entry.resourceKey, entry)
    return structuredClone(entry)
  }

  async deleteResourceLimit(resourceKey: string): Promise<boolean> {
    const entry = this.#resourceLimits.get(text(resourceKey))
    check((entry?.cooldownUntil ?? 0) <= this.time(), 'invalid_state_transition')
    return this.#resourceLimits.delete(resourceKey)
  }

  /** Extend, never shorten, an explicit resource cooldown. */
  async cooldownResource(resourceKey: string, delayMs: number) {
    const now = this.time(), until = deadline(now, integer(delayMs, 1, 86400000))
    const entry = this.#resourceLimits.get(text(resourceKey))
    check(entry, 'not_found')
    entry.updatedAt = now
    return entry.cooldownUntil = Math.max(until, entry.cooldownUntil ?? 0)
  }

  async getResourceLimit(resourceKey: string): Promise<ResourceLimit | undefined> {
    const entry = this.#resourceLimits.get(text(resourceKey))
    return entry ? structuredClone(entry) : undefined
  }

  async listResourceLimits(): Promise<ResourceLimit[]> {
    return structuredClone([...this.#resourceLimits.values()].sort((a, b) => compare(a.resourceKey, b.resourceKey)))
  }

  #configKey(namespace: string, scopeType: ConfigScopeType, scopeId: string) {
    return `${namespace}\0${scopeType}\0${scopeId}`
  }

  #clampGlobalLimit(queue: string, limit: number): number {
    const qRow = this.#configs.get(this.#configKey(RUNTIME_NAMESPACE, 'queue', queue))
    const qCap = qRow ? extractRuntimeGlobalLimit(qRow.config) : undefined
    if (qCap !== undefined) {
      const rem = qCap - (this.#queueRunning.get(queue) ?? 0)
      if (rem <= 0) return 0
      limit = Math.min(limit, rem)
    }
    const gRow = this.#configs.get(this.#configKey(RUNTIME_NAMESPACE, 'global', GLOBAL_SCOPE_ID))
    const gCap = gRow ? extractRuntimeGlobalLimit(gRow.config) : undefined
    if (gCap !== undefined) {
      const rem = gCap - this.#leases.size
      if (rem <= 0) return 0
      limit = Math.min(limit, rem)
    }
    return limit
  }

  async upsertConfig(input: UpsertConfigInput): Promise<ConfigEntry> {
    const { scopeType, scopeId, namespace } = normalizeScope(input.scopeType, input.scopeId, input.namespace)
    const updatedBy = optional(input.updatedBy)
    const canonical = normalizeConfigObject(input.config)
    const schema = this.#configSchemas.get(namespace)
    validateConfigWrite({ scopeType, scopeId, namespace }, canonical, schema, input.expectedRevision, input.updatedBy)
    const key = this.#configKey(namespace, scopeType, scopeId)
    const prev = this.#configs.get(key)
    const cur = prev?.revision ?? 0
    if (input.expectedRevision !== undefined) check(cur === input.expectedRevision, 'invalid_state_transition')
    const entry: ConfigEntry = {
      scopeType, scopeId, namespace, config: canonical, revision: cur + 1, updatedBy, updatedAt: this.time(),
    }
    this.#configs.set(key, entry)
    return structuredClone(entry)
  }

  async deleteConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<boolean> {
    const s = normalizeScope(scopeType, scopeId, namespace)
    return this.#configs.delete(this.#configKey(s.namespace, s.scopeType, s.scopeId))
  }

  async getConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<ConfigEntry | undefined> {
    const s = normalizeScope(scopeType, scopeId, namespace)
    const entry = this.#configs.get(this.#configKey(s.namespace, s.scopeType, s.scopeId))
    return entry ? structuredClone(entry) : undefined
  }

  async listConfigs(filter: ConfigFilter = {}): Promise<ConfigEntry[]> {
    if (filter.namespace !== undefined) check(validConfigNamespace(filter.namespace))
    if (filter.scopeType !== undefined) check(validScopeType(filter.scopeType))
    if (filter.scopeId !== undefined) text(filter.scopeId)
    const out: ConfigEntry[] = []
    for (const entry of this.#configs.values()) {
      if (filter.namespace !== undefined && entry.namespace !== filter.namespace) continue
      if (filter.scopeType !== undefined && entry.scopeType !== filter.scopeType) continue
      if (filter.scopeId !== undefined && entry.scopeId !== filter.scopeId) continue
      out.push(structuredClone(entry))
    }
    return out.sort((a, b) =>
      compare(a.namespace, b.namespace) || compare(a.scopeType, b.scopeType) || compare(a.scopeId, b.scopeId),
    )
  }

  async upsertConfigSchema(namespace: string, schema: JsonObject, description?: string): Promise<ConfigSchema> {
    check(validConfigNamespace(namespace) && namespace !== RUNTIME_NAMESPACE)
    rejectSensitiveConfig(description)
    const desc = optional(description)
    const canonical = validateConfigSchema(schema)
    const entry: ConfigSchema = { namespace, schema: canonical, description: desc, updatedAt: this.time() }
    this.#configSchemas.set(namespace, entry)
    return structuredClone(entry)
  }

  async getConfigSchema(namespace: string): Promise<ConfigSchema | undefined> {
    check(validConfigNamespace(namespace))
    const entry = this.#configSchemas.get(namespace)
    return entry ? structuredClone(entry) : undefined
  }

  async listConfigSchemas(): Promise<ConfigSchema[]> {
    return structuredClone([...this.#configSchemas.values()].sort((a, b) => compare(a.namespace, b.namespace)))
  }
}
