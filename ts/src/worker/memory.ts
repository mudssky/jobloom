import type { JobStatus } from '../types.js'
import type {
  Attempt, Backend, BatchEnqueuer, CacheStore, ClaimedJob, ClaimRequest, EnqueueOutcome, EnqueueRequest,
  Failure, Job, JobFilter, JobOwner, JsonValue, QueueStats, Run, RunFilter, StorePage, SubmitRunRequest,
} from './domain.js'
import { MemorySchedules } from './memory-schedules.js'
import { ReadyQueues } from './ready.js'
import { memberBudget, removable, removableGroup, retention, TerminalIndex } from './retention.js'
import type { CleanupReport, RetentionPolicy, RetentionStore } from './retention.js'
import {
  check, compare, deadline, instant, integer, jobsFilter, json, newId, normalizeClaim, normalizeEnqueue,
  normalizeRun, optional, paginate, runsFilter, text, TOKEN_MAX,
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
export class MemoryBackend extends MemorySchedules implements Backend, CacheStore, BatchEnqueuer, RetentionStore {
  readonly mode = 'memory' as const
  readonly degraded = false
  readonly cache: CacheStore = this
  readonly #values = new Map<string, { value: JsonValue; expiresAt?: number }>()
  readonly #jobs = new Map<string, Job>()
  readonly #running = new Map<string, Job>()
  readonly #attempts = new Map<string, Attempt[]>()
  readonly #receipts = new Map<string, Job>()
  readonly #active = new Map<string, Job>()
  readonly #runs = new Map<string, Run>()
  readonly #members = new Map<string, Job[]>()
  readonly #ready = new ReadyQueues()
  readonly #finishedJobs = new TerminalIndex<Job>()
  readonly #finishedRuns = new TerminalIndex<Run>()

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

  #insert(input: Input, now: number, runId?: string): Job {
    const { disposable: _, ...fields } = input
    const j: Job = {
      ...fields, id: newId('job'), status: 'pending', attempts: 0, fencingToken: '0',
      runId, runAt: input.runAt ?? now, createdAt: now, updatedAt: now,
    }
    this.#jobs.set(j.id, j)
    this.#attempts.set(j.id, [])
    if (j.dedupKey) this.#active.set(scoped(j.queue, j.dedupKey), j)
    if (j.submissionId) this.#receipts.set(scoped(j.queue, j.submissionId), j)
    if (runId) this.#members.get(runId)!.push(j)
    this.#ready.push(j, now)
    return j
  }

  async enqueue(request: EnqueueRequest): Promise<EnqueueOutcome> {
    const r = normalizeEnqueue(request), now = this.time()
    const receipt = r.submissionId && this.#receipts.get(scoped(r.queue, r.submissionId))
    if (receipt) return { job: structuredClone(receipt), deduplicated: true, priorityBumped: false }
    const active = r.dedupKey && this.#active.get(scoped(r.queue, r.dedupKey))
    if (!active) return { job: structuredClone(this.#insert(r, now)), deduplicated: false, priorityBumped: false }
    check(!r.submissionId, 'already_exists')
    const priorityBumped = active.status !== 'running' && r.priority > active.priority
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
    this.#preflight(inputs)
    return structuredClone(inputs.map(input => this.#insert(input, now)))
  }

  // Update exactly one set of counters and release the active key and slot
  // in the same transition as the Attempt. Manual replay may reopen a Run.
  #transition(job: Job, state: JobStatus, now: number) {
    const previous = job.status
    job.status = state
    job.updatedAt = now
    if (state === 'pending' || state === 'retry_wait') {
      this.#ready.push(job, now)
    } else if (state !== 'running') {
      job.finishedAt = now
      if (!job.runId) this.#finishedJobs.add(job)
      if (job.dedupKey) this.#active.delete(scoped(job.queue, job.dedupKey))
    }
    if (!job.runId) return
    const run = this.#run(job.runId)
    if (previous === 'running') run.runningItems--
    if (previous === 'dead') run.failedItems--
    switch (state) {
      case 'running': run.runningItems++; run.startedAt ??= now; break
      case 'completed': run.completedItems++; break
      case 'dead': run.failedItems++; break
      case 'cancelled': run.cancelledItems++; break
    }
    run.updatedAt = now
    if (run.completedItems + run.failedItems + run.cancelledItems === run.totalItems) {
      run.finishedAt = now
      this.#finishedRuns.add(run)
      run.status = run.controlStatus === 'cancelled' ? 'cancelled' :
        run.completedItems === run.totalItems ? 'completed' : run.completedItems ? 'partial_failed' : 'failed'
    } else {
      this.#finishedRuns.delete(run)
      run.finishedAt = undefined
      run.status = run.startedAt === undefined ? 'pending' : 'running'
    }
  }

  async claim(request: ClaimRequest): Promise<ClaimedJob[]> {
    const r = normalizeClaim(request), now = this.time(), until = deadline(now, r.leaseMs)
    const rows = this.#ready.take(r.queue, r.limit, r.acceptedJobTypes, now, this.#runs)
    return rows.map(job => {
      const token = (BigInt(job.fencingToken) + 1n).toString()
      const attempt: Attempt = {
        id: newId('att'), workerId: r.workerId, jobId: job.id, fencingToken: token,
        attemptNo: token, status: 'running', startedAt: now,
      }
      job.attempts++
      job.fencingToken = token
      job.startedAt ??= now
      job.activeAttemptId = attempt.id
      job.lockedBy = r.workerId
      job.lockedUntil = until
      job.phase = undefined
      this.#attempts.get(job.id)!.push(attempt)
      this.#running.set(job.id, job)
      this.#transition(job, 'running', now)
      const owner = { jobId: job.id, attemptId: attempt.id, fencingToken: token }
      return structuredClone({ job, attempt, owner })
    })
  }

  #latest(j: Job) { return this.#attempts.get(j.id)!.at(-1)! }

  #owned(o: JobOwner, now: number) {
    const j = this.#job(o.jobId)
    check(j.status === 'running' && j.activeAttemptId === o.attemptId && j.fencingToken === o.fencingToken &&
      j.lockedUntil! > now, 'fencing_mismatch')
    return j
  }

  async heartbeat(owner: JobOwner, leaseMs?: number, phase?: string) {
    const now = this.time(), j = this.#owned(owner, now)
    const label = optional(phase)
    j.lockedUntil = Math.max(j.lockedUntil!, deadline(now, leaseMs))
    if (label) j.phase = this.#latest(j).phase = label
    j.updatedAt = now
  }

  #finish(j: Job, status: JobStatus, outcome: Attempt['status'], now: number) {
    const a = this.#latest(j)
    a.finishedAt = now
    a.status = outcome
    j.activeAttemptId = j.lockedBy = undefined
    j.lockedUntil = undefined
    this.#running.delete(j.id)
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
    for (const job of this.#running.values()) {
      if (job.lockedUntil! > now) continue
      this.#failure(job, { code: 'lease_expired', message: 'worker lease expired', retryAt: now }, now, true)
      ids.push(job.id)
    }
    return ids.sort(compare)
  }

  async retryDeadJob(id: string) {
    const now = this.time(), j = this.#job(id)
    check(j.status === 'dead' && (!j.runId || this.#run(j.runId).controlStatus !== 'cancelled'), 'invalid_state_transition')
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
    this.#preflight(input.items)
    const run: Run = {
      id: newId('run'), taskType: input.taskType, queue: input.queue, metadata: input.metadata,
      runConcurrency: input.runConcurrency, parentRunId, rerunKind, rerunReason,
      status: 'pending', controlStatus: 'active', totalItems: input.items.length,
      runningItems: 0, completedItems: 0, failedItems: 0, cancelledItems: 0, createdAt: now, updatedAt: now,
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
    this.#finishedJobs.delete(j)
    // The active dedup index may already point to a newer Job.
    if (j.submissionId) {
      const key = scoped(j.queue, j.submissionId)
      if (this.#receipts.get(key) === j) this.#receipts.delete(key)
    }
  }

  /** One synchronous pass. Never remove an individual Run member. */
  async cleanup(policy: RetentionPolicy = {}): Promise<CleanupReport> {
    const plan = retention(policy), now = this.time()
    const report = { jobs: 0, runs: 0, scheduleRuns: 0 }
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
}
