/** JobLoom's standalone Redis 7+ backend. Requires the optional @redis/client peer. */
import type { ConfigScopeType } from './types.js'
import {
  RUNTIME_NAMESPACE, normalizeConfigObject, normalizeScope, validConfigNamespace, validScopeType, validateConfigSchema, validateConfigWrite, rejectSensitiveConfig,
} from './worker/config.js'
import type {
  Backend, BatchEnqueuer, CacheStore, ClaimRequest, ConfigEntry, ConfigFilter, ConfigSchema, ConfigStore,
  DeadJobFilter, EnqueueRequest, Failure, GovernanceStore, JobFilter, JobOwner, JsonObject, JsonValue,
  LeaderGuard, PauseFilter, ReplayRequest, TimeBounds,
  ResourceLimit, ResourceLimitInput, RunFilter, StorePage, SubmitRunRequest, UpsertConfigInput,
  Worker, WorkerFilter, WorkerHeartbeat, WorkerRegistration,
} from './worker/domain.js'
import { deadFilter, death, pauseFilter, replay, validateProof } from './worker/governance.js'
import type { DispatchStore } from './worker/dispatch.js'
import { finishHistory } from './worker/dispatch.js'
import { stepIdentity, stepOwner, stepValue } from './worker/steps.js'
import type { StepReader, StepStore } from './worker/steps.js'
import { retention } from './worker/retention.js'
import type { RetentionPolicy, RetentionStore } from './worker/retention.js'
import {
  check, compare, instant, integer, jobsFilter, jobStatuses, json, newId, normalizeClaim, normalizeEnqueue,
  normalizeResourceLimit, normalizeRun, normalizeWorkerHeartbeat, normalizeWorkerUpsert,
  optional, paginate, runsFilter, text, workersFilter,
} from './worker/validation.js'
import { Local } from './redis/local.js'
import { lease, proof, RedisSchedules } from './redis/schedules.js'
import { Remote } from './redis/transport.js'
import type { RedisOptions } from './redis/transport.js'
import * as wire from './redis/wire.js'

export type { FallbackPolicy, RedisOptions } from './redis/transport.js'

/** A Redis connection and optional explicitly non-durable local delegate.
 * Remote writes always use the shared versioned Lua dispatcher. */
export class RedisBackend extends RedisSchedules implements Backend, BatchEnqueuer, CacheStore, RetentionStore, ConfigStore,
  GovernanceStore, DispatchStore, StepReader, StepStore {
  readonly #local?: Local

  private constructor(remote: Remote, fallback: boolean) {
    super(remote)
    if (fallback) this.#local = new Local(remote)
  }

  /** Validate the namespace before admission. Only an actual transport outage
   * may activate opt-in local service, never an ACL or layout error. */
  static async open(options: RedisOptions) {
    const config = { ...options }
    return new RedisBackend(await Remote.open(config), config.fallback === 'fallback_memory')
  }

  /** Advance one bounded page of a fenced, offline 0001–0003 namespace to 0004. Keep all
   * writers stopped until done; reconcile unknown outcomes before resuming. */
  static upgradeStorage(options: RedisOptions, limit = 16) {
    return Remote.upgrade({ ...options }, limit)
  }

  #governed() {
    // An isolated fallback namespace cannot promise shared controls, even
    // while Redis is reachable. In particular never defer them to Local.
    check(!this.#local, 'invalid_state_transition')
  }

  #bounds(input: TimeBounds) {
    if (input.executionTimeoutMs !== undefined || input.expiresAt !== undefined) this.#governed()
  }

  /** Stop probes and invalidate locally observed leadership terms. */
  close() { return this.remote.close() }

  /** Pending, delayed, retrying and running local work. */
  get localBacklog() { return this.#local?.backlog ?? 0 }
  get mode() {
    return this.#local && (this.remote.offline || this.localBacklog > 0) ? 'redis_memory_fallback' : 'redis'
  }
  get degraded() { return this.mode === 'redis_memory_fallback' || !this.remote.online }
  /** Namespace identity only; never expose a connection URL to host policy. */
  get dispatchNamespace() { return this.remote.namespace }
  /** An isolated disposable fallback namespace cannot offer governance. */
  get governanceEnabled() { return !this.#local }
  /** Finish Jobs always belong to one durable, fail-closed authority. */
  get supportsRunFinish() { return !this.#local }
  /** Inspection handles never start distributed background work. */
  get readOnly() { return this.remote.readOnly }

  now() { return this.remote.now() }

  /** Run one bounded Lua pass on Redis only, never on the fallback delegate. */
  async cleanup(policy: RetentionPolicy = {}, guard?: LeaderGuard) {
    const plan = retention(policy)
    if (guard || plan.workersMs) this.#governed()
    if (guard) check(guard.lockName === 'maintenance' && !guard.lost.aborted, 'fencing_mismatch')
    return this.remote.call('cleanup', {
      jobs_ms: plan.jobsMs, dead_ms: plan.deadMs, receipts_ms: plan.receiptsMs,
      schedule_runs_ms: plan.scheduleRunsMs, limit: plan.limit, workers_ms: plan.workersMs,
      ...guard && proof(guard),
    }, wire.cleanup)
  }

  /** Retry scheduling stays on the clock that issued the original claim. */
  jobNow(id: string) {
    const local = this.#local
    return local?.owns(id) ? local.run(b => b.now()) : this.now()
  }

  get cache(): CacheStore { return this }
  jobCache(id: string): CacheStore | null { return this.#local?.owns(id) ? null : this }

  /** Only this pre-send branch can choose Memory. A failed remote command
   * cannot reenter it, including after losing a successful reply. */
  async enqueue(request: EnqueueRequest) {
    const req = normalizeEnqueue(request)
    this.#bounds(req)
    if (this.#local && this.remote.offline && req.disposable && !req.submissionId) {
      const admitted = await this.#local.admit(req)
      if (admitted) return admitted
    }
    return this.remote.call('enqueue', wire.input(req), wire.outcome)
  }

  async enqueueBatch(items: readonly EnqueueRequest[]) {
    check(Array.isArray(items) && items.length > 0 && items.length <= 1024)
    return this.remote.call('enqueue_batch', {
      items: Array.from(items, item => {
        const req = normalizeEnqueue(item)
        this.#bounds(req)
        return wire.input(req)
      }),
    }, wire.list(wire.job))
  }

  /** Drain eligible local jobs first. A future local retry must not block
   * remote work. A single claim never mixes authorities. */
  async claim(request: ClaimRequest) {
    const req = normalizeClaim(request)
    check(req.limit <= 256 && (req.acceptedJobTypes?.length ?? 0) <= 1024)
    if (this.#local && this.mode === 'redis_memory_fallback') {
      const rows = await this.#local.run(b => b.claim(req))
      if (rows.length || this.remote.offline) return rows
    }
    return this.remote.call('claim', {
      queue: req.queue, worker_id: req.workerId, limit: req.limit, accepted_job_types: req.acceptedJobTypes,
      lease_duration_ms: req.leaseMs, attempt_limit: this.remote.attemptLimit,
    }, wire.list(wire.claimed))
  }

  async heartbeat(owner: JobOwner, leaseMs?: number, phase?: string) {
    const proof = { ...owner }, label = optional(phase)
    if (this.#local?.owns(proof.jobId)) return this.#local.run(b => b.heartbeat(proof, leaseMs, label))
    await this.remote.call('heartbeat', {
      ...wire.owner(proof), lease_duration_ms: lease(leaseMs), phase: label,
    }, wire.ack)
  }

  /** A hit can update reuse metadata. Never redirect an owner proof to
   * disposable memory, even after that connection has recovered. */
  async loadStep(owner: JobOwner, key: string) {
    check(!this.#local, 'backend_unavailable')
    stepIdentity(key)
    const value = await this.remote.call('load_step', {
      ...wire.owner(stepOwner(owner)), step_key: key,
    }, raw => raw)
    if (value === null) return undefined
    check(typeof value === 'string', 'invalid_state_transition')
    stepValue(value, true)
    return value
  }

  /** Validate portable JSON locally and preserve its exact bytes in Lua. */
  async commitStep(owner: JobOwner, key: string, resultJson: string, label?: string) {
    check(!this.#local, 'backend_unavailable')
    stepIdentity(key, label)
    stepValue(resultJson)
    await this.remote.call('commit_step', {
      ...wire.owner(stepOwner(owner)), step_key: key, result_json: resultJson, label,
    }, wire.ack)
  }

  /** Inspect one remote metadata timeline on a fail-closed handle. */
  async listJobSteps(jobId: string) {
    check(!this.#local, 'backend_unavailable')
    const rows = await this.remote.call('list_job_steps', { job_id: text(jobId) },
      value => value === null ? undefined : wire.list(wire.step)(value))
    return { jobId, present: rows !== undefined, steps: rows ?? [] }
  }

  async complete(owner: JobOwner, result?: JsonValue) {
    const proof = { ...owner }, value = result === undefined ? undefined : json(result)
    if (this.#local?.owns(proof.jobId)) return this.#local.change(b => b.complete(proof, value))
    return this.remote.call('complete', { ...wire.owner(proof), result_json: wire.jsonText(value) }, wire.job)
  }

  async failOrRetry(owner: JobOwner, failure: Failure) {
    const proof = { ...owner }, { code, message, retryAt } = failure
    check(typeof message === 'string' && message.length > 0)
    const req = { code: optional(code), message, retryAt: retryAt === undefined ? undefined : instant(retryAt) }
    if (this.#local?.owns(proof.jobId)) return this.#local.change(b => b.failOrRetry(proof, req))
    return this.remote.call('fail_or_retry', {
      ...wire.owner(proof), error_code: req.code, error_message: message, retry_at: req.retryAt,
    }, wire.job)
  }

  cancelJob(id: string) {
    if (this.#local?.owns(id)) return this.#local.change(b => b.cancelJob(id))
    return this.remote.call('cancel_job', { job_id: id }, wire.job)
  }

  retryDeadJob(id: string) {
    if (this.#local?.owns(id)) return this.#local.change(b => b.retryDeadJob(id))
    return this.remote.call('retry_dead_job', { job_id: id }, wire.job)
  }

  /** Inspect the private active binding at the authoritative store. */
  async getJobByDedupKey(queue: string, dedupKey: string) {
    this.#governed()
    return this.remote.call('get_job_by_dedup_key', { queue: text(queue), dedup_key: text(dedupKey) },
      raw => raw === null ? undefined : wire.job(raw))
  }

  /** Atomically recheck and revoke exactly the observed binding. */
  async cancelByDedupKey(queue: string, dedupKey: string, id: string, token: string) {
    this.#governed()
    validateProof(id, token)
    return this.remote.call('cancel_by_dedup_key', {
      queue: text(queue), dedup_key: text(dedupKey), expected_job_id: id, expected_fencing_token: token,
    }, wire.job)
  }

  /** Read only a bounded standalone death selection. */
  async previewDeadJobs(filter: DeadJobFilter = {}) {
    this.#governed()
    const f = deadFilter(filter)
    return this.remote.call('preview_dead_jobs', {
      ...wire.cursor(f), queue: f.queue, job_type: f.jobType, error_code: f.errorCode,
      finished_from: f.finishedFrom, finished_before: f.finishedBefore,
    }, wire.list(raw => death(wire.job(raw))))
  }

  /** Pace one guarded script call per target, never an ID-only retry. */
  async replayDeadJobs(request: ReplayRequest) {
    this.#governed()
    this.remote.assertOpen(true)
    return replay(request, target => this.remote.call('retry_dead_job', {
      job_id: target.id, expected_fencing_token: target.fencingToken,
    }, wire.job))
  }

  /** Settle one bounded expiry page in Redis. */
  async expireJobs(limit = 16) {
    this.#governed()
    return this.remote.call('expire_jobs', { limit: integer(limit, 1, 64) }, value => {
      check(typeof value === 'number')
      return integer(value, 0, limit)
    })
  }

  async #pause(queue: string, paused: boolean, jobType?: string) {
    this.#governed()
    const op = (paused ? 'pause_' : 'resume_') + (jobType === undefined ? 'queue' : 'job_type')
    return this.remote.call(op, { queue: text(queue), job_type: jobType, id: paused ? newId('pause') : undefined },
      wire.pauseState)
  }

  /** Pause new reservations for a queue. */
  pauseQueue(queue: string) { return this.#pause(queue, true) }
  /** Remove a queue-wide pause. */
  resumeQueue(queue: string) { return this.#pause(queue, false) }
  /** Pause a type in exactly this queue. */
  async pauseJobType(queue: string, jobType: string) { return this.#pause(queue, true, text(jobType)) }
  /** Remove just this type's pause. */
  async resumeJobType(queue: string, jobType: string) { return this.#pause(queue, false, text(jobType)) }

  /** Inspect active pauses, including empty queues. */
  async listQueuePauses(filter: PauseFilter = {}) {
    this.#governed()
    const f = pauseFilter(filter)
    return this.remote.call('list_queue_pauses', { ...wire.cursor(f), queue: f.queue }, wire.list(wire.pause))
  }

  async rescueExpiredLeases() {
    const local = this.#local && this.localBacklog ? await this.#local.rescue() : []
    if (this.#local && this.remote.offline) return local
    return local.concat(await this.rescue('rescue_expired_leases'))
  }

  getJob(id: string) {
    if (this.#local?.owns(id)) return this.#local.run(b => b.getJob(id))
    return this.remote.call('get_job', { job_id: id }, wire.job)
  }

  async listAttempts(id: string, p: StorePage = {}) {
    if (this.#local?.owns(id)) return this.#local.run(b => b.listAttempts(id, p))
    return this.remote.call('list_attempts', { job_id: id, ...wire.cursor(p) }, wire.list(wire.attempt))
  }

  async listJobs(filter: JobFilter = {}) {
    const f = jobsFilter(filter)
    const req = { ...wire.cursor(f), queue: f.queue, job_type: f.jobType, run_id: f.runId, status: f.status }
    if (!this.#local || f.runId) return this.remote.call('list_jobs', req, wire.list(wire.job))
    const local = await this.#local.run(b => b.listJobs(f))
    if (this.remote.offline) return local
    const remote = await this.remote.call('list_jobs', req, wire.list(wire.job))
    return local.length ? paginate([...remote, ...local], f, j => j.createdAt) : remote
  }

  async queueStats() {
    const local = this.#local ? await this.#local.run(b => b.queueStats()) : []
    if (this.#local && this.remote.offline) return local
    const remote = await this.remote.call('queue_stats', {}, wire.list(wire.stats))
    if (!local.length) return remote
    const result = new Map(remote.map(row => [row.queue, row]))
    for (const row of local) {
      const merged = result.get(row.queue)
      if (!merged) result.set(row.queue, row)
      else for (const state of jobStatuses) merged[state] += row[state]
    }
    return [...result.values()].sort((a, b) => compare(a.queue, b.queue))
  }

  async submitRun(request: SubmitRunRequest) {
    check(request && Array.isArray(request.items) && request.items.length <= 1024)
    const req = normalizeRun(request)
    if (req.onFinish) this.#governed()
    for (const item of req.items) this.#bounds(item)
    return this.remote.call('submit_run', {
      id: newId('run'), task_type: req.taskType, queue: req.queue, max_attempts: req.maxAttempts,
      on_finish: req.onFinish, run_concurrency: req.runConcurrency, metadata_json: wire.jsonText(req.metadata), items: req.items.map(wire.item),
    }, wire.run)
  }

  /** Read frozen generations with current Job status in a single script. */
  async listRunFinishes(id: string) {
    const rows = await this.remote.call('list_run_finishes', { run_id: text(id) }, wire.list(wire.finish))
    return finishHistory(rows)
  }

  getRun(id: string) { return this.remote.call('get_run', { run_id: id }, wire.run) }
  pauseRun(id: string) { return this.remote.call('pause_run', { run_id: id }, wire.run) }
  resumeRun(id: string) { return this.remote.call('resume_run', { run_id: id }, wire.run) }
  cancelRun(id: string) { return this.remote.call('cancel_run', { run_id: id }, wire.run) }

  async listRuns(filter: RunFilter = {}) {
    const f = runsFilter(filter)
    return this.remote.call('list_runs', { ...wire.cursor(f), status: f.status }, wire.list(wire.run))
  }

  async rerunFailed(id: string, reason?: string) {
    return this.remote.call('rerun_failed', { id: newId('run'), source_run_id: id, reason: optional(reason) }, wire.run)
  }

  async cloneRun(id: string, reason?: string) {
    return this.remote.call('clone_run', { id: newId('run'), source_run_id: id, reason: optional(reason) }, wire.run)
  }

  async cacheGet(key: string) { return this.remote.call('cache_get', { key: text(key) }, wire.cached) }

  async cacheSet(key: string, value: JsonValue, expiresAt?: number) {
    await this.remote.call('cache_set', {
      key: text(key), value_json: wire.jsonText(json(value)),
      expires_at: expiresAt === undefined ? undefined : instant(expiresAt),
    }, wire.ack)
  }

  async upsertWorker(registration: WorkerRegistration): Promise<Worker> {
    const r = normalizeWorkerUpsert(registration)
    return this.remote.call('upsert_worker', {
      worker_id: r.workerId,
      service_name: r.serviceName,
      queues_json: wire.jsonText(r.queues),
      job_types_json: wire.jsonText(r.jobTypes),
      concurrency: r.concurrency,
      metadata_json: wire.jsonText(r.metadata),
      status: r.status,
      ttl_ms: r.ttlMs,
    }, wire.worker)
  }

  async heartbeatWorker(heartbeat: WorkerHeartbeat): Promise<Worker> {
    const r = normalizeWorkerHeartbeat(heartbeat)
    return this.remote.call('heartbeat_worker', {
      worker_id: r.workerId,
      status: r.status,
      ttl_ms: r.ttlMs,
      queues_json: r.queues === undefined ? undefined : wire.jsonText(r.queues),
      job_types_json: r.jobTypes === undefined ? undefined : wire.jsonText(r.jobTypes),
      concurrency: r.concurrency,
      metadata_json: r.hasMetadata ? wire.jsonText(r.metadata) : undefined,
    }, wire.worker)
  }

  async deregisterWorker(workerId: string): Promise<boolean> {
    return this.remote.call('deregister_worker', { worker_id: text(workerId) }, wire.boolean)
  }

  async listWorkers(filter: WorkerFilter = {}): Promise<Worker[]> {
    const f = workersFilter(filter)
    return this.remote.call('list_workers', {
      status: f.status,
      queue: f.queue,
      job_type: f.jobType,
    }, wire.list(wire.worker))
  }

  async setResourceLimit(limit: ResourceLimitInput): Promise<ResourceLimit> {
    const r = normalizeResourceLimit(limit)
    return this.remote.call('upsert_resource_limit', {
      resource_key: r.resourceKey,
      max_concurrency: r.maxConcurrency,
      min_interval_ms: r.minIntervalMs,
    }, wire.resourceLimit)
  }

  async deleteResourceLimit(resourceKey: string): Promise<boolean> {
    return this.remote.call('delete_resource_limit', { resource_key: text(resourceKey) }, wire.boolean)
  }

  /** Extend the shared cooldown at Redis TIME. Never retry a lost acknowledgement. */
  async cooldownResource(resourceKey: string, delayMs: number) {
    this.#governed()
    return this.remote.call('cooldown_resource', {
      resource_key: text(resourceKey), delay_ms: integer(delayMs, 1, 86400000),
    }, value => {
      check(typeof value === 'number')
      return instant(value)
    })
  }

  async getResourceLimit(resourceKey: string): Promise<ResourceLimit | undefined> {
    return this.remote.call('get_resource_limit', { resource_key: text(resourceKey) }, wire.optionalResourceLimit)
  }

  async listResourceLimits(): Promise<ResourceLimit[]> {
    return this.remote.call('list_resource_limits', {}, wire.list(wire.resourceLimit))
  }

  async upsertConfig(input: UpsertConfigInput): Promise<ConfigEntry> {
    const s = normalizeScope(input.scopeType, input.scopeId, input.namespace)
    const updatedBy = optional(input.updatedBy)
    const canonical = normalizeConfigObject(input.config)
    const schema = s.namespace === RUNTIME_NAMESPACE ? undefined : await this.getConfigSchema(s.namespace)
    validateConfigWrite(s, canonical, schema, input.expectedRevision, input.updatedBy)
    const args: Record<string, unknown> = {
      scope_type: s.scopeType,
      scope_id: s.scopeId,
      namespace: s.namespace,
      config_json: JSON.stringify(canonical),
    }
    if (input.expectedRevision !== undefined) args.expected_revision = input.expectedRevision
    if (updatedBy !== undefined) args.updated_by = updatedBy
    return this.remote.call('upsert_config', args, wire.configEntry)
  }

  async deleteConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<boolean> {
    const s = normalizeScope(scopeType, scopeId, namespace)
    return this.remote.call('delete_config', {
      scope_type: s.scopeType, scope_id: s.scopeId, namespace: s.namespace,
    }, wire.boolean)
  }

  async getConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<ConfigEntry | undefined> {
    const s = normalizeScope(scopeType, scopeId, namespace)
    return this.remote.call('get_config', {
      scope_type: s.scopeType, scope_id: s.scopeId, namespace: s.namespace,
    }, wire.optionalConfigEntry)
  }

  async listConfigs(filter: ConfigFilter = {}): Promise<ConfigEntry[]> {
    if (filter.namespace !== undefined) check(validConfigNamespace(filter.namespace))
    if (filter.scopeType !== undefined) check(validScopeType(filter.scopeType))
    if (filter.scopeId !== undefined) text(filter.scopeId)
    return this.remote.call('list_configs', {
      namespace: filter.namespace, scope_type: filter.scopeType, scope_id: filter.scopeId,
    }, wire.list(wire.configEntry))
  }

  async upsertConfigSchema(namespace: string, schema: JsonObject, description?: string): Promise<ConfigSchema> {
    check(validConfigNamespace(namespace) && namespace !== RUNTIME_NAMESPACE)
    rejectSensitiveConfig(description)
    const desc = optional(description)
    const canonical = validateConfigSchema(schema)
    const args: Record<string, unknown> = {
      namespace,
      schema_json: JSON.stringify(canonical),
    }
    if (desc !== undefined) args.description = desc
    return this.remote.call('upsert_config_schema', args, wire.configSchema)
  }

  async getConfigSchema(namespace: string): Promise<ConfigSchema | undefined> {
    check(validConfigNamespace(namespace))
    return this.remote.call('get_config_schema', { namespace }, wire.optionalConfigSchema)
  }

  async listConfigSchemas(): Promise<ConfigSchema[]> {
    return this.remote.call('list_config_schemas', {}, wire.list(wire.configSchema))
  }
}
