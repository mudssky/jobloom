import type { ConfigScopeType } from '../types.js'
import type {
  Backend, BatchEnqueuer, ClaimRequest, ConfigEntry, ConfigFilter, ConfigSchema, ConfigStore,
  EnqueueRequest, Failure, Job, JobOwner, JsonObject, JsonValue,
  ResourceLimit, ResourceLimitInput, UpsertConfigInput, Worker, WorkerHeartbeat, WorkerRegistration,
} from '../worker/domain.js'
import { retention } from '../worker/retention.js'
import type { RetentionPolicy, RetentionStore } from '../worker/retention.js'
import {
  check, deadline, instant, json, normalizeClaim, normalizeEnqueue, normalizeResourceLimit,
  normalizeWorkerHeartbeat, normalizeWorkerUpsert, optional, text, TOKEN_MAX,
} from '../worker/validation.js'
import { admit, insertJobs, lookup, pending } from './admission.js'
import type { Pair } from './admission.js'
import { claim } from './claim.js'
import { cleanup } from './cleanup.js'
import * as configs from './configs.js'
import type { Session, Value } from './driver.js'
import * as records from './records.js'
import { jsonText } from './records.js'
import { SqlRuns, transition } from './runs.js'

async function lockAttempt(q: Session, job: Job) {
  await q.one('SELECT id FROM ' + q.t.attempts + " WHERE job_id=? AND id=? AND fencing_token=? AND status='running'" + q.lock(),
    [job.id, job.activeAttemptId!, job.fencingToken], 'fencing_mismatch')
}

async function owned(q: Session, proof: JobOwner) {
  const pair = await lookup(q, proof.jobId)
  const { job } = pair
  check(job.status === 'running' && job.activeAttemptId === proof.attemptId && job.fencingToken === proof.fencingToken,
    'fencing_mismatch')
  await lockAttempt(q, job)
  const now = await q.now()
  check(job.lockedUntil! > now, 'fencing_mismatch')
  return { pair, now }
}

type Outcome =
  | { kind: 'complete'; result?: JsonValue }
  | { kind: 'failure' | 'expired'; failure: Failure }
  | { kind: 'cancel' }

/** Sampled authority time sets timestamps. The guarded UPDATE also checks the
 * live SQL clock: a delayed worker cannot finalize after waiting for a lock. */
async function settle(q: Session, { job, parent }: Pair, now: number, outcome: Outcome) {
  const previous = job.status, token = job.fencingToken, attemptId = job.activeAttemptId
  let result: JsonValue | undefined, code: string | undefined, message: string | undefined
  let attemptState: 'lost' | 'completed' | 'failed' | 'retry'
  if (outcome.kind === 'complete') {
    job.result = result = outcome.result
    job.status = attemptState = 'completed'
  } else if (outcome.kind === 'cancel') {
    job.status = 'cancelled'
    attemptState = 'lost'
    if (BigInt(token) < TOKEN_MAX) job.fencingToken = (BigInt(token) + 1n).toString()
  } else {
    job.lastErrorCode = code = outcome.failure.code
    job.lastErrorMessage = message = outcome.failure.message
    const retryAt = outcome.failure.retryAt
    if (retryAt !== undefined && job.attempts < job.maxAttempts) {
      job.status = 'retry_wait'
      job.runAt = retryAt
      attemptState = 'retry'
    } else {
      job.status = 'dead'
      attemptState = 'failed'
    }
    if (outcome.kind === 'expired') attemptState = 'lost'
  }
  job.updatedAt = now
  job.finishedAt = job.status === 'retry_wait' ? undefined : now
  job.activeAttemptId = job.lockedBy = undefined
  job.lockedUntil = undefined
  const params: Value[] = [
    job.status, job.fencingToken, q.stamp(job.runAt), jsonText(job.result), job.lastErrorCode ?? null,
    job.lastErrorMessage ?? null, q.stamp(job.finishedAt), q.stamp(now), job.id, previous, token,
  ]
  let sql = 'UPDATE ' + q.t.jobs + ' SET status=?,fencing_token=?,run_at=?,result_json=?,last_error_code=?,' +
    'last_error_message=?,finished_at=?,updated_at=?,active_attempt_id=NULL,locked_by=NULL,locked_until=NULL ' +
    'WHERE id=? AND status=? AND fencing_token=?'
  if (attemptId) {
    sql += ' AND active_attempt_id=?'
    params.push(attemptId)
    if (outcome.kind !== 'cancel') sql += ' AND locked_until' + (outcome.kind === 'expired' ? '<=' : '>') + q.live
  }
  await q.change(sql, params, 'fencing_mismatch')
  if (attemptId) {
    await q.change('UPDATE ' + q.t.attempts + ' SET status=?,result_json=?,error_code=?,error_message=?,finished_at=? ' +
      "WHERE id=? AND job_id=? AND fencing_token=? AND status='running'",
    [attemptState, jsonText(result), code ?? null, message ?? null, q.stamp(now), attemptId, job.id, token], 'fencing_mismatch')
  }
  await transition(q, parent, previous, job.status, now)
  return job
}

export abstract class SqlBackend extends SqlRuns implements Backend, BatchEnqueuer, RetentionStore {
  /** Explicit terminal maintenance; report only confirmed transaction results. */
  async cleanup(policy: RetentionPolicy = {}) {
    const plan = retention(policy)
    return this.driver.run(true, q => cleanup(q, plan))
  }

  async enqueue(request: EnqueueRequest) {
    const input = normalizeEnqueue(request)
    return this.driver.run(true, q => admit(q, input))
  }

  async enqueueBatch(requests: readonly EnqueueRequest[]) {
    check(Array.isArray(requests) && requests.length)
    const inputs = Array.from(requests, normalizeEnqueue)
    return this.driver.run(true, async q => {
      const now = await q.now(), jobs = inputs.map(input => pending(input, now))
      await insertJobs(q, jobs)
      return jobs
    })
  }

  async claim(request: ClaimRequest) {
    const input = normalizeClaim(request)
    return this.driver.run(true, q => claim(q, input))
  }

  async heartbeat(owner: JobOwner, leaseMs?: number, phase?: string) {
    const proof = { ...owner }, label = optional(phase) ?? null
    await this.driver.run(true, async q => {
      const { pair: { job }, now } = await owned(q, proof)
      const until = Math.max(job.lockedUntil!, deadline(now, leaseMs))
      await q.change('UPDATE ' + q.t.jobs + ' SET locked_until=?,updated_at=?,phase=COALESCE(?,phase) ' +
        "WHERE id=? AND active_attempt_id=? AND fencing_token=? AND status='running' AND locked_until>" + q.live,
      [q.stamp(until), q.stamp(now), label, job.id, proof.attemptId, proof.fencingToken], 'fencing_mismatch')
      if (label) await q.change('UPDATE ' + q.t.attempts +
        " SET phase=? WHERE job_id=? AND id=? AND fencing_token=? AND status='running'",
      [label, job.id, proof.attemptId, proof.fencingToken], 'fencing_mismatch')
    })
  }

  async complete(owner: JobOwner, result?: JsonValue) {
    const proof = { ...owner }, value = result === undefined ? undefined : json(result)
    return this.driver.run(true, async q => {
      const { pair, now } = await owned(q, proof)
      return settle(q, pair, now, { kind: 'complete', result: value })
    })
  }

  async failOrRetry(owner: JobOwner, request: Failure) {
    const proof = { ...owner }, { code, message, retryAt } = request
    check(typeof message === 'string' && message.length > 0)
    const failure = { code: optional(code), message, retryAt: retryAt === undefined ? undefined : instant(retryAt) }
    return this.driver.run(true, async q => {
      const { pair, now } = await owned(q, proof)
      return settle(q, pair, now, { kind: 'failure', failure })
    })
  }

  cancelJob(id: string) {
    return this.driver.run(true, async q => {
      const pair = await lookup(q, id)
      check(pair.job.finishedAt === undefined, 'invalid_state_transition')
      if (pair.job.status === 'running') await lockAttempt(q, pair.job)
      return settle(q, pair, await q.now(), { kind: 'cancel' })
    })
  }

  retryDeadJob(id: string) {
    return this.driver.run(true, async q => {
      const { job, parent } = await lookup(q, id)
      check(job.status === 'dead' && parent?.controlStatus !== 'cancelled', 'invalid_state_transition')
      const now = await q.now()
      await q.change('UPDATE ' + q.t.jobs + " SET status='pending',attempts=0,run_at=?,phase=NULL,finished_at=NULL," +
        "last_error_code=NULL,last_error_message=NULL,updated_at=? WHERE id=? AND status='dead'",
      [q.stamp(now), q.stamp(now), id])
      await transition(q, parent, 'dead', 'pending', now)
      job.status = 'pending'
      job.attempts = 0
      job.runAt = job.updatedAt = now
      job.phase = job.lastErrorCode = job.lastErrorMessage = undefined
      job.finishedAt = undefined
      return job
    })
  }

  rescueExpiredLeases() {
    return this.driver.run(true, async q => {
      const expired = await q.rows('SELECT id FROM ' + q.t.jobs +
        " WHERE status='running' AND locked_until<=? ORDER BY run_id,id LIMIT 256", [q.stamp(await q.now())])
      const ids: string[] = []
      for (const row of expired) {
        const pair = await lookup(q, String(row.id))
        if (pair.job.status !== 'running') continue
        await lockAttempt(q, pair.job)
        const now = await q.now()
        if (pair.job.lockedUntil! > now) continue
        await settle(q, pair, now, {
          kind: 'expired', failure: { code: 'lease_expired', message: 'worker lease expired', retryAt: now },
        })
        ids.push(pair.job.id)
      }
      return ids
    })
  }

  async upsertWorker(registration: WorkerRegistration): Promise<Worker> {
    const r = normalizeWorkerUpsert(registration)
    return this.driver.run(true, async q => {
      const now = await q.now()
      const expiresAt = r.status === 'offline' ? now : deadline(now, r.ttlMs)
      await q.change('INSERT INTO ' + q.t.workers +
        ' (worker_id,service_name,queues_json,job_types_json,concurrency,metadata_json,status,started_at,last_heartbeat_at,expires_at,updated_at) ' +
        'VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(worker_id) DO UPDATE SET ' +
        'service_name=excluded.service_name,queues_json=excluded.queues_json,job_types_json=excluded.job_types_json,' +
        'concurrency=excluded.concurrency,metadata_json=excluded.metadata_json,status=excluded.status,' +
        'last_heartbeat_at=excluded.last_heartbeat_at,expires_at=excluded.expires_at,updated_at=excluded.updated_at',
      [
        r.workerId, r.serviceName, jsonText(r.queues), jsonText(r.jobTypes), r.concurrency, jsonText(r.metadata),
        r.status, q.stamp(now), q.stamp(now), q.stamp(expiresAt), q.stamp(now),
      ])
      return records.worker(await q.one('SELECT ' + records.workers + ' FROM ' + q.t.workers + ' WHERE worker_id=?', [r.workerId]))
    })
  }

  async heartbeatWorker(heartbeat: WorkerHeartbeat): Promise<Worker> {
    const r = normalizeWorkerHeartbeat(heartbeat)
    return this.driver.run(true, async q => {
      const row = await q.one('SELECT ' + records.workers + ' FROM ' + q.t.workers + ' WHERE worker_id=?' + q.lock(),
        [r.workerId], 'not_found')
      const w = records.worker(row)
      const now = await q.now()
      const status = r.status ?? w.status
      const queues = r.queues ?? w.queues
      const jobTypes = r.jobTypes ?? w.jobTypes
      const concurrency = r.concurrency ?? w.concurrency
      const metadata = r.hasMetadata ? r.metadata : w.metadata
      const expiresAt = status === 'offline' ? now : deadline(now, r.ttlMs)
      await q.change('UPDATE ' + q.t.workers +
        ' SET queues_json=?,job_types_json=?,concurrency=?,metadata_json=?,status=?,last_heartbeat_at=?,expires_at=?,updated_at=? ' +
        'WHERE worker_id=?',
      [
        jsonText(queues), jsonText(jobTypes), concurrency, jsonText(metadata), status,
        q.stamp(now), q.stamp(expiresAt), q.stamp(now), r.workerId,
      ])
      return {
        ...w, queues, jobTypes, concurrency, metadata, status,
        lastHeartbeatAt: now, expiresAt, updatedAt: now,
      }
    })
  }

  async deregisterWorker(workerId: string): Promise<boolean> {
    const id = text(workerId)
    return this.driver.run(true, async q => {
      const now = await q.now()
      const n = await q.exec('UPDATE ' + q.t.workers + " SET status='offline',expires_at=?,updated_at=? WHERE worker_id=?",
        [q.stamp(now), q.stamp(now), id])
      return n > 0
    })
  }

  async setResourceLimit(limit: ResourceLimitInput): Promise<ResourceLimit> {
    const r = normalizeResourceLimit(limit)
    return this.driver.run(true, async q => {
      const now = await q.now()
      await q.change('INSERT INTO ' + q.t.resource_limits +
        ' (resource_key,max_concurrency,min_interval_ms,updated_at) VALUES (?,?,?,?) ' +
        'ON CONFLICT(resource_key) DO UPDATE SET max_concurrency=excluded.max_concurrency,' +
        'min_interval_ms=excluded.min_interval_ms,updated_at=excluded.updated_at',
      [r.resourceKey, r.maxConcurrency ?? null, r.minIntervalMs ?? null, q.stamp(now)])
      return records.resourceLimit(await q.one('SELECT ' + records.resourceLimits + ' FROM ' + q.t.resource_limits +
        ' WHERE resource_key=?', [r.resourceKey]))
    })
  }

  async deleteResourceLimit(resourceKey: string): Promise<boolean> {
    const key = text(resourceKey)
    return this.driver.run(true, async q =>
      (await q.exec('DELETE FROM ' + q.t.resource_limits + ' WHERE resource_key=?', [key])) > 0)
  }

  async upsertConfig(input: UpsertConfigInput): Promise<ConfigEntry> {
    return this.driver.run(true, q => configs.upsertConfig(q, input))
  }

  async deleteConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<boolean> {
    return this.driver.run(true, q => configs.deleteConfig(q, scopeType, scopeId, namespace))
  }

  async getConfig(scopeType: ConfigScopeType, scopeId?: string, namespace?: string): Promise<ConfigEntry | undefined> {
    return this.driver.run(false, q => configs.getConfig(q, scopeType, scopeId, namespace))
  }

  async listConfigs(filter: ConfigFilter = {}): Promise<ConfigEntry[]> {
    return this.driver.run(false, q => configs.listConfigs(q, filter))
  }

  async upsertConfigSchema(namespace: string, schema: JsonObject, description?: string): Promise<ConfigSchema> {
    return this.driver.run(true, q => configs.upsertConfigSchema(q, namespace, schema, description))
  }

  async getConfigSchema(namespace: string): Promise<ConfigSchema | undefined> {
    return this.driver.run(false, q => configs.getConfigSchema(q, namespace))
  }

  async listConfigSchemas(): Promise<ConfigSchema[]> {
    return this.driver.run(false, q => configs.listConfigSchemas(q))
  }
}

// Type assertion ensuring SqlBackend satisfies ConfigStore.
export type _SqlConfigStoreCheck = ConfigStore
