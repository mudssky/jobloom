import { JobLoomError } from '../worker/domain.js'
import type { EnqueueOutcome, Job, Run } from '../worker/domain.js'
import type { StoredTarget } from '../worker/dispatch.js'
import { expired, validStart } from '../worker/governance.js'
import { check, newId, normalizeEnqueue } from '../worker/validation.js'
import type { Input } from '../worker/validation.js'
import { marks } from './driver.js'
import type { Session, Value } from './driver.js'
import * as records from './records.js'

export interface Pair { job: Job; parent?: Run }

/** Membership is immutable. Discover it first, then lock Run → Job. Never
 * let a skip-locked parent look like an unrestricted standalone member. */
export async function lockPair(q: Session, id: string, parentId: string | undefined, skip: boolean): Promise<Pair | undefined> {
  const lock = q.lock(skip)
  let parent: Run | undefined
  if (parentId) {
    const row = await q.first('SELECT ' + records.runs + ' FROM ' + q.t.runs + ' WHERE id=?' + lock, [parentId])
    if (!row) return undefined
    parent = records.run(row)
  }
  const row = await q.first('SELECT ' + records.jobs + ' FROM ' + q.t.jobs + ' WHERE id=?' + lock, [id])
  if (!row) return undefined
  const job = records.job(row)
  check(job.runId === parentId, 'invalid_state_transition')
  return { job, parent }
}

export async function lookup(q: Session, id: string): Promise<Pair> {
  const row = await q.one('SELECT run_id FROM ' + q.t.jobs + ' WHERE id=?', [id])
  const pair = await lockPair(q, id, row.run_id ? String(row.run_id) : undefined, false)
  check(pair, 'not_found')
  return pair
}

export function pending(input: Input, now: number, runId?: string): Job {
  validStart(input, now)
  const { disposable: _, ...fields } = input
  return {
    ...fields, id: newId('job'), runId, runAt: input.runAt ?? now, status: 'pending',
    attempts: 0, fencingToken: '0', createdAt: now, updatedAt: now,
  }
}

/** Bound statement size, not transaction size. A later failing chunk
 * rolls back all earlier chunks in an SDK-owned transaction. */
export async function insertJobs(q: Session, jobs: Job[], ignore = false, raw?: string[]) {
  let total = 0
  for (let offset = 0; offset < jobs.length; offset += 64) {
    const params: Value[] = []
    const groups = jobs.slice(offset, offset + 64).map((j, index) => {
      const values: Value[] = [
        j.id, j.runId ?? null, j.queue, j.jobType, j.itemKey ?? null, j.dedupKey ?? null, j.concurrencyKey ?? null,
        j.submissionId ?? null,
        j.cacheKey ?? null, j.traceParent ?? null, j.priority, raw?.[offset + index] ?? records.jsonText(j.payload),
        j.maxAttempts, q.stamp(j.runAt), q.stamp(j.createdAt), q.stamp(j.updatedAt),
        j.executionTimeoutMs ?? null, q.stamp(j.expiresAt),
      ]
      params.push(...values)
      return marks(values.length)
    })
    const affected = await q.exec('INSERT INTO ' + q.t.jobs +
      ' (id,run_id,queue,job_type,item_key,dedup_key,concurrency_key,submission_id,cache_key,trace_parent,priority,payload_json,' +
      'max_attempts,run_at,created_at,updated_at,execution_timeout_ms,expires_at) VALUES ' + groups.join(',') +
      (ignore ? ' ON CONFLICT DO NOTHING' : ''), params)
    check(ignore || affected === groups.length, 'invalid_state_transition')
    total += affected
  }
  if (total > 0) await q.wake()
  return total
}

/** Policy columns store text, but the eventual Job uses JSONB in PostgreSQL.
 * Reject unsupported escapes (e.g. U+0000) now, not at final settlement. */
export async function validateTarget(q: Session, target: StoredTarget) {
  if (q.pg) await q.one('SELECT ?::jsonb IS NOT NULL AS valid', [target.payload_json])
}

/** Dispatch never promotes a dedup hit. Finish targets have no dedup key
 * at all, so a conflicting insert aborts the entire source transition. */
export async function admitTarget(q: Session, target: StoredTarget, now: number, payload = target.payload_json) {
  const job = pending(normalizeEnqueue({
    jobType: target.job_type, queue: target.queue, dedupKey: target.dedup_key, concurrencyKey: target.concurrency_key,
  }), now)
  if (await insertJobs(q, [job], !!target.dedup_key, [payload])) {
    return { jobId: job.id, jobStatus: job.status, outcome: 'enqueued' as const }
  }
  // Never lock a Run member out of order. It cannot satisfy this binding.
  const owner = await q.one('SELECT id,status,expires_at FROM ' + q.t.jobs +
    " WHERE queue=? AND dedup_key=? AND run_id IS NULL AND job_type=? AND status IN ('pending','retry_wait','running')" +
    q.lock(), [target.queue, target.dedup_key!, target.job_type], 'already_exists')
  check(owner.expires_at === null || records.time(owner.expires_at) > await q.now(), 'already_exists')
  return { jobId: String(owner.id), jobStatus: owner.status as Job['status'], outcome: 'deduplicated' as const }
}

/** This operation is safe to borrow: ON CONFLICT avoids poisoning a caller's
 * PostgreSQL transaction. This function never commits, rolls back or retries it. */
export async function admit(q: Session, request: Input): Promise<EnqueueOutcome> {
  // An elapsed time bound invalidates a new start, not a prior submission.
  if (request.submissionId && request.expiresAt !== undefined) {
    const row = await q.first('SELECT ' + records.jobs + ' FROM ' + q.t.jobs +
      ' WHERE queue=? AND submission_id=?', [request.queue, request.submissionId])
    if (row) return { job: records.job(row), deduplicated: true, priorityBumped: false }
  }
  const fresh = pending(request, await q.now())
  for (let pass = 0; pass < 4; pass++) {
    if (await insertJobs(q, [fresh], true)) return { job: fresh, deduplicated: false, priorityBumped: false }
    if (fresh.submissionId) {
      const row = await q.first('SELECT ' + records.jobs + ' FROM ' + q.t.jobs +
        ' WHERE queue=? AND submission_id=?', [fresh.queue, fresh.submissionId])
      check(row, 'already_exists')
      return { job: records.job(row), deduplicated: true, priorityBumped: false }
    }
    check(fresh.dedupKey, 'already_exists')
    const row = await q.first('SELECT id,run_id FROM ' + q.t.jobs +
      " WHERE queue=? AND dedup_key=? AND status IN ('pending','retry_wait','running')",
    [fresh.queue, fresh.dedupKey])
    if (!row) continue // the previous owner just left the partial index
    const pair = await lockPair(q, String(row.id), row.run_id ? String(row.run_id) : undefined, false)
    if (!pair || pair.job.finishedAt !== undefined) continue
    const { job } = pair
    const now = await q.now()
    const priorityBumped = job.status !== 'running' && !expired(job, now) && fresh.priority > job.priority
    if (priorityBumped) {
      job.priority = fresh.priority
      if (job.status === 'pending') job.runAt = Math.min(job.runAt, fresh.runAt)
      job.updatedAt = now
      await q.change('UPDATE ' + q.t.jobs + ' SET priority=?,run_at=?,updated_at=? WHERE id=?',
        [job.priority, q.stamp(job.runAt), q.stamp(job.updatedAt), job.id])
      await q.wake()
    }
    return { job, deduplicated: true, priorityBumped }
  }
  throw new JobLoomError('already_exists')
}
