import type { Attempt, ClaimedJob, ResourceLimit, Run } from '../worker/domain.js'
import { claimBudget, executionDeadline, expired, gateOpen } from '../worker/governance.js'
import { check, compare, deadline, newId, normalizeClaim, TOKEN_MAX } from '../worker/validation.js'
import type { Pair } from './admission.js'
import { clampGlobalLimit } from './configs.js'
import { marks } from './driver.js'
import type { Session, Value } from './driver.js'
import * as records from './records.js'
import { transition } from './runs.js'

type Request = ReturnType<typeof normalizeClaim>
interface Candidate {
  id: string
  key?: string
  runId?: string
  priority: number
  runAt: number
}

export interface ClaimScan {
  previous?: { head: string; after: Candidate }
  next?: ClaimScan['previous']
}

async function candidates(q: Session, req: Request, now: number, limit: number,
  { key, excludeRun, after }: { key?: string | null; excludeRun?: string; after?: Candidate } = {}) {
  const args: Value[] = [req.queue, q.stamp(now), q.stamp(now)]
  let sql = 'SELECT j.id,j.run_id,j.concurrency_key,j.priority,j.run_at FROM ' + q.t.jobs + ' j ' +
    "WHERE j.queue=? AND j.status IN ('pending','retry_wait') AND j.run_at<=? " +
    'AND (j.expires_at IS NULL OR j.expires_at>?) ' +
    'AND NOT EXISTS (SELECT 1 FROM ' + q.t.queue_pauses + ' p WHERE p.queue=j.queue AND p.job_type=j.job_type) ' +
    'AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM ' + q.t.runs + ' r WHERE r.id=j.run_id ' +
    "AND r.control_status='active' AND r.finished_at IS NULL AND r.running_items<r.run_concurrency))"
  if (req.acceptedJobTypes?.length) {
    sql += ' AND j.job_type IN ' + marks(req.acceptedJobTypes.length)
    args.push(...req.acceptedJobTypes)
  }
  if (excludeRun) {
    sql += ' AND (j.run_id IS NULL OR j.run_id<>?)'
    args.push(excludeRun)
  }
  if (key === null) sql += ' AND j.concurrency_key IS NULL'
  else if (key !== undefined) {
    sql += ' AND j.concurrency_key' + q.collation + '=?'
    args.push(key)
  }
  if (after) {
    sql += ' AND (j.priority<? OR (j.priority=? AND (j.run_at,j.id' + q.collation + ')>(?,?)))'
    args.push(after.priority, after.priority, q.stamp(after.runAt), after.id)
  }
  sql += ' ORDER BY j.priority DESC,j.run_at,j.id' + q.collation + ' LIMIT ?'
  args.push(limit)
  return (await q.rows(sql, args)).map((r): Candidate => ({
    id: String(r.id), key: r.concurrency_key === null ? undefined : String(r.concurrency_key),
    runId: r.run_id === null ? undefined : String(r.run_id), priority: Number(r.priority), runAt: records.time(r.run_at),
  }))
}

interface Discovery {
  rows: Candidate[]
  prefix: number
  alternate?: boolean
  continuation?: boolean
}

/** Re-read half a budget in strict priority order. For a homogeneous A
 * prefix seek at most 24 alternate streams in jobs_key_claim; never rank an
 * incomplete key inventory. High cardinality gets a bounded priority cursor
 * instead, valid only while the same head and its closed gate are re-proven. */
async function discover(q: Session, req: Request, now: number, scan: ClaimScan): Promise<Discovery> {
  const page = claimBudget(req.limit) / 2
  const rows = await candidates(q, req, now, page)
  const result = { rows, prefix: rows.length }
  if (rows.length < page) return result
  const first = rows[0]!, parent = first.runId
  if (!first.key) {
    // An unkeyed Run with few free slots can fill the entire priority page.
    if (parent && rows.every(row => row.runId === parent && !row.key)) {
      rows.push(...await candidates(q, req, now, page, { excludeRun: parent }))
    }
    return result
  }
  if (!rows.every(row => row.key === first.key)) return result
  const col = 'concurrency_key' + q.collation
  const keys: (string | null)[] = [null]
  while (keys.length <= 24) {
    const last = keys.at(-1)
    const next = await q.first('SELECT concurrency_key FROM ' + q.t.jobs +
      " WHERE queue=? AND status IN ('pending','retry_wait') AND " + col +
      (last ? '>?' : ' IS NOT NULL') + ' ORDER BY ' + col + ' LIMIT 1', last ? [req.queue, last] : [req.queue])
    if (!next) {
      const heads: Candidate[] = []
      for (const key of keys) {
        if (key !== first.key) heads.push(...await candidates(q, req, now, 1, { key }))
      }
      rows.push(...heads.sort((a, b) => b.priority - a.priority || a.runAt - b.runAt || compare(a.id, b.id)))
      return { ...result, alternate: true }
    }
    keys.push(String(next.concurrency_key))
  }
  const prior = scan.previous
  const after = prior?.head === first.id && prior.after.key === first.key ? prior.after : rows.at(-1)
  rows.push(...await candidates(q, req, now, page, { after }))
  return { ...result, continuation: true }
}

interface Gate {
  limit: ResourceLimit
  running: number
  next?: number
}

/** The advisory lock protects absence, the row lock serializes reservations.
 * Both classes are completely acquired in byte order before locking any Run. */
async function lockGates(q: Session, rows: Candidate[]) {
  const keys = [...new Set(rows.flatMap(row => row.key ? [row.key] : []))].sort(compare)
  const gates = new Map<string, Gate>()
  if (!keys.length) return gates
  if (q.pg) {
    // Keep the blocking calls outside the ordered subquery. Batch the OID-
    // seeded shared locks even when none of the candidate keys has a row.
    // Only a subsequent statement can observe an insert we waited behind.
    const values = keys.map(() => '(?::text)').join(',')
    await q.exec('SELECT pg_advisory_xact_lock_shared(hashtextextended(k,to_regclass(?)::oid::bigint))' +
      ' FROM (SELECT k FROM (VALUES ' + values + ') AS resource(k) ORDER BY k COLLATE "C") AS ordered_keys',
    [q.t.resource_limits, ...keys])
  }
  const limits = await q.rows('SELECT ' + records.resourceLimits + ' FROM ' + q.t.resource_limits +
    ' WHERE resource_key IN ' + marks(keys.length) + ' ORDER BY resource_key' + q.collation + q.lock(), keys)
  const counted: string[] = []
  for (const row of limits) {
    const limit = records.resourceLimit(row)
    gates.set(limit.resourceKey, { limit, running: 0 })
    if (limit.maxConcurrency !== undefined) counted.push(limit.resourceKey)
  }
  if (counted.length) {
    const running = await q.rows('SELECT concurrency_key,count(*) AS n FROM ' + q.t.jobs +
      " WHERE status='running' AND concurrency_key IN " + marks(counted.length) + ' GROUP BY concurrency_key', counted)
    for (const row of running) gates.get(String(row.concurrency_key))!.running = Number(row.n)
  }
  return gates
}

async function lockParents(q: Session, rows: Candidate[]) {
  const ids = [...new Set(rows.flatMap(row => row.runId ? [row.runId] : []))]
  const parents = new Map<string, Run>()
  if (ids.length) {
    const runs = await q.rows('SELECT ' + records.runs + ' FROM ' + q.t.runs +
      ' WHERE id IN ' + marks(ids.length) + ' ORDER BY id' + q.collation + q.lock(true), ids)
    for (const row of runs) parents.set(String(row.id), records.run(row))
  }
  return parents
}

async function assign(q: Session, { job, parent }: Pair, req: Request, now: number): Promise<ClaimedJob | undefined> {
  const previous = job.status, fencingToken = (BigInt(job.fencingToken) + 1n).toString()
  const attempt: Attempt = {
    id: newId('att'), jobId: job.id, workerId: req.workerId, attemptNo: fencingToken,
    fencingToken, status: 'running', startedAt: now, executionDeadline: executionDeadline(job, now),
  }
  const owner = { jobId: job.id, attemptId: attempt.id, fencingToken }
  job.attempts++
  job.fencingToken = fencingToken
  job.activeAttemptId = attempt.id
  job.lockedBy = req.workerId
  job.lockedUntil = Math.min(deadline(now, req.leaseMs), attempt.executionDeadline ?? Infinity)
  job.startedAt ??= now
  job.updatedAt = now
  job.status = 'running'
  job.phase = undefined
  const changed = await q.exec('UPDATE ' + q.t.jobs + " SET status='running',attempts=?,fencing_token=?,active_attempt_id=?," +
    'locked_by=?,locked_until=?,started_at=?,updated_at=?,phase=NULL WHERE id=? AND status=?' +
    ' AND (expires_at IS NULL OR expires_at>' + q.live + ')',
  [job.attempts, fencingToken, attempt.id, req.workerId, q.stamp(job.lockedUntil), q.stamp(job.startedAt),
    q.stamp(now), job.id, previous])
  if (!changed) return // start expiry elapsed while the statement was in flight
  await q.change('INSERT INTO ' + q.t.attempts +
    ' (id,job_id,attempt_no,fencing_token,worker_id,started_at,execution_deadline) VALUES (?,?,?,?,?,?,?)',
  [attempt.id, job.id, fencingToken, fencingToken, req.workerId, q.stamp(now), q.stamp(attempt.executionDeadline)])
  await transition(q, parent, previous, 'running', now)
  return { job, attempt, owner }
}

/** Locate without reserving; never acquire a resource after a Run/Job. Quota
 * preflight shares parent snapshots and includes earlier picks in the batch. */
export async function claim(q: Session, req: Request, scan: ClaimScan) {
  scan.next = undefined
  const out: ClaimedJob[] = []
  if (req.acceptedJobTypes?.length === 0) return out
  const limit = await clampGlobalLimit(q, req.queue, req.limit)
  if (limit <= 0) return out
  await q.advisory('queue_pauses', req.queue, true)
  if (await q.first('SELECT id FROM ' + q.t.queue_pauses + ' WHERE queue=? AND job_type IS NULL', [req.queue])) return out
  const { rows, prefix, alternate, continuation } = await discover(q, req, await q.now(), scan)
  if (!rows.length) return out
  const gates = await lockGates(q, rows)
  const parents = await lockParents(q, rows)
  const reserved = new Map<string, number>(), chosen: Pair[] = []
  const cutoff = await q.now()
  const first = rows[0]!, headGate = first.key && gates.get(first.key)
  const blocked = headGate && !gateOpen(headGate.limit, headGate.running, cutoff)
  let unseenTail = false
  for (const [i, row] of rows.entries()) {
    if (unseenTail || (i >= prefix && (alternate || continuation) && !blocked)) break
    const gate = row.key ? gates.get(row.key) : undefined
    if (gate && !gateOpen(gate.limit, gate.running, cutoff, gate.next)) continue
    // Only a closed resource excludes the entire stream. Once its head is
    // eligible, even a skipped Run/Job lock or stale row leaves a successor
    // that may outrank the next stream. Yield rather than guessing its rank.
    unseenTail = alternate === true && i >= prefix
    const parent = row.runId ? parents.get(row.runId) : undefined
    if (row.runId && (!parent || parent.controlStatus !== 'active' || parent.finishedAt !== undefined ||
        parent.runningItems + (reserved.get(parent.id) ?? 0) >= parent.runConcurrency)) continue
    const locked = await q.first('SELECT ' + records.jobs + ' FROM ' + q.t.jobs +
      ' WHERE id=?' + q.lock(true), [row.id])
    if (!locked) continue
    const job = records.job(locked)
    check(job.runId === row.runId && job.concurrencyKey === row.key, 'invalid_state_transition')
    if (job.queue !== req.queue || job.priority !== row.priority || job.runAt !== row.runAt ||
      (job.status !== 'pending' && job.status !== 'retry_wait') || job.runAt > cutoff || expired(job, cutoff)) continue
    if (gate) {
      gate.running++
      if (gate.limit.minIntervalMs) gate.next = deadline(cutoff, gate.limit.minIntervalMs)
    }
    if (parent) reserved.set(parent.id, (reserved.get(parent.id) ?? 0) + 1)
    chosen.push({ job, parent })
    if (chosen.length >= limit) break
  }
  if (!chosen.length) {
    if (continuation && blocked && rows.length > prefix && rows.every(row => row.key === first.key)) {
      scan.next = { head: first.id, after: rows.at(-1)! }
    }
    return out
  }
  const lockedAt = await q.now()
  deadline(lockedAt, req.leaseMs)
  for (const { job } of chosen) {
    if (expired(job, lockedAt)) continue
    check(BigInt(job.fencingToken) < TOKEN_MAX && job.attempts < job.maxAttempts, 'invalid_state_transition')
    executionDeadline(job, lockedAt)
  }
  for (const pair of chosen) {
    const now = pair === chosen[0] ? lockedAt : await q.now()
    const { job } = pair
    if (job.runAt > now || expired(job, now)) continue
    const gate = job.concurrencyKey && gates.get(job.concurrencyKey)
    if (gate && !gateOpen(gate.limit, gate.running - 1, now)) continue
    const assigned = await assign(q, pair, req, now)
    if (!assigned) continue
    out.push(assigned)
    if (gate && gate.limit.minIntervalMs) {
      await q.change('UPDATE ' + q.t.resource_limits + ' SET next_allowed_at=?,updated_at=? WHERE resource_key=?',
        [q.stamp(deadline(now, gate.limit.minIntervalMs)), q.stamp(now), gate.limit.resourceKey])
    }
  }
  return out
}
