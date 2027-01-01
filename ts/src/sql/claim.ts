import type { Attempt, ClaimedJob, ResourceLimit, Run } from '../worker/domain.js'
import { check, deadline, instant, newId, normalizeClaim, TOKEN_MAX } from '../worker/validation.js'
import { lockPair } from './admission.js'
import type { Pair } from './admission.js'
import { clampGlobalLimit } from './configs.js'
import { marks } from './driver.js'
import type { Row, Session, Value } from './driver.js'
import * as records from './records.js'
import { time } from './records.js'
import { transition } from './runs.js'

type Request = ReturnType<typeof normalizeClaim>
const window = 64

async function candidates(
  q: Session,
  req: Request,
  cutoff: number,
  saturated: string[],
  blockedKeys: string[],
  after?: Row,
) {
  const id = 'j.id' + q.collation
  const args: Value[] = [req.queue, q.stamp(cutoff)]
  let sql = 'SELECT j.id,j.run_id,j.concurrency_key,j.priority,j.run_at FROM ' + q.t.jobs + ' j ' +
    "WHERE j.queue=? AND j.status IN ('pending','retry_wait') AND j.run_at<=? " +
    'AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM ' + q.t.runs + ' r WHERE r.id=j.run_id ' +
    "AND r.control_status='active' AND r.running_items<r.run_concurrency))"
  if (req.acceptedJobTypes?.length) {
    sql += ' AND j.job_type IN ' + marks(req.acceptedJobTypes.length)
    args.push(...req.acceptedJobTypes)
  }
  // Slot reservations are still local during preflight. Do not page through
  // every remaining member of a large Run whose quota this batch has filled.
  if (saturated.length) {
    sql += ' AND (j.run_id IS NULL OR j.run_id NOT IN ' + marks(saturated.length) + ')'
    args.push(...saturated)
  }
  if (blockedKeys.length) {
    sql += ' AND (j.concurrency_key IS NULL OR j.concurrency_key NOT IN ' + marks(blockedKeys.length) + ')'
    args.push(...blockedKeys)
  }
  if (after) {
    const priority = Number(after.priority), stamp = q.stamp(time(after.run_at))
    sql += ' AND (j.priority<? OR (j.priority=? AND (j.run_at>? OR (j.run_at=? AND ' + id + '>?))))'
    args.push(priority, priority, stamp, stamp, String(after.id))
  }
  sql += ' ORDER BY j.priority DESC,j.run_at,' + id + ' LIMIT ?'
  args.push(window)
  return q.rows(sql, args)
}

async function assign(q: Session, pair: Pair, req: Request, now: number): Promise<ClaimedJob> {
  const { job, parent } = pair
  const previous = job.status, ordinal = BigInt(job.fencingToken) + 1n
  const fencingToken = ordinal.toString(), until = deadline(now, req.leaseMs)
  const attempt: Attempt = {
    id: newId('att'), jobId: job.id, workerId: req.workerId, attemptNo: fencingToken,
    fencingToken, status: 'running', startedAt: now,
  }
  const owner = { jobId: job.id, attemptId: attempt.id, fencingToken }
  job.attempts++
  job.fencingToken = fencingToken
  job.activeAttemptId = attempt.id
  job.lockedBy = req.workerId
  job.lockedUntil = until
  job.startedAt ??= now
  job.updatedAt = now
  job.status = 'running'
  job.phase = undefined
  await q.change('UPDATE ' + q.t.jobs + " SET status='running',attempts=?,fencing_token=?,active_attempt_id=?," +
    'locked_by=?,locked_until=?,started_at=?,updated_at=?,phase=NULL WHERE id=? AND status=?',
  [job.attempts, fencingToken, attempt.id, req.workerId, q.stamp(until), q.stamp(job.startedAt), q.stamp(now), job.id, previous])
  await q.change('INSERT INTO ' + q.t.attempts +
    ' (id,job_id,attempt_no,fencing_token,worker_id,started_at) VALUES (?,?,?,?,?,?)',
  [attempt.id, job.id, fencingToken, fencingToken, req.workerId, q.stamp(now)])
  await transition(q, parent, previous, 'running', now)
  return { job, attempt, owner }
}

/** Candidate pages never pin the whole priority range. Acquire locks in
 * ResourceLimit -> Run -> Job -> Attempt order, rechecking quota, eligibility and time. */
export async function claim(q: Session, req: Request) {
  const out: ClaimedJob[] = []
  if (req.acceptedJobTypes?.length === 0) return out
  const cappedLimit = await clampGlobalLimit(q, req.queue, req.limit)
  if (cappedLimit <= 0) return out
  req = { ...req, limit: cappedLimit }
  const cutoff = await q.now()
  const chosen = new Map<string, Pair>(), saturated: string[] = []
  const blockedKeys: string[] = [], blockedKeySet = new Set<string>()
  const groups = new Map<string, { run: Run; reserved: number }>()
  const limits = new Map<string, { limit: ResourceLimit; running: number; picked: number; nextAt?: number } | null>()
  const blockKey = (ck: string) => {
    if (!blockedKeySet.has(ck)) {
      blockedKeySet.add(ck)
      if (blockedKeys.length < window) blockedKeys.push(ck)
    }
  }
  let after: Row | undefined
  while (chosen.size < req.limit) {
    const rows = await candidates(q, req, cutoff, saturated, blockedKeys, after)
    for (const row of rows) {
      if (chosen.has(String(row.id))) continue
      const ck = row.concurrency_key ? String(row.concurrency_key) : undefined
      if (ck && blockedKeySet.has(ck)) continue
      const group = row.run_id ? groups.get(String(row.run_id)) : undefined
      if (group && group.run.runningItems + group.reserved >= group.run.runConcurrency) continue
      let limitEntry: { limit: ResourceLimit; running: number; picked: number; nextAt?: number } | null = null
      if (ck) {
        if (!limits.has(ck)) {
          const lr = await q.first('SELECT ' + records.resourceLimits + ' FROM ' + q.t.resource_limits +
            ' WHERE resource_key=?' + q.lock(), [ck])
          if (!lr) {
            limits.set(ck, null)
          } else {
            const rl = records.resourceLimit(lr)
            let running = 0
            if (rl.maxConcurrency !== undefined) {
              running = Number((await q.one('SELECT count(*) AS n FROM ' + q.t.jobs +
                " WHERE concurrency_key=? AND status='running'", [ck])).n)
            }
            limits.set(ck, { limit: rl, running, picked: 0 })
          }
        }
        limitEntry = limits.get(ck) ?? null
        if (limitEntry) {
          const { limit: rl } = limitEntry
          if (rl.maxConcurrency !== undefined && limitEntry.running + limitEntry.picked >= rl.maxConcurrency) {
            blockKey(ck)
            continue
          }
          if (rl.minIntervalMs !== undefined) {
            const checkNow = await q.now()
            const gate = limitEntry.nextAt ?? rl.nextAllowedAt ?? 0
            if (gate > checkNow) {
              blockKey(ck)
              continue
            }
          }
        }
      }
      const pair = await lockPair(q, String(row.id), row.run_id ? String(row.run_id) : undefined, true)
      if (!pair) continue
      const { job, parent } = pair
      check(job.concurrencyKey === ck, 'invalid_state_transition')
      if ((job.status !== 'pending' && job.status !== 'retry_wait') || job.runAt > cutoff ||
        (parent && (parent.controlStatus !== 'active' || parent.runningItems >= parent.runConcurrency))) continue
      if (parent) {
        const entry = group ?? { run: parent, reserved: 0 }
        entry.reserved++
        groups.set(parent.id, entry)
        if (entry.run.runningItems + entry.reserved >= entry.run.runConcurrency && saturated.length < window) {
          saturated.push(parent.id)
        }
        pair.parent = entry.run // transition updates one shared locked summary
      }
      if (ck && limitEntry) {
        limitEntry.picked++
        if (limitEntry.limit.minIntervalMs !== undefined) {
          limitEntry.nextAt = instant(cutoff + limitEntry.limit.minIntervalMs)
          if (limitEntry.limit.minIntervalMs > 0) blockKey(ck)
        }
        if (limitEntry.limit.maxConcurrency !== undefined &&
            limitEntry.running + limitEntry.picked >= limitEntry.limit.maxConcurrency) {
          blockKey(ck)
        }
      }
      chosen.set(job.id, pair)
      if (chosen.size === req.limit) break
    }
    if (rows.length < window) break
    after = rows.at(-1)
  }
  if (!chosen.size) return out
  // Recheck eligibility against the locked clock and preflight the entire
  // batch before reserving any durable slot or inserting the first Attempt.
  const lockedAt = await q.now()
  for (const [id, { job }] of chosen) {
    if (job.runAt > lockedAt) { chosen.delete(id); continue }
    check(BigInt(job.fencingToken) < TOKEN_MAX && job.attempts < job.maxAttempts, 'invalid_state_transition')
  }
  const keyNext = new Map<string, { nextAt: number; now: number }>()
  for (const pair of chosen.values()) {
    const now = out.length ? await q.now() : lockedAt
    if (pair.job.runAt <= now) {
      out.push(await assign(q, pair, req, now))
      const ck = pair.job.concurrencyKey
      if (ck) {
        const entry = limits.get(ck)
        if (entry && entry.limit.minIntervalMs !== undefined) {
          keyNext.set(ck, { nextAt: instant(now + entry.limit.minIntervalMs), now })
        }
      }
    }
  }
  for (const [ck, { nextAt, now }] of keyNext) {
    await q.change('UPDATE ' + q.t.resource_limits + ' SET next_allowed_at=?,updated_at=? WHERE resource_key=?',
      [q.stamp(nextAt), q.stamp(now), ck])
  }
  return out
}
