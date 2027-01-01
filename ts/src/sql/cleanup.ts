import type { JobStatus, RunStatus } from '../types.js'
import type { LeaderGuard } from '../worker/domain.js'
import { elapsed, memberBudget, removable, removableGroup } from '../worker/retention.js'
import type { CleanupReport, Plan } from '../worker/retention.js'
import { check } from '../worker/validation.js'
import { marks } from './driver.js'
import type { Row, Session } from './driver.js'
import { lockMaintenance } from './leader.js'
import { time } from './records.js'

// NULL cutoffs match no timestamps. Do not clamp a negative cutoff to the epoch.
function cutoff(q: Session, now: number, window: number) {
  return window && now >= window ? q.stamp(now - window) : null
}

const columns = 'id,status,submission_id,finished_at'
function job(row: Row) {
  return {
    status: row.status as JobStatus,
    finishedAt: row.finished_at === null ? undefined : time(row.finished_at),
    submissionId: row.submission_id === null ? undefined : String(row.submission_id),
  }
}

async function standalone(q: Session, p: Plan) {
  const before = await q.now()
  const rows = await q.rows('SELECT ' + columns + ' FROM ' + q.t.jobs +
    " WHERE run_id IS NULL AND status IN ('completed','dead','cancelled')" +
    " AND ((status='dead' AND finished_at<=?) OR (status<>'dead' AND finished_at<=?))" +
    ' AND (submission_id IS NULL OR finished_at<=?) ORDER BY finished_at,id LIMIT ?' + q.lock(true),
  [cutoff(q, before, p.deadMs), cutoff(q, before, p.jobsMs), cutoff(q, before, p.receiptsMs), p.limit])
  if (!rows.length) return 0
  const now = await q.now()
  const ids = rows.filter(row => removable(job(row), now, p)).map(row => String(row.id))
  // The namespace's FK cascades to all retained Attempts. Receipts are on Jobs.
  return ids.length ? q.exec('DELETE FROM ' + q.t.jobs + ' WHERE run_id IS NULL AND id IN ' + marks(ids.length), ids) : 0
}

async function groups(q: Session, p: Plan, report: CleanupReport) {
  const before = await q.now()
  // Filter protected DLQs before LIMIT. Lock parents before examining members;
  // a missing or SKIP LOCKED child must protect the entire membership.
  const runs = await q.rows('SELECT r.id,r.status,r.finished_at,r.running_items,r.total_items,' +
    'r.completed_items,r.failed_items,r.cancelled_items FROM ' + q.t.runs + ' r' +
    " WHERE r.status IN ('completed','cancelled','failed','partial_failed')" +
    ' AND r.running_items=0 AND r.total_items BETWEEN 1 AND ? AND r.finished_at<=?' +
    ' AND (r.failed_items=0 OR r.finished_at<=?)' +
    ' AND (r.finished_at<=? OR NOT EXISTS (SELECT 1 FROM ' + q.t.jobs +
    ' WHERE run_id=r.id AND submission_id IS NOT NULL))' +
    ' ORDER BY r.finished_at,r.id LIMIT ?' + q.lock(true),
  [memberBudget, cutoff(q, before, p.jobsMs), cutoff(q, before, p.deadMs), cutoff(q, before, p.receiptsMs), p.limit])
  let budget = memberBudget
  for (const row of runs) {
    const run = {
      status: row.status as RunStatus, finishedAt: time(row.finished_at), runningItems: Number(row.running_items),
      totalItems: Number(row.total_items), completedItems: Number(row.completed_items),
      failedItems: Number(row.failed_items), cancelledItems: Number(row.cancelled_items),
    }
    if (run.totalItems > budget) continue
    const id = String(row.id)
    const members = await q.rows('SELECT ' + columns + ' FROM ' + q.t.jobs +
      ' WHERE run_id=? ORDER BY id' + q.collation + ' LIMIT ?' + q.lock(true), [id, run.totalItems + 1])
    if (!removableGroup(run, members.map(job), await q.now(), p)) continue
    // Distinguish a corrupt summary plus a locked extra row from a complete
    // group. A locked parent also serializes clone, retry and Run cancellation.
    const count = await q.one('SELECT count(*) AS n FROM ' + q.t.jobs + ' WHERE run_id=?', [id])
    if (Number(count.n) !== run.totalItems) continue
    const removed = await q.exec('DELETE FROM ' + q.t.jobs + ' WHERE run_id=?', [id])
    check(removed === run.totalItems, 'invalid_state_transition')
    await q.change('DELETE FROM ' + q.t.runs + ' WHERE id=?', [id])
    report.jobs += removed
    report.runs++
    budget -= removed
    if (!budget) break
  }
}

async function history(q: Session, p: Plan) {
  const rows = await q.rows('SELECT sr.id,sr.finished_at FROM ' + q.t.schedule_runs +
    " sr WHERE sr.status<>'running' AND sr.locked_until IS NULL AND sr.finished_at<=?" +
    ' AND NOT EXISTS (SELECT 1 FROM ' + q.t.schedules + ' s WHERE s.id=sr.schedule_id AND s.running_run_id=sr.id)' +
    ' ORDER BY sr.finished_at,sr.id LIMIT ?' + q.lock(true), [cutoff(q, await q.now(), p.scheduleRunsMs), p.limit])
  if (!rows.length) return 0
  const now = await q.now()
  const ids = rows.filter(row => elapsed(time(row.finished_at), now, p.scheduleRunsMs)).map(row => String(row.id))
  return ids.length ? q.exec('DELETE FROM ' + q.t.schedule_runs + ' WHERE id IN ' + marks(ids.length), ids) : 0
}

/** Do not infer registration identity from worker_id or started_at alone:
 * upsert can preserve both. Lock a bounded expiry page and compare its proof. */
async function workers(q: Session, p: Plan) {
  const rows = await q.rows('SELECT worker_id,started_at,last_heartbeat_at,expires_at,updated_at FROM ' + q.t.workers +
    ' WHERE expires_at<=? ORDER BY expires_at,worker_id' + q.collation + ' LIMIT ?' + q.lock(true),
  [cutoff(q, await q.now(), p.workersMs), p.limit])
  let removed = 0
  for (const row of rows) {
    removed += await q.exec('DELETE FROM ' + q.t.workers +
      ' WHERE worker_id=? AND started_at=? AND last_heartbeat_at=? AND expires_at=? AND updated_at=?' +
      ' AND last_heartbeat_at<=expires_at AND expires_at<=?',
    [String(row.worker_id), q.stamp(time(row.started_at)), q.stamp(time(row.last_heartbeat_at)),
      q.stamp(time(row.expires_at)), q.stamp(time(row.updated_at)), cutoff(q, await q.now(), p.workersMs)])
  }
  return removed
}

/** The caller owns one BEGIN IMMEDIATE or PostgreSQL write transaction. */
export async function cleanup(q: Session, p: Plan, proof?: LeaderGuard): Promise<CleanupReport> {
  const until = await lockMaintenance(q, proof)
  const report = { jobs: 0, runs: 0, scheduleRuns: 0, workers: 0 }
  if (p.jobsMs) await groups(q, p, report)
  if (p.jobsMs || p.deadMs) report.jobs += await standalone(q, p)
  if (p.scheduleRunsMs) report.scheduleRuns = await history(q, p)
  if (p.workersMs) report.workers = await workers(q, p)
  // Roll back the entire pass if the term elapsed during a deletion.
  if (until !== undefined) check(until > await q.now() && !proof?.lost.aborted, 'fencing_mismatch')
  return report
}
