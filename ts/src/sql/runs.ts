import type { JobStatus } from '../types.js'
import type { Run, RunStore, SubmitRunRequest } from '../worker/domain.js'
import { check, newId, normalizeRun, optional } from '../worker/validation.js'
import { insertJobs, pending } from './admission.js'
import type { Session } from './driver.js'
import * as records from './records.js'
import { SqlSchedules } from './schedules.js'

async function save(q: Session, r: Run, now: number) {
  r.updatedAt = now
  await q.change('UPDATE ' + q.t.runs + ' SET status=?,control_status=?,running_items=?,completed_items=?,' +
    'failed_items=?,cancelled_items=?,started_at=?,finished_at=?,updated_at=? WHERE id=?',
  [r.status, r.controlStatus, r.runningItems, r.completedItems, r.failedItems, r.cancelledItems,
    q.stamp(r.startedAt), q.stamp(r.finishedAt), q.stamp(now), r.id])
}

/** Called with the parent row locked, in the same transaction as its member. */
export async function transition(q: Session, r: Run | undefined, from: JobStatus, to: JobStatus, now: number) {
  if (!r) return
  if (from === 'running') r.runningItems--
  if (from === 'dead') r.failedItems--
  switch (to) {
    case 'running': r.runningItems++; r.startedAt ??= now; break
    case 'completed': r.completedItems++; break
    case 'dead': r.failedItems++; break
    case 'cancelled': r.cancelledItems++; break
  }
  if (r.completedItems + r.failedItems + r.cancelledItems === r.totalItems) {
    r.finishedAt = now
    r.status = r.controlStatus === 'cancelled' ? 'cancelled' :
      r.completedItems === r.totalItems ? 'completed' : r.completedItems ? 'partial_failed' : 'failed'
  } else {
    r.finishedAt = undefined
    r.status = r.startedAt === undefined ? 'pending' : 'running'
  }
  await save(q, r, now)
}

interface Source {
  id: string
  kind: Run['rerunKind']
  reason?: string
  payloads: string[]
  metadata?: string
}

async function create(q: Session, input: ReturnType<typeof normalizeRun>, source?: Source): Promise<Run> {
  const now = await q.now()
  const r: Run = {
    id: newId('run'), taskType: input.taskType, queue: input.queue, runConcurrency: input.runConcurrency,
    status: 'pending', controlStatus: 'active', totalItems: input.items.length, runningItems: 0,
    completedItems: 0, failedItems: 0, cancelledItems: 0, createdAt: now, updatedAt: now,
    parentRunId: source?.id, rerunKind: source?.kind, rerunReason: source?.reason, metadata: input.metadata,
  }
  await q.change('INSERT INTO ' + q.t.runs + ' (id,task_type,queue,parent_run_id,rerun_kind,rerun_reason,' +
    'run_concurrency,total_items,metadata_json,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
  [r.id, r.taskType, r.queue, r.parentRunId ?? null, r.rerunKind ?? null, r.rerunReason ?? null,
    r.runConcurrency, r.totalItems, source?.metadata ?? records.jsonText(r.metadata), q.stamp(now), q.stamp(now)])
  await insertJobs(q, input.items.map(item => pending(item, now, r.id)), false, source?.payloads)
  return r
}

export abstract class SqlRuns extends SqlSchedules implements RunStore {
  async submitRun(request: SubmitRunRequest) {
    const input = normalizeRun(request)
    return this.driver.run(true, q => create(q, input))
  }

  #copy(id: string, kind: 'clone' | 'failed', reason?: string) {
    return this.driver.run(true, async q => {
      const parent = await q.one('SELECT ' + records.runs + ' FROM ' + q.t.runs + ' WHERE id=?' + q.lock(), [id])
      const r = records.run(parent)
      const rows = await q.rows('SELECT ' + records.jobs + ' FROM ' + q.t.jobs +
        ' WHERE run_id=?' + (kind === 'failed' ? " AND status='dead'" : '') + ' ORDER BY id' + q.collation + q.lock(), [id])
      check(rows.length)
      const items = rows.map(records.job)
      const input = normalizeRun({
        taskType: r.taskType, queue: r.queue, runConcurrency: r.runConcurrency, metadata: r.metadata,
        maxAttempts: items[0]!.maxAttempts, items,
      })
      // Copy original JSON text, not re-encoded JS Numbers from another SDK.
      return create(q, input, {
        id, kind, reason: optional(reason), payloads: rows.map(row => String(row.payload_json)),
        metadata: parent.metadata_json === null ? undefined : String(parent.metadata_json),
      })
    })
  }

  rerunFailed(id: string, reason?: string) { return this.#copy(id, 'failed', reason) }
  cloneRun(id: string, reason?: string) { return this.#copy(id, 'clone', reason) }

  #control(id: string, target: Run['controlStatus']) {
    return this.driver.run(true, async q => {
      const r = records.run(await q.one('SELECT ' + records.runs + ' FROM ' + q.t.runs + ' WHERE id=?' + q.lock(), [id]))
      check(r.finishedAt === undefined && target !== r.controlStatus, 'invalid_state_transition')
      r.controlStatus = target
      const now = await q.now()
      if (target === 'cancelled') {
        // All members share this locked Run. Invalidate Jobs before touching
        // their Attempts, and never rewrite already-terminal members.
        const cancelled = await q.exec('UPDATE ' + q.t.jobs + " SET status='cancelled',active_attempt_id=NULL," +
          'locked_by=NULL,locked_until=NULL,finished_at=?,updated_at=?,fencing_token=CASE WHEN ' +
          'fencing_token<9223372036854775807 THEN fencing_token+1 ELSE fencing_token END ' +
          "WHERE run_id=? AND status IN ('pending','retry_wait','running')", [q.stamp(now), q.stamp(now), id])
        const lost = await q.exec('UPDATE ' + q.t.attempts + " SET status='lost',finished_at=? WHERE status='running' " +
          'AND job_id IN (SELECT id FROM ' + q.t.jobs + ' WHERE run_id=?)', [q.stamp(now), id])
        check(lost === r.runningItems && cancelled === r.totalItems - r.completedItems - r.failedItems - r.cancelledItems,
          'invalid_state_transition')
        r.status = 'cancelled'
        r.runningItems = 0
        r.cancelledItems += cancelled
        r.finishedAt = now
      }
      await save(q, r, now)
      return r
    })
  }

  pauseRun(id: string) { return this.#control(id, 'paused') }
  resumeRun(id: string) { return this.#control(id, 'active') }
  cancelRun(id: string) { return this.#control(id, 'cancelled') }
}
