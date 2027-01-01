import type { JobStatus } from '../types.js'
import type { Run, RunStore, SubmitRunRequest } from '../worker/domain.js'
import { finishHistory, finishPlan } from '../worker/dispatch.js'
import type { StoredTarget } from '../worker/dispatch.js'
import { validStart } from '../worker/governance.js'
import { applyRunTransition } from '../worker/run-state.js'
import { check, newId, normalizeRun, optional, TOKEN_MAX } from '../worker/validation.js'
import { admitTarget, insertJobs, pending, validateTarget } from './admission.js'
import type { Session } from './driver.js'
import * as records from './records.js'
import { SqlSchedules } from './schedules.js'

async function save(q: Session, r: Run, now: number) {
  r.updatedAt = now
  // Only nonterminal Runs enter save with a terminal result. Locking the
  // parent serializes the final pair of members, cancellation and replay.
  if (r.finishedAt !== undefined && r.terminalGeneration !== undefined) {
    const row = await q.one('SELECT on_finish_json FROM ' + q.t.runs + ' WHERE id=?', [r.id])
    const target = records.readJson(row.on_finish_json) as unknown as StoredTarget
    const { summary, payload } = finishPlan(r, target)
    r.terminalGeneration = summary.terminalGeneration
    const job = summary.outcome === 'enqueued' ? await admitTarget(q, target, now, payload) : undefined
    await q.change('INSERT INTO ' + q.t.run_finishes +
      ' (run_id,terminal_generation,status,total_items,completed_items,failed_items,cancelled_items,finished_at,job_id)' +
      ' VALUES (?,?,?,?,?,?,?,?,?)', [r.id, r.terminalGeneration, r.status, r.totalItems, r.completedItems,
      r.failedItems, r.cancelledItems, q.stamp(r.finishedAt), job?.jobId ?? null])
    const cutoff = BigInt(r.terminalGeneration) - 16n
    if (cutoff > 0n) await q.exec('DELETE FROM ' + q.t.run_finishes +
      ' WHERE run_id=? AND terminal_generation<=?', [r.id, cutoff.toString()])
  }
  await q.change('UPDATE ' + q.t.runs + ' SET status=?,control_status=?,running_items=?,completed_items=?,' +
    'failed_items=?,cancelled_items=?,started_at=?,finished_at=?,updated_at=?,terminal_generation=? WHERE id=?',
  [r.status, r.controlStatus, r.runningItems, r.completedItems, r.failedItems, r.cancelledItems,
    q.stamp(r.startedAt), q.stamp(r.finishedAt), q.stamp(now), r.terminalGeneration ?? '0', r.id])
}

/** Called with the parent row locked, in the same transaction as its member. */
export async function transition(q: Session, r: Run | undefined, from: JobStatus, to: JobStatus, now: number) {
  if (!r) return
  if (from === 'dead') check(BigInt(r.terminalGeneration ?? '0') < TOKEN_MAX, 'invalid_state_transition')
  applyRunTransition(r, from, to, now)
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
  if (input.onFinish) await validateTarget(q, input.onFinish)
  const now = await q.now()
  for (const item of input.items) validStart(item, now, !!source)
  const r: Run = {
    id: newId('run'), taskType: input.taskType, queue: input.queue, runConcurrency: input.runConcurrency,
    status: 'pending', controlStatus: 'active', totalItems: input.items.length, runningItems: 0,
    completedItems: 0, failedItems: 0, cancelledItems: 0, createdAt: now, updatedAt: now,
    parentRunId: source?.id, rerunKind: source?.kind, rerunReason: source?.reason, metadata: input.metadata,
  }
  if (input.onFinish) r.terminalGeneration = '0'
  await q.change('INSERT INTO ' + q.t.runs + ' (id,task_type,queue,parent_run_id,rerun_kind,rerun_reason,' +
    'run_concurrency,total_items,metadata_json,created_at,updated_at,on_finish_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
  [r.id, r.taskType, r.queue, r.parentRunId ?? null, r.rerunKind ?? null, r.rerunReason ?? null,
    r.runConcurrency, r.totalItems, source?.metadata ?? records.jsonText(r.metadata), q.stamp(now), q.stamp(now),
    input.onFinish ? JSON.stringify(input.onFinish) : null])
  await insertJobs(q, input.items.map(item => pending(item, now, r.id)), false, source?.payloads)
  return r
}

export abstract class SqlRuns extends SqlSchedules implements RunStore {
  /** Only the exact verified dispatch layout is opened by the SQL drivers. */
  readonly supportsRunFinish = true

  /** Status is a live left join; a missing target does not erase its association. */
  listRunFinishes(id: string) {
    return this.driver.run(false, async q => {
      await q.one('SELECT id FROM ' + q.t.runs + ' WHERE id=?', [id])
      const rows = await q.rows('SELECT f.run_id,CAST(f.terminal_generation AS TEXT) AS terminal_generation,' +
        'f.status,f.total_items,f.completed_items,f.failed_items,f.cancelled_items,f.finished_at,f.job_id,' +
        'j.status AS job_status FROM ' + q.t.run_finishes + ' f LEFT JOIN ' + q.t.jobs +
        ' j ON j.id=f.job_id WHERE f.run_id=? ORDER BY f.terminal_generation DESC LIMIT 16', [id])
      return finishHistory(rows.map(records.finish))
    })
  }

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
      if (target !== 'paused') await q.wake()
      return r
    })
  }

  pauseRun(id: string) { return this.#control(id, 'paused') }
  resumeRun(id: string) { return this.#control(id, 'active') }
  cancelRun(id: string) { return this.#control(id, 'cancelled') }
}
