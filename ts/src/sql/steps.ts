import { isOrdinal } from '../ordinal.js'
import { MAX_STEPS } from '../step-wire.js'
import type { JobOwner } from '../worker/domain.js'
import { recordReuse, stepCapacity, stepIdentity, stepOwner, stepValue } from '../worker/steps.js'
import type { JobStep, StepReader, StepStore } from '../worker/steps.js'
import { check, text } from '../worker/validation.js'
import type { Session } from './driver.js'
import { time } from './records.js'
import { SqlRuns } from './runs.js'

/** The Job row serializes the complete archive, including absent keys and
 * shared quotas. Read Attempt and archive in separate fresh statements after
 * any PG lock wait. Never take a parent Run lock from this path. */
async function locked(q: Session, owner: JobOwner, key: string) {
  // SELECT FOR UPDATE alone does not refresh a REPEATABLE READ snapshot:
  // another writer can add a step without modifying the locked Job row.
  if (q.pg) await q.exec('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
  const { jobId, attemptId, fencingToken } = owner
  const job = await q.one('SELECT status,active_attempt_id,CAST(fencing_token AS TEXT) AS token,locked_until FROM ' +
    q.t.jobs + ' WHERE id=?' + q.lock(), [jobId])
  check(job.status === 'running' && job.active_attempt_id === attemptId && job.token === fencingToken, 'fencing_mismatch')
  const row = await q.one('SELECT CAST(attempt_no AS TEXT) AS attempt_no,execution_deadline FROM ' + q.t.attempts +
    " WHERE job_id=? AND id=? AND fencing_token=? AND status='running'" + q.lock(),
  [jobId, attemptId, fencingToken], 'fencing_mismatch')
  const attempt = row.attempt_no
  check(isOrdinal(attempt) && attempt !== '0', 'invalid_state_transition')
  const until = Math.min(time(job.locked_until), row.execution_deadline === null ? Infinity : time(row.execution_deadline))
  const live = async () => {
    const now = await q.now()
    check(until > now, 'fencing_mismatch')
    return now
  }
  await live()
  const entry = await q.first('SELECT result_json,label,size_bytes,CAST(committed_attempt AS TEXT) AS committed,' +
    'CAST(reused_attempt AS TEXT) AS reused FROM ' + q.t.job_steps +
    ' WHERE job_id=? AND step_key=?' + q.lock(), [jobId, key])
  const now = await live()
  return { jobId, attempt, now, until, live, entry }
}

export abstract class SqlSteps extends SqlRuns implements StepReader, StepStore {
  /** Load exact JSON text under the current owner, updating only a later reuse. */
  async loadStep(owner: JobOwner, key: string) {
    const proof = stepOwner(owner)
    stepIdentity(key)
    return this.driver.run(true, async q => {
      const { jobId, attempt, now, until, live, entry } = await locked(q, proof, key)
      if (!entry) return undefined
      const raw = entry.result_json
      check(typeof raw === 'string' && stepValue(raw, true).sizeBytes === Number(entry.size_bytes), 'invalid_state_transition')
      const previous = entry.reused ?? entry.committed
      check(typeof previous === 'string', 'invalid_state_transition')
      if (recordReuse(attempt, previous)) {
        await q.change('UPDATE ' + q.t.job_steps + ' SET reused_attempt=?,reused_at=?' +
          ' WHERE job_id=? AND step_key=? AND ?>' + q.live,
        [attempt, q.stamp(now), jobId, key, q.stamp(until)], 'fencing_mismatch')
        await live()
      }
      return raw
    })
  }

  /** Validate identity, replay and aggregate limits under a single Job lock. */
  async commitStep(owner: JobOwner, key: string, resultJson: string, label?: string) {
    const proof = stepOwner(owner)
    stepIdentity(key, label)
    const { sizeBytes } = stepValue(resultJson)
    await this.driver.run(true, async q => {
      const { jobId, attempt, until, live, entry } = await locked(q, proof, key)
      if (entry) {
        check(entry.result_json === resultJson && entry.label === (label ?? null), 'invalid_state_transition')
        return
      }
      const usage = await q.one('SELECT count(*) AS n,COALESCE(sum(size_bytes),0) AS bytes FROM ' +
        q.t.job_steps + ' WHERE job_id=?', [jobId])
      const now = await live()
      const ordinal = stepCapacity(Number(usage.n), Number(usage.bytes), sizeBytes)
      await q.change('INSERT INTO ' + q.t.job_steps +
        ' (job_id,step_key,ordinal,label,result_json,size_bytes,committed_attempt,committed_at)' +
        ' SELECT ?,?,?,?,?,?,?,? WHERE ?>' + q.live,
      [jobId, key, ordinal, label ?? null, resultJson, sizeBytes, attempt, q.stamp(now), q.stamp(until)], 'fencing_mismatch')
      await live()
    })
  }

  /** The same snapshot distinguishes absent, present-empty and populated.
   * Select only metadata, without reading a key or result into the SDK. */
  async listJobSteps(jobId: string) {
    text(jobId)
    return this.driver.run(false, async q => {
      const rows = await q.rows('SELECT s.ordinal,s.label,s.size_bytes,s.committed_at,s.reused_at,' +
        'CAST(s.committed_attempt AS TEXT) AS committed,CAST(s.reused_attempt AS TEXT) AS reused' +
        ' FROM ' + q.t.jobs + ' j LEFT JOIN ' + q.t.job_steps +
        ' s ON s.job_id=j.id WHERE j.id=? ORDER BY s.ordinal LIMIT ?', [jobId, MAX_STEPS + 1])
      check(rows.length <= MAX_STEPS, 'invalid_state_transition')
      const steps: JobStep[] = []
      for (const row of rows) {
        if (row.ordinal === null) continue
        check(isOrdinal(row.committed) && (row.reused === null || isOrdinal(row.reused)), 'invalid_state_transition')
        steps.push({
          ordinal: Number(row.ordinal), sizeBytes: Number(row.size_bytes),
          committedAttempt: row.committed, committedAt: time(row.committed_at),
          ...(row.label !== null && { label: String(row.label) }),
          ...(row.reused !== null && { reusedAttempt: row.reused, reusedAt: time(row.reused_at) }),
        })
      }
      return { jobId, present: !!rows.length, steps }
    })
  }
}
