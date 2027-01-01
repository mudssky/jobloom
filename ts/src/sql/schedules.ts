import { normalizeSchedule } from '../worker/calendar.js'
import { normalizeTimezone } from '../timezone.js'
import type {
  ScheduleClaim, ScheduleDef, ScheduleOwner, ScheduleResult, ScheduleRun, ScheduleStore,
} from '../worker/domain.js'
import { check, deadline, instant, integer, INT_MAX, newId, optional, text } from '../worker/validation.js'
import type { Session, Value } from './driver.js'
import { lockLeader } from './leader.js'
import { definition, SqlDispatch, trimHistory } from './dispatch.js'
import { publicState } from '../worker/dispatch.js'
import * as records from './records.js'

async function live(q: Session, owner: ScheduleOwner) {
  await definition(q, owner.scheduleId)
  const run = records.execution(await q.one('SELECT ' + records.executions + ' FROM ' + q.t.schedule_runs +
    " WHERE id=? AND schedule_id=? AND instance_id=? AND status='running'" + q.lock(),
  [owner.runId, owner.scheduleId, owner.instanceId], 'fencing_mismatch'))
  const now = await q.now()
  check(run.lockedUntil! > now, 'fencing_mismatch')
  return { run, now }
}

async function settle(q: Session, run: ScheduleRun, result: ScheduleResult, now: number, expired = false) {
  const duration = Math.max(0, now - run.startedAt)
  const summary = result.summary ?? null, message = result.errorMessage ?? null
  await q.change('UPDATE ' + q.t.schedule_runs +
    ' SET status=?,summary=?,error_message=?,locked_until=NULL,finished_at=?,duration_ms=? ' +
    "WHERE id=? AND schedule_id=? AND instance_id=? AND status='running' AND locked_until" + (expired ? '<=' : '>') + q.live,
  [result.status, summary, message, q.stamp(now), duration, run.id, run.scheduleId, run.instanceId], 'fencing_mismatch')

  const failures = result.status === 'completed' ? '0' :
    result.status === 'failed' ? 'consecutive_failures+1' : 'consecutive_failures'
  await q.change('UPDATE ' + q.t.schedules +
    ' SET running_run_id=CASE WHEN running_run_id=? THEN NULL ELSE running_run_id END,' +
    'last_run_at=?,last_duration_ms=?,last_status=?,last_summary=?,last_error=?,updated_at=?,consecutive_failures=' +
    failures + ' WHERE id=?',
  [run.id, q.stamp(now), duration, result.status, summary, message, q.stamp(now), run.scheduleId])
  await trimHistory(q, run.scheduleId)
  return { ...run, ...result, finishedAt: now, durationMs: duration, lockedUntil: undefined }
}

export abstract class SqlSchedules extends SqlDispatch implements ScheduleStore {
  async upsertSchedule(input: ScheduleDef, initialNext?: number, expectedRevision?: number) {
    const def = normalizeSchedule(input)
    if (initialNext !== undefined) instant(initialNext)
    if (expectedRevision !== undefined) integer(expectedRevision, 0)
    return this.driver.run(true, async q => {
      const values: Value[] = [def.name, def.description ?? null, def.cronExpr ?? null, def.intervalSeconds ?? null,
        def.timezone, def.mode, def.allowConcurrent, q.stamp(initialNext)]
      const inserted = await q.exec('INSERT INTO ' + q.t.schedules +
        ' (id,name,description,cron_expr,interval_seconds,timezone,mode,allow_concurrent,next_run_at,updated_at)' +
        ' VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING', [def.id, ...values, q.stamp(await q.now())])
      const state = await definition(q, def.id)
      check(state.targetKind === 'callback', 'invalid_state_transition')
      if (state.retiredOnce || expectedRevision !== undefined) {
        check(expectedRevision === (inserted ? 0 : state.revision), 'invalid_state_transition')
      }
      const keys = Object.keys(def) as (keyof typeof def)[]
      if (!state.deleted && keys.every(k => state[k] === def[k])) return publicState(state)
      check(state.revision < INT_MAX, 'invalid_state_transition')
      const updatedAt = await q.now()
      await q.change('UPDATE ' + q.t.schedules +
        ' SET name=?,description=?,cron_expr=?,interval_seconds=?,timezone=?,mode=?,allow_concurrent=?,next_run_at=?,' +
        'enabled=?,paused=?,deleted=FALSE,revision=revision+1,updated_at=? WHERE id=? AND revision=?',
      [...values, state.deleted || state.enabled, !state.deleted && state.paused, q.stamp(updatedAt), def.id, state.revision])
      return publicState(await definition(q, def.id))
    })
  }

  #pause(id: string, paused: boolean) {
    return this.driver.run(true, async q => {
      const row = await definition(q, id)
      check(row.targetKind === 'callback' && !row.deleted, 'invalid_state_transition')
      const updatedAt = await q.now()
      await q.change('UPDATE ' + q.t.schedules + ' SET paused=?,updated_at=? WHERE id=?', [paused, q.stamp(updatedAt), id])
      return { ...publicState(row), paused, updatedAt }
    })
  }

  pauseSchedule(id: string) { return this.#pause(id, true) }
  resumeSchedule(id: string) { return this.#pause(id, false) }

  async claimScheduleRun(request: ScheduleClaim): Promise<ScheduleRun> {
    const req = { ...request, leader: request.leader && { ...request.leader } }
    text(req.instanceId)
    const automatic = req.triggerSource === 'schedule'
    if (automatic) {
      check(req.scheduledFor !== undefined && req.nextRunAt !== undefined && req.expectedRevision !== undefined)
      instant(req.scheduledFor)
      instant(req.nextRunAt)
      integer(req.expectedRevision)
    } else {
      check((req.triggerSource === 'manual' || req.triggerSource === 'event') &&
        req.scheduledFor === undefined && req.nextRunAt === undefined)
    }
    return this.driver.run(true, async q => {
      const s = await definition(q, req.scheduleId)
      check(s.enabled && !s.deleted && s.targetKind === 'callback' && normalizeTimezone(s.timezone), 'invalid_state_transition')
      if (s.retiredOnce || req.expectedRevision !== undefined) check(s.revision === req.expectedRevision, 'invalid_state_transition')
      const leader = automatic && s.mode === 'leader' ? await lockLeader(q, req.leader, req.instanceId) : undefined
      const now = await q.now(), until = deadline(now, req.leaseMs)
      if (automatic) {
        check(!s.paused && s.revision === req.expectedRevision && s.nextRunAt === req.scheduledFor &&
          req.scheduledFor! <= now && req.nextRunAt! > now, 'invalid_state_transition')
        if (leader) check(leader.expiresAt > now, 'fencing_mismatch')
        // An edited definition or a host clock step must not reopen an
        // occurrence at or behind the latest already-consumed cursor.
        const previous = await q.first('SELECT id FROM ' + q.t.schedule_runs +
          " WHERE schedule_id=? AND trigger_source='schedule' AND scheduled_for>=? LIMIT 1", [s.id, q.stamp(req.scheduledFor)])
        check(!previous, 'invalid_state_transition')
      }
      if (!s.allowConcurrent) {
        const active = await q.first('SELECT id FROM ' + q.t.schedule_runs +
          " WHERE schedule_id=? AND status='running' LIMIT 1", [s.id])
        check(!active, 'schedule_already_running')
      }
      const run: ScheduleRun = {
        id: newId('srun'), scheduleId: s.id, instanceId: req.instanceId, status: 'running',
        triggerSource: req.triggerSource, scheduledFor: req.scheduledFor, startedAt: now, lockedUntil: until,
      }
      const fields = ['running_run_id=?', 'updated_at=?']
      const args: Value[] = [s.allowConcurrent ? s.runningRunId ?? null : run.id, q.stamp(now)]
      const conditions = ['id=?', 'enabled=TRUE']
      if (automatic) {
        fields.push('next_run_at=?')
        args.push(q.stamp(req.nextRunAt))
      }
      args.push(s.id)
      if (automatic) {
        conditions.push('paused=FALSE', 'revision=?', 'next_run_at=?', 'next_run_at<=' + q.live, '?>' + q.live)
        args.push(s.revision, q.stamp(req.scheduledFor), q.stamp(req.nextRunAt))
      }
      if (leader) {
        conditions.push('EXISTS (SELECT 1 FROM ' + q.t.leader_leases +
          " WHERE lock_name='scheduler' AND holder_id=? AND generation=? AND expires_at>" + q.live + ')')
        args.push(leader.holderId, leader.generation)
        check(!req.leader!.lost.aborted, 'fencing_mismatch')
      }
      await q.change('UPDATE ' + q.t.schedules + ' SET ' + fields.join(',') + ' WHERE ' + conditions.join(' AND '),
        args, leader ? 'fencing_mismatch' : 'invalid_state_transition')
      await q.change('INSERT INTO ' + q.t.schedule_runs +
        ' (id,schedule_id,scheduled_for,locked_until,trigger_source,instance_id,started_at)' +
        ' VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING',
      [run.id, s.id, q.stamp(req.scheduledFor), q.stamp(until), req.triggerSource, req.instanceId, q.stamp(now)])
      return run
    })
  }

  async heartbeatScheduleRun(owner: ScheduleOwner, leaseMs?: number) {
    const proof = { ...owner }
    await this.driver.run(true, async q => {
      const { run, now } = await live(q, proof)
      const until = Math.max(run.lockedUntil!, deadline(now, leaseMs))
      await q.change('UPDATE ' + q.t.schedule_runs +
        " SET locked_until=? WHERE id=? AND schedule_id=? AND instance_id=? AND status='running' AND locked_until>" + q.live,
      [q.stamp(until), run.id, run.scheduleId, run.instanceId], 'fencing_mismatch')
    })
  }

  async finishScheduleRun(owner: ScheduleOwner, result: ScheduleResult) {
    const proof = { ...owner }, status = result.status
    check(['completed', 'failed', 'skipped'].includes(status))
    const summary = optional(result.summary), errorMessage = optional(result.errorMessage)
    return this.driver.run(true, async q => {
      const { run, now } = await live(q, proof)
      return settle(q, run, { status, summary, errorMessage }, now)
    })
  }

  rescueScheduleLeases() {
    return this.driver.run(true, async q => {
      const rows = await q.rows('SELECT id,schedule_id FROM ' + q.t.schedule_runs +
        " WHERE status='running' AND locked_until<=? ORDER BY schedule_id,id LIMIT 256", [q.stamp(await q.now())])
      const ids: string[] = []
      for (const row of rows) {
        await definition(q, String(row.schedule_id))
        const active = await q.first('SELECT ' + records.executions + ' FROM ' + q.t.schedule_runs +
          " WHERE id=? AND status='running'" + q.lock(), [String(row.id)])
        if (!active) continue
        const run = records.execution(active), now = await q.now()
        if (run.lockedUntil! > now) continue
        await settle(q, run, { status: 'failed', errorMessage: 'lease_expired' }, now, true)
        ids.push(run.id)
      }
      return ids
    })
  }
}
