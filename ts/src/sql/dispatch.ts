import { nextAfter } from '../worker/calendar.js'
import { normalizeTimezone } from '../timezone.js'
import {
  declaration, definitionOf, dispatchRequest, dueQuery, observed,
} from '../worker/dispatch.js'
import type {
  DispatchRequest, DueQuery, ScheduleDeclaration, ScheduleDelivery, StoredSchedule,
} from '../worker/dispatch.js'
import type { StorePage } from '../worker/domain.js'
import { check, instant, integer, INT_MAX, newId, page, resource } from '../worker/validation.js'
import { admitTarget, validateTarget } from './admission.js'
import type { Session, Value } from './driver.js'
import { lockLeader, SqlLeader } from './leader.js'
import * as records from './records.js'

export async function definition(q: Session, id: string): Promise<StoredSchedule> {
  return records.schedule(await q.one('SELECT ' + records.schedules + ' FROM ' + q.t.schedules +
    ' WHERE id=?' + q.lock(), [id]))
}

/** Finished callbacks and deliveries share one independent count window. */
export async function trimHistory(q: Session, id: string) {
  await q.exec('DELETE FROM ' + q.t.schedule_runs + ' WHERE id IN (SELECT id FROM ' + q.t.schedule_runs +
    " WHERE schedule_id=? AND status<>'running' ORDER BY started_at DESC,id" + q.collation +
    ' DESC LIMIT 1000 OFFSET ?)', [id, q.layout.historyLimit])
}

function deliveries(q: Session) {
  return 'SELECT r.id,r.schedule_id,r.schedule_revision AS revision,r.trigger_source,r.scheduled_for,' +
    'r.started_at,r.delivery_outcome AS outcome,r.job_id,j.status AS job_status FROM ' +
    q.t.schedule_runs + ' r LEFT JOIN ' + q.t.jobs + ' j ON j.id=r.job_id'
}

/** One transaction holds Schedule → scheduler term → Job. No JSON policy
 * callback, time-zone arithmetic or client-supplied target inside the lock. */
async function dispatch(q: Session, r: DispatchRequest): Promise<ScheduleDelivery> {
  const s = await definition(q, r.scheduleId)
  observed(s, r.expectedRevision, 'enqueue')
  check(s.enabled && s.target && normalizeTimezone(s.timezone), 'invalid_state_transition')
  const automatic = r.triggerSource === 'schedule'
  const leader = automatic && s.mode === 'leader' ? await lockLeader(q, r.leader, r.instanceId) : undefined
  const now = await q.now()
  const id = automatic ? newId('srun') : 'srun_' + r.requestId
  if (automatic) {
    check(!s.paused && s.nextRunAt === r.scheduledFor && r.scheduledFor! <= now && r.nextRunAt! > now &&
      (s.lastScheduledFor === undefined || r.scheduledFor! > s.lastScheduledFor), 'invalid_state_transition')
    if (leader) check(leader.expiresAt > now, 'fencing_mismatch')
  } else {
    const existing = await q.first(deliveries(q) + ' WHERE r.id=?' + (q.pg ? ' FOR UPDATE OF r' : ''), [id])
    if (existing) {
      check(existing.schedule_id === s.id && existing.trigger_source === 'manual' &&
        Number(existing.revision) === s.revision && existing.job_id, 'already_exists')
      return records.delivery(existing)
    }
  }

  const decision = await admitTarget(q, s.target, now)
  const fields = ["last_status='completed'", 'last_duration_ms=0', 'consecutive_failures=0',
    'last_error=NULL', 'last_summary=NULL', 'last_run_at=?', 'updated_at=?']
  const values: Value[] = [q.stamp(now), q.stamp(now)]
  if (automatic) {
    fields.push('last_scheduled_for=?', 'next_run_at=?')
    values.push(q.stamp(r.scheduledFor), q.stamp(r.nextRunAt))
  }
  let predicate = "id=? AND revision=? AND enabled AND NOT deleted AND target_kind='enqueue'"
  values.push(s.id, s.revision)
  if (automatic) {
    predicate += ' AND NOT paused AND next_run_at=? AND next_run_at<=' + q.live + ' AND ?>' + q.live
    values.push(q.stamp(r.scheduledFor), q.stamp(r.nextRunAt))
  }
  if (leader) {
    check(!r.leader!.lost.aborted && leader.expiresAt > await q.now(), 'fencing_mismatch')
    predicate += ' AND EXISTS (SELECT 1 FROM ' + q.t.leader_leases +
      " WHERE lock_name='scheduler' AND holder_id=? AND generation=? AND expires_at>" + q.live + ')'
    values.push(leader.holderId, leader.generation)
  }
  await q.change('UPDATE ' + q.t.schedules + ' SET ' + fields.join(',') + ' WHERE ' + predicate, values,
    leader ? 'fencing_mismatch' : 'invalid_state_transition')
  await q.change('INSERT INTO ' + q.t.schedule_runs +
    ' (id,schedule_id,schedule_revision,delivery_outcome,job_id,trigger_source,instance_id,scheduled_for,' +
    "started_at,finished_at,duration_ms,status) VALUES (?,?,?,?,?,?,?,?,?,?,0,'completed')",
  [id, s.id, s.revision, decision.outcome, decision.jobId, r.triggerSource, r.instanceId,
    q.stamp(r.scheduledFor), q.stamp(now), q.stamp(now)])
  await trimHistory(q, s.id)
  return { id, scheduleId: s.id, revision: s.revision, triggerSource: r.triggerSource,
    ...(automatic && { scheduledFor: r.scheduledFor }), startedAt: now, ...decision }
}

/** The same capability implementation is used by SQLite and PostgreSQL. */
export abstract class SqlDispatch extends SqlLeader {
  /** Read one private candidate for authorization, without locking it across host code. */
  async getDispatchState(id: string) {
    resource(id)
    return this.driver.run(false, async q => {
      const row = await q.first('SELECT ' + records.schedules + ' FROM ' + q.t.schedules + ' WHERE id=?', [id])
      return row && records.schedule(row)
    })
  }

  /** Indexed tuple seek, never an Ops inventory or a per-row target fetch. */
  async listDueSchedules(query: DueQuery) {
    const { cutoff, after, limit } = dueQuery(query)
    return this.driver.run(false, async q => {
      const id = 'id' + q.collation
      let sql = 'SELECT ' + records.schedules + ' FROM ' + q.t.schedules +
        ' WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted AND next_run_at IS NOT NULL AND next_run_at<=?' +
        ' AND next_run_at<=' + q.live
      const values: Value[] = [q.stamp(cutoff)]
      if (after) {
        sql += ' AND (next_run_at,' + id + ')>(?,?)'
        values.push(q.stamp(after.ms), after.id)
      }
      return (await q.rows(sql + ' ORDER BY next_run_at,' + id + ' LIMIT ?', [...values, limit])).map(records.schedule)
    })
  }

  /** Tombstones are visible only by exact lookup. */
  async listScheduleDefinitions(id?: string) {
    if (id !== undefined) resource(id)
    return this.driver.run(false, async q => (await q.rows('SELECT ' + records.schedules + ' FROM ' + q.t.schedules +
      (id === undefined ? ' WHERE NOT deleted ORDER BY id' + q.collation : ' WHERE id=?'),
    id === undefined ? [] : [id])).map(row => definitionOf(records.schedule(row))))
  }

  /** A missing ID is create-only. Existing IDs are locked before checking the proposal. */
  async declareSchedule(input: ScheduleDeclaration, initialNext?: number) {
    const { calendar: def, target, expectedRevision } = declaration(input)
    if (initialNext === undefined) {
      const current = expectedRevision ? await this.getDispatchState(def.id) : undefined
      initialNext = nextAfter(def, Math.max(await this.now(), current?.lastScheduledFor ?? 0))
    }
    const next = instant(initialNext)
    return this.driver.run(true, async q => {
      await validateTarget(q, target)
      const fields: Value[] = [def.name, def.description ?? null, def.cronExpr ?? null, def.intervalSeconds ?? null,
        def.timezone, def.mode, JSON.stringify(target), q.stamp(next)]
      if (!expectedRevision) {
        check(next > await q.now(), 'invalid_state_transition')
        await q.change('INSERT INTO ' + q.t.schedules +
          ' (id,name,description,cron_expr,interval_seconds,timezone,mode,target_json,next_run_at,target_kind,updated_at)' +
          " VALUES (?,?,?,?,?,?,?,?,?,'enqueue',?) ON CONFLICT(id) DO NOTHING", [def.id, ...fields, q.stamp(await q.now())])
      } else {
        const prev = await definition(q, def.id)
        check(prev.targetKind === 'enqueue' && prev.revision === expectedRevision && prev.revision < INT_MAX &&
          next > (prev.lastScheduledFor ?? 0) && next > await q.now(), 'invalid_state_transition')
        await q.change('UPDATE ' + q.t.schedules + ' SET name=?,description=?,cron_expr=?,interval_seconds=?,' +
          'timezone=?,mode=?,target_json=?,next_run_at=?,enabled=?,paused=?,deleted=FALSE,revision=revision+1,updated_at=?' +
          ' WHERE id=? AND revision=? AND ?>' + q.live,
        [...fields, prev.deleted || prev.enabled, !prev.deleted && prev.paused, q.stamp(await q.now()),
          def.id, expectedRevision, q.stamp(next)])
      }
      check(next > await q.now(), 'invalid_state_transition')
      return definitionOf(await definition(q, def.id))
    })
  }

  /** Preserve the cursor; only a changed pause consumes a revision. */
  async setSchedulePaused(id: string, expectedRevision: number, paused: boolean) {
    resource(id)
    integer(expectedRevision)
    check(typeof paused === 'boolean')
    return this.driver.run(true, async q => {
      const s = await definition(q, id)
      observed(s, expectedRevision, 'enqueue')
      if (s.paused === paused) return definitionOf(s)
      check(s.revision < INT_MAX, 'invalid_state_transition')
      await q.change('UPDATE ' + q.t.schedules + ' SET paused=?,revision=revision+1,updated_at=? WHERE id=? AND revision=?',
        [paused, q.stamp(await q.now()), id, expectedRevision])
      return definitionOf({ ...s, paused, revision: s.revision + 1 })
    })
  }

  /** Retire only a drained definition and keep its high water mark and history. */
  async unregisterSchedule(id: string, expectedRevision: number) {
    resource(id)
    integer(expectedRevision)
    return this.driver.run(true, async q => {
      const s = await definition(q, id)
      observed(s, expectedRevision)
      check(s.revision < INT_MAX, 'invalid_state_transition')
      check(!await q.first('SELECT id FROM ' + q.t.schedule_runs +
        " WHERE schedule_id=? AND status='running' LIMIT 1", [id]), 'schedule_already_running')
      await q.change('UPDATE ' + q.t.schedules + ' SET enabled=FALSE,paused=FALSE,deleted=TRUE,retired_once=TRUE,' +
        'target_json=NULL,next_run_at=NULL,running_run_id=NULL,revision=revision+1,updated_at=? WHERE id=? AND revision=?',
      [q.stamp(await q.now()), id, expectedRevision])
      return definitionOf({ ...s, deleted: true, revision: s.revision + 1 })
    })
  }

  /** Commit one occurrence and its Job decision together. */
  async dispatchSchedule(request: DispatchRequest) {
    const input = dispatchRequest(request)
    return this.driver.run(true, q => dispatch(q, input))
  }

  /** Seek retained receipt history and project current status in a single left join. */
  async listScheduleDeliveries(id: string, p: StorePage = {}) {
    const { before, limit } = page(p)
    return this.driver.run(false, async q => {
      await q.one('SELECT id FROM ' + q.t.schedules + ' WHERE id=?', [resource(id)])
      let sql = deliveries(q) + ' WHERE r.schedule_id=? AND r.delivery_outcome IS NOT NULL'
      const values: Value[] = [id]
      if (before) {
        sql += ' AND (r.started_at,r.id' + q.collation + ')<(?,?)'
        values.push(q.stamp(before.ms), before.id)
      }
      sql += ' ORDER BY r.started_at DESC,r.id' + q.collation + ' DESC LIMIT ?'
      return (await q.rows(sql, [...values, limit])).map(records.delivery)
    })
  }
}
