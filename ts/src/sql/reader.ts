import type {
  CacheStore, DeadJobFilter, GovernanceReader, JobFilter, JsonValue, OpsReader, PauseFilter, QueueStats, ResourceLimit,
  RunFilter, StorePage, Worker, WorkerFilter,
} from '../worker/domain.js'
import { deadFilter, pauseFilter } from '../worker/governance.js'
import { publicState } from '../worker/dispatch.js'
import { isOrdinal } from '../ordinal.js'
import { check, jobsFilter, jobStatuses, json, page, runsFilter, text, workersFilter } from '../worker/validation.js'
import type { Driver, Session, Value } from './driver.js'
import * as records from './records.js'

const emptyCounts = (queue: string): QueueStats =>
  ({ queue, pending: 0, running: 0, retry_wait: 0, completed: 0, dead: 0, cancelled: 0 })

async function select(q: Session, fields: string, table: string,
  column: 'created_at' | 'started_at' | 'paused_at' | 'finished_at',
  p: StorePage, filters: Record<string, string | undefined>, window?: DeadJobFilter) {
  const { before, limit } = page(p)
  const values: Value[] = [], predicates: string[] = []
  if (window) {
    predicates.push("status='dead' AND run_id IS NULL")
    if (window.finishedFrom !== undefined) {
      predicates.push('finished_at>=?')
      values.push(q.stamp(window.finishedFrom))
    }
    if (window.finishedBefore !== undefined) {
      predicates.push('finished_at<?')
      values.push(q.stamp(window.finishedBefore))
    }
  }
  for (const [name, value] of Object.entries(filters)) {
    if (value === undefined) continue
    predicates.push(name + '=?')
    values.push(value)
  }
  const id = 'id' + q.collation
  if (before) {
    predicates.push('(' + column + '<? OR (' + column + '=? AND ' + id + '<?))')
    values.push(q.stamp(before.ms), q.stamp(before.ms), before.id)
  }
  const where = predicates.length ? ' WHERE ' + predicates.join(' AND ') : ''
  return q.rows('SELECT ' + fields + ' FROM ' + table + where +
    ' ORDER BY ' + column + ' DESC,' + id + ' DESC LIMIT ?', [...values, limit])
}

export abstract class SqlReader implements OpsReader, CacheStore, GovernanceReader {
  readonly #driver: Driver
  protected constructor(driver: Driver) { this.#driver = driver }
  protected get driver() { return this.#driver }

  /** PG channel identifies the resolved physical schema/prefix; no DSN or file path. */
  get dispatchNamespace() {
    const layout = this.driver.layout
    return layout.dialect === 'postgres' ? layout.channel : layout.prefix
  }

  get mode() { return this.driver.layout.dialect }
  /** Layout verification guarantees support for governed admissions. */
  readonly governanceEnabled = true
  /** Inspection handles cannot start a Worker or automatic maintenance. */
  get readOnly() { return this.driver.layout.readOnly }
  get degraded() { return this.driver.closed }
  get scheduleAvailable() { return !this.driver.closed && !this.driver.layout.readOnly }
  get cache(): CacheStore { return this }

  /** Release only the connections owned by this handle. */
  close() { return this.driver.close() }
  now() { return this.driver.run(false, q => q.now()) }

  getJob(id: string) {
    return this.driver.run(false, async q =>
      records.job(await q.one('SELECT ' + records.jobs + ' FROM ' + q.t.jobs + ' WHERE id=?', [id])))
  }

  /** Resolve a private active binding without exposing a dedup filter to Ops. */
  async getJobByDedupKey(queue: string, dedupKey: string) {
    text(queue)
    text(dedupKey)
    return this.driver.run(false, async q => {
      const row = await q.first('SELECT ' + records.jobs + ' FROM ' + q.t.jobs +
        " WHERE queue=? AND dedup_key=? AND status IN ('pending','retry_wait','running')", [queue, dedupKey])
      return row && records.job(row)
    })
  }

  /** Inspect active pauses in descending time and ID order. */
  async listQueuePauses(filter: PauseFilter = {}) {
    const f = pauseFilter(filter)
    return this.driver.run(false, async q => (await select(q, 'id,queue,job_type,paused_at', q.t.queue_pauses,
      'paused_at', f, { queue: f.queue })).map(row => ({
      id: String(row.id), queue: String(row.queue), jobType: row.job_type === null ? undefined : String(row.job_type),
      pausedAt: records.time(row.paused_at),
    })))
  }

  /** Read only preview columns, applying the full filter before limiting. */
  async previewDeadJobs(filter: DeadJobFilter = {}) {
    const f = deadFilter(filter)
    return this.driver.run(false, async q => (await select(q,
      'id,queue,job_type,finished_at,last_error_code,CAST(fencing_token AS TEXT) AS fencing_token',
      q.t.jobs, 'finished_at', f, { queue: f.queue, job_type: f.jobType, last_error_code: f.errorCode }, f)).map(row => {
      check(isOrdinal(row.fencing_token), 'internal_error')
      return {
        id: String(row.id), queue: String(row.queue), jobType: String(row.job_type),
        finishedAt: records.time(row.finished_at), fencingToken: row.fencing_token,
        lastErrorCode: row.last_error_code === null ? undefined : String(row.last_error_code),
      }
    }))
  }

  getRun(id: string) {
    return this.driver.run(false, async q =>
      records.run(await q.one('SELECT ' + records.runs + ' FROM ' + q.t.runs + ' WHERE id=?', [id])))
  }

  getSchedule(id: string) {
    return this.driver.run(false, async q =>
      publicState(records.schedule(await q.one('SELECT ' + records.schedules + ' FROM ' + q.t.schedules + ' WHERE id=?', [id]))))
  }

  async listJobs(filter: JobFilter = {}) {
    const f = jobsFilter(filter)
    return this.driver.run(false, async q => (await select(q, records.jobs, q.t.jobs, 'created_at', f, {
      queue: f.queue, job_type: f.jobType, run_id: f.runId, status: f.status,
    })).map(records.job))
  }

  listAttempts(id: string, p: StorePage = {}) {
    return this.driver.run(false, async q => {
      await q.one('SELECT id FROM ' + q.t.jobs + ' WHERE id=?', [id])
      return (await select(q, records.attempts, q.t.attempts, 'started_at', p, { job_id: id })).map(records.attempt)
    })
  }

  async listRuns(filter: RunFilter = {}) {
    const f = runsFilter(filter)
    return this.driver.run(false, async q =>
      (await select(q, records.runs, q.t.runs, 'created_at', f, { status: f.status })).map(records.run))
  }

  listSchedules() {
    return this.driver.run(false, async q =>
      (await q.rows('SELECT ' + records.schedules + ' FROM ' + q.t.schedules + ' WHERE NOT deleted ORDER BY id' + q.collation))
        .map(row => publicState(records.schedule(row))))
  }

  listScheduleRuns(id: string, p: StorePage = {}) {
    return this.driver.run(false, async q => {
      await q.one('SELECT id FROM ' + q.t.schedules + ' WHERE id=?', [id])
      return (await select(q, records.executions, q.t.schedule_runs, 'started_at', p, { schedule_id: id })).map(records.execution)
    })
  }

  queueStats() {
    return this.driver.run(false, async q => {
      const rows = await q.rows('SELECT queue,status,count(*) AS n FROM ' + q.t.jobs +
        ' GROUP BY queue,status ORDER BY queue' + q.collation)
      const stats = new Map<string, QueueStats>()
      for (const row of rows) {
        const queue = String(row.queue), status = row.status as typeof jobStatuses[number]
        check(jobStatuses.includes(status), 'internal_error')
        const item = stats.get(queue) ?? emptyCounts(queue)
        item[status] = Number(row.n)
        stats.set(queue, item)
      }
      return [...stats.values()]
    })
  }

  async listWorkers(filter: WorkerFilter = {}): Promise<Worker[]> {
    const f = workersFilter(filter)
    return this.driver.run(false, async q => {
      const now = await q.now()
      const rows = (await q.rows('SELECT ' + records.workers + ' FROM ' + q.t.workers + ' ORDER BY worker_id' + q.collation))
        .map(records.worker)
      const out: Worker[] = []
      for (const w of rows) {
        if (w.status !== 'offline' && w.expiresAt <= now) w.status = 'offline'
        if ((!f.status || w.status === f.status) &&
            (!f.queue || w.queues.includes(f.queue)) &&
            (!f.jobType || w.jobTypes.includes(f.jobType))) {
          out.push(w)
        }
      }
      return out
    })
  }

  async getResourceLimit(resourceKey: string): Promise<ResourceLimit | undefined> {
    const key = text(resourceKey)
    return this.driver.run(false, async q => {
      const row = await q.first('SELECT ' + records.resourceLimits + ' FROM ' + q.t.resource_limits + ' WHERE resource_key=?', [key])
      return row ? records.resourceLimit(row) : undefined
    })
  }

  listResourceLimits(): Promise<ResourceLimit[]> {
    return this.driver.run(false, async q =>
      (await q.rows('SELECT ' + records.resourceLimits + ' FROM ' + q.t.resource_limits + ' ORDER BY resource_key' + q.collation))
        .map(records.resourceLimit))
  }

  async cacheGet(key: string) {
    text(key)
    return this.driver.run(false, async q => {
      const row = await q.first('SELECT CAST(value_json AS TEXT) AS data FROM ' + q.t.cache +
        ' WHERE cache_key=? AND (expires_at IS NULL OR expires_at>' + q.live + ')', [key])
      return row ? records.readJson(row.data) : undefined
    })
  }

  async cacheSet(key: string, value: JsonValue, expiresAt?: number) {
    text(key)
    const snapshot = records.jsonText(json(value))
    await this.driver.run(true, async q => {
      const now = await q.now(), expiry = q.stamp(expiresAt)
      if (expiresAt !== undefined && expiresAt <= now) {
        await q.exec('DELETE FROM ' + q.t.cache + ' WHERE cache_key=?', [key])
      } else {
        await q.change('INSERT INTO ' + q.t.cache + ' (cache_key,value_json,expires_at,created_at) VALUES (?,?,?,?) ' +
          'ON CONFLICT(cache_key) DO UPDATE SET value_json=excluded.value_json,expires_at=excluded.expires_at,created_at=excluded.created_at',
        [key, snapshot, expiry, q.stamp(now)])
      }
    })
  }
}
