import type {
  CacheStore, JobFilter, JsonValue, OpsReader, QueueStats, RunFilter, StorePage,
} from '../worker/domain.js'
import { check, jobsFilter, jobStatuses, json, page, runsFilter, text } from '../worker/validation.js'
import type { Driver, Session, Value } from './driver.js'
import * as records from './records.js'

const emptyCounts = (queue: string): QueueStats =>
  ({ queue, pending: 0, running: 0, retry_wait: 0, completed: 0, dead: 0, cancelled: 0 })

async function select(q: Session, fields: string, table: string, column: 'created_at' | 'started_at',
  p: StorePage, filters: Record<string, string | undefined>) {
  const { before, limit } = page(p)
  const values: Value[] = [], predicates: string[] = []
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

export abstract class SqlReader implements OpsReader, CacheStore {
  readonly #driver: Driver
  protected constructor(driver: Driver) { this.#driver = driver }
  protected get driver() { return this.#driver }

  get mode() { return this.driver.layout.dialect }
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

  getRun(id: string) {
    return this.driver.run(false, async q =>
      records.run(await q.one('SELECT ' + records.runs + ' FROM ' + q.t.runs + ' WHERE id=?', [id])))
  }

  getSchedule(id: string) {
    return this.driver.run(false, async q =>
      records.schedule(await q.one('SELECT ' + records.schedules + ' FROM ' + q.t.schedules + ' WHERE id=?', [id])))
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
      (await q.rows('SELECT ' + records.schedules + ' FROM ' + q.t.schedules + ' ORDER BY id' + q.collation)).map(records.schedule))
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
