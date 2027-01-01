import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import type { ErrorCode } from '../types.js'
import { JobLoomError } from '../worker/domain.js'
import { check, instant, integer } from '../worker/validation.js'

export type Dialect = 'sqlite' | 'postgres'
export type Value = string | number | boolean | null
export type Row = Record<string, unknown>
export interface Connection {
  query(sql: string, values: Value[]): Promise<Row[]>
  execute(sql: string, values: Value[]): Promise<number>
}

/** PostgreSQL accepts a schema. SQLite ignores it. Prefix defaults to jobloom_. */
export interface DatabaseNamingConfig {
  schema?: string
  tablePrefix?: string
}

export interface SqlOptions {
  naming?: DatabaseNamingConfig
  /** Opt in to initializing an empty namespace. Never adopts an existing unversioned store. */
  autoMigrate?: boolean
  readOnly?: boolean
  /** Finished ScheduleRuns retained per Schedule, default 100. */
  historyLimit?: number
}

// The namespace allowlist and ledger checks must advance together.
const revisions = [
  { version: '0001', tables: [
    'schema_migrations', 'runs', 'jobs', 'attempts', 'schedules', 'schedule_runs', 'leader_leases', 'cache',
  ] },
  { version: '0002', tables: ['workers', 'resource_limits'] },
  { version: '0003', tables: ['configs', 'config_schemas'] },
  { version: '0004', tables: ['queue_pauses'] },
  { version: '0005', tables: ['run_finishes'] },
  { version: '0006', tables: ['job_steps'] },
] as const
const suffixes = revisions.map(r => r.tables).flat()
type Logical = typeof suffixes[number]
type Tables = Record<Logical, string>

function quote(id: string): string {
  check(typeof id === 'string' && id.length <= 63 && /^[a-z_][a-z0-9_]*$/.test(id))
  return '"' + id + '"'
}

export class Layout {
  readonly schema: string
  readonly prefix: string
  readonly tables: Readonly<Tables>
  readonly autoMigrate: boolean
  readonly readOnly: boolean
  readonly historyLimit: number
  channel: string

  constructor(readonly dialect: Dialect, options: SqlOptions) {
    check(options.naming?.tablePrefix === undefined || typeof options.naming.tablePrefix === 'string')
    check(dialect === 'sqlite' || options.naming?.schema === undefined || typeof options.naming.schema === 'string')
    this.schema = dialect === 'postgres' ? options.naming?.schema ?? '' : ''
    this.prefix = options.naming?.tablePrefix || 'jobloom_'
    this.channel = notificationChannel(this.schema, this.prefix)
    this.autoMigrate = options.autoMigrate ?? false
    this.readOnly = options.readOnly ?? false
    this.historyLimit = integer(options.historyLimit ?? 100, 1, 1000)
    check(typeof this.autoMigrate === 'boolean' && typeof this.readOnly === 'boolean' && !(this.readOnly && this.autoMigrate))
    quote(this.prefix)
    quote('idx_' + this.prefix + 'schedule_runs_sched')
    const qualifier = this.schema ? quote(this.schema) + '.' : ''
    this.tables = Object.freeze(Object.fromEntries(suffixes.map(name =>
      [name, qualifier + quote(this.prefix + name)])) as Tables)
  }

  /** Substitute only known names in trusted canonical SQL. PostgreSQL index
   * names are unqualified; their tables and foreign keys are qualified. */
  render(source: string) {
    return source.replace(/\b(idx_|uq_)?jobloom_([a-z0-9_]+)\b/g, (_match, index: string, suffix: string) => {
      if (index) return quote(index + this.prefix + suffix)
      check(Object.hasOwn(this.tables, suffix), 'internal_error')
      return this.tables[suffix as Logical]
    }).replaceAll(' IF NOT EXISTS ', ' ')
  }
}

export function notificationChannel(schema: string, prefix: string) {
  return 'jlq_' + createHash('sha256').update(schema + ':' + prefix).digest('hex').slice(0, 32)
}

export function sqlError(error: unknown): JobLoomError {
  if (error instanceof JobLoomError) return error
  const code = (error as {code?: unknown} | null)?.code
  if (code === '23505') return new JobLoomError('already_exists')
  if (code === '25006' || code === '42501') return new JobLoomError('forbidden')
  if (typeof code === 'string' && ['22003', '23514', '23502', '23503', '22021', '22P02', '22P05'].includes(code)) {
    return new JobLoomError('invalid_argument')
  }
  return new JobLoomError('backend_unavailable')
}

export function marks(n: number) {
  return '(' + Array(n).fill('?').join(',') + ')'
}

/** An SDK may only open an exact ledger prefix it recognizes. Check every
 * ordered digest, including when an older catalog sees a new revision. */
export function verifyLedger(ledger: Row[], plan: readonly { version: string; checksum: string }[]) {
  check(ledger.length > 0 && ledger.length <= plan.length, 'invalid_state_transition')
  for (const [index, row] of ledger.entries()) {
    const expected = plan[index]!
    check(row.version === expected.version && row.checksum === expected.checksum, 'invalid_state_transition')
  }
}

export class Session {
  wakeAfterCommit = false
  readonly pg: boolean
  readonly t: Readonly<Tables>
  readonly collation: string
  readonly live: string

  constructor(readonly layout: Layout, private readonly connection: Connection) {
    this.pg = layout.dialect === 'postgres'
    this.t = layout.tables
    this.collation = this.pg ? ' COLLATE "C"' : ''
    this.live = this.pg ? 'clock_timestamp()' :
      "CAST(strftime('%s','now') AS INTEGER)*1000+CAST(substr(strftime('%f','now'),4,3) AS INTEGER)"
  }

  stamp(ms?: number): Value {
    if (ms === undefined) return null
    instant(ms)
    return this.pg ? new Date(ms).toISOString() : ms
  }

  lock(skip = false) {
    return this.pg ? (skip ? ' FOR UPDATE SKIP LOCKED' : ' FOR UPDATE') : ''
  }

  /** Physical OIDs keep search_path aliases in one lock domain, even before
   * the first row exists. All participating SDKs use the same hash and seed. */
  async advisory(table: 'queue_pauses' | 'resource_limits' | 'leader_leases' | 'configs', key: string, shared = false) {
    if (!this.pg) return
    const lock = shared ? 'pg_advisory_xact_lock_shared' : 'pg_advisory_xact_lock'
    await this.rows('SELECT ' + lock + '(hashtextextended(?,to_regclass(?)::oid::bigint))', [key, this.t[table]])
  }

  /** In PostgreSQL, pg_notify participates in the caller's transaction too. */
  async wake() {
    if (this.wakeAfterCommit) return
    this.wakeAfterCommit = true
    if (this.pg) {
      await this.exec("SELECT pg_notify(?, '')", [this.layout.channel])
      if (!this.layout.schema && this.layout.channel === notificationChannel('public', this.layout.prefix)) {
        await this.exec("SELECT pg_notify(?, '')", [notificationChannel('', this.layout.prefix)])
      }
    }
  }

  rows(sql: string, values: Value[] = []) { return this.connection.query(sql, values) }

  async first(sql: string, values: Value[] = []) { return (await this.rows(sql, values))[0] }

  async one(sql: string, values: Value[] = [], missing: ErrorCode = 'not_found') {
    const row = await this.first(sql, values)
    check(row, missing)
    return row
  }

  exec(sql: string, values: Value[] = []) { return this.connection.execute(sql, values) }

  async change(sql: string, values: Value[], mismatch: ErrorCode = 'invalid_state_transition') {
    check(await this.exec(sql, values) === 1, mismatch)
  }

  async now(): Promise<number> {
    if (!this.pg) return instant(Date.now())
    const row = await this.one('SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint AS ms')
    return instant(Number(row.ms))
  }
}

export type Transaction<T> = (session: Session) => Promise<T>

/** Drivers own only connections and transaction boundaries, never domain state. */
export abstract class Driver {
  #closed = false
  #epoch = 0
  #disconnect?: () => void

  protected constructor(readonly layout: Layout) {}

  get epoch() { return this.#epoch }
  get closed() { return this.#closed }

  onDisconnect(callback: () => void) { this.#disconnect = callback }

  protected disconnect() {
    this.#epoch++
    this.#disconnect?.()
  }

  protected markClosed() {
    this.#closed = true
    this.disconnect()
  }

  assertOpen(write: boolean) {
    check(!this.closed, 'backend_unavailable')
    check(!write || !this.layout.readOnly, 'forbidden')
  }

  abstract run<T>(write: boolean, fn: Transaction<T>): Promise<T>
  abstract close(): Promise<void>

  async initialize() {
    const { dialect, prefix, schema, autoMigrate } = this.layout
    const plan = await Promise.all(revisions.map(async ({ version, tables }) => {
      const suffix = version === '0001' ? '' : '_' + version
      const url = new URL('../../contracts/' + dialect + suffix + '.sql', import.meta.url)
      const bytes = await readFile(url)
      // The ledger fingerprints the untouched release bytes, not rendered names.
      const digest = await crypto.subtle.digest('SHA-256', new Uint8Array(bytes))
      const checksum = Array.from(new Uint8Array(digest), n => n.toString(16).padStart(2, '0')).join('')
      const ddl = this.layout.render(new TextDecoder().decode(bytes))
      return { version, tables, checksum, ddl }
    }))
    await this.run(autoMigrate, async q => {
      if (q.pg && autoMigrate) {
        await q.rows('SELECT pg_advisory_xact_lock(hashtextextended(?,0))', ['jobloom:migrate:' + schema + ':' + prefix])
        if (schema) {
          // CREATE SCHEMA IF NOT EXISTS alone races when two fresh prefixes
          // create their shared schema concurrently.
          await q.rows('SELECT pg_advisory_xact_lock(hashtextextended(?,0))', ['jobloom:schema:' + schema])
          await q.exec('CREATE SCHEMA IF NOT EXISTS ' + quote(schema))
        }
      }
      const names: Value[] = suffixes.map(suffix => prefix + suffix)
      const list = marks(names.length)
      const catalog = q.pg
        ? 'SELECT tablename AS name FROM pg_catalog.pg_tables WHERE tablename IN ' + list +
          ' AND schemaname=COALESCE(?::text,current_schema()::text)'
        : "SELECT name FROM sqlite_schema WHERE type='table' AND name IN " + list
      if (q.pg) names.push(schema || null)
      const found = new Set((await q.rows(catalog, names)).map(row => String(row.name)))
      let installed = 0
      if (found.size) {
        check(found.has(prefix + 'schema_migrations'), 'invalid_state_transition')
        const ledger = await q.rows('SELECT version,checksum FROM ' + q.t.schema_migrations +
          ' ORDER BY version LIMIT ?', [plan.length + 1])
        installed = ledger.length
        verifyLedger(ledger, plan)
        for (const revision of plan.slice(0, installed)) {
          for (const name of revision.tables) check(found.delete(prefix + name), 'invalid_state_transition')
        }
        check(!found.size, 'invalid_state_transition')
      }
      check(autoMigrate || installed === plan.length, 'invalid_state_transition')
      for (const { version, checksum, ddl } of plan.slice(installed)) {
        for (const sql of ddl.split(';')) if (sql.trim()) await q.exec(sql)
        await q.change('INSERT INTO ' + q.t.schema_migrations + ' (version,checksum,applied_at) VALUES (?,?,?)',
          [version, checksum, q.stamp(await q.now())])
      }
    })
  }
}
