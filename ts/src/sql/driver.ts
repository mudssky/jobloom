import { readFile } from 'node:fs/promises'
import type { ErrorCode } from '../types.js'
import { JobLoomError } from '../worker/domain.js'
import { check, instant } from '../worker/validation.js'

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
}

const suffixes0001 = [
  'schema_migrations', 'runs', 'jobs', 'attempts', 'schedules', 'schedule_runs', 'leader_leases', 'cache',
] as const
const suffixes0002 = ['workers', 'resource_limits'] as const
const suffixes0003 = ['configs', 'config_schemas'] as const
const suffixes = [...suffixes0001, ...suffixes0002, ...suffixes0003] as const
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

  constructor(readonly dialect: Dialect, options: SqlOptions) {
    check(options.naming?.tablePrefix === undefined || typeof options.naming.tablePrefix === 'string')
    check(dialect === 'sqlite' || options.naming?.schema === undefined || typeof options.naming.schema === 'string')
    this.schema = dialect === 'postgres' ? options.naming?.schema ?? '' : ''
    this.prefix = options.naming?.tablePrefix || 'jobloom_'
    this.autoMigrate = options.autoMigrate ?? false
    this.readOnly = options.readOnly ?? false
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
    const loadRevision = async (filename: string) => {
      const url = new URL('../../contracts/' + filename, import.meta.url)
      const bytes = await readFile(url)
      // The ledger fingerprints the untouched release bytes, not rendered names.
      const digest = await crypto.subtle.digest('SHA-256', new Uint8Array(bytes))
      const checksum = Array.from(new Uint8Array(digest), n => n.toString(16).padStart(2, '0')).join('')
      const ddl = this.layout.render(new TextDecoder().decode(bytes))
      return { checksum, ddl }
    }
    const rev1 = await loadRevision(dialect + '.sql')
    const rev2 = await loadRevision(dialect + '_0002.sql')
    const rev3 = await loadRevision(dialect + '_0003.sql')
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
      const c1 = suffixes0001.filter(s => found.has(prefix + s)).length
      const c2 = suffixes0002.filter(s => found.has(prefix + s)).length
      const c3 = suffixes0003.filter(s => found.has(prefix + s)).length
      const applyDdl = async (version: string, checksum: string, ddl: string) => {
        for (const sql of ddl.split(';')) if (sql.trim()) await q.exec(sql)
        await q.change('INSERT INTO ' + q.t.schema_migrations + ' (version,checksum,applied_at) VALUES (?,?,?)',
          [version, checksum, q.stamp(await q.now())])
      }
      if (c1 === 0 && c2 === 0 && c3 === 0) {
        check(autoMigrate, 'invalid_state_transition')
        await applyDdl('0001', rev1.checksum, rev1.ddl)
        await applyDdl('0002', rev2.checksum, rev2.ddl)
        await applyDdl('0003', rev3.checksum, rev3.ddl)
        return
      }
      if (c1 === suffixes0001.length && c2 === 0 && c3 === 0) {
        const ledger = await q.rows('SELECT version,checksum FROM ' + q.t.schema_migrations + ' ORDER BY version LIMIT 4')
        check(ledger.length === 1 && ledger[0]?.version === '0001' && ledger[0].checksum === rev1.checksum,
          'invalid_state_transition')
        check(autoMigrate, 'invalid_state_transition')
        await applyDdl('0002', rev2.checksum, rev2.ddl)
        await applyDdl('0003', rev3.checksum, rev3.ddl)
        return
      }
      if (c1 === suffixes0001.length && c2 === suffixes0002.length && c3 === 0) {
        const ledger = await q.rows('SELECT version,checksum FROM ' + q.t.schema_migrations + ' ORDER BY version LIMIT 4')
        check(
          ledger.length === 2 &&
          ledger[0]?.version === '0001' && ledger[0].checksum === rev1.checksum &&
          ledger[1]?.version === '0002' && ledger[1].checksum === rev2.checksum,
          'invalid_state_transition',
        )
        check(autoMigrate, 'invalid_state_transition')
        await applyDdl('0003', rev3.checksum, rev3.ddl)
        return
      }
      if (c1 === suffixes0001.length && c2 === suffixes0002.length && c3 === suffixes0003.length) {
        const ledger = await q.rows('SELECT version,checksum FROM ' + q.t.schema_migrations + ' ORDER BY version LIMIT 4')
        check(
          ledger.length === 3 &&
          ledger[0]?.version === '0001' && ledger[0].checksum === rev1.checksum &&
          ledger[1]?.version === '0002' && ledger[1].checksum === rev2.checksum &&
          ledger[2]?.version === '0003' && ledger[2].checksum === rev3.checksum,
          'invalid_state_transition',
        )
        return
      }
      throw new JobLoomError('invalid_state_transition')
    })
  }
}
