import { JobLoomError } from '../worker/domain.js'
import { check } from '../worker/validation.js'
import type { Connection, Row, Value } from './driver.js'

/** A caller-owned node:sqlite DatabaseSync or bun:sqlite Database, after BEGIN. */
export interface SQLiteTransaction {
  readonly isTransaction?: boolean
  readonly inTransaction?: boolean
  prepare(sql: string): unknown
}

interface NativeDatabase extends SQLiteTransaction {
  close(): void
}

interface Statement {
  all(...args: Value[]): Row[]
  run(...args: Value[]): { changes: number | bigint }
  setReadBigInts?(enabled: boolean): void
  safeIntegers?(enabled: boolean): void
  finalize?(): void
}

export interface NativeOptions {
  path: string
  busyTimeoutMs: number
  preserveJournalMode: boolean
  readOnly: boolean
}

/** A caller must roll back an obsolete snapshot and restart its entire
 * transaction. Retrying one statement in that transaction is not sufficient. */
export class SQLiteBusyError extends JobLoomError {
  constructor(readonly sqliteCode: 'SQLITE_BUSY' | 'SQLITE_BUSY_SNAPSHOT') {
    super('backend_unavailable')
    this.name = 'SQLiteBusyError'
  }
}

export function sqliteError(error: unknown): JobLoomError {
  if (error instanceof JobLoomError) return error
  const fault = error as { errcode?: number; errno?: number; code?: string } | null
  const n = fault?.errcode ?? fault?.errno ?? -1
  const code = fault?.code ?? ''
  if (n === 517 || code === 'SQLITE_BUSY_SNAPSHOT') return new SQLiteBusyError('SQLITE_BUSY_SNAPSHOT')
  if ((n & 255) === 5 || (n & 255) === 6 || /^SQLITE_(BUSY|LOCKED)/.test(code)) {
    return new SQLiteBusyError('SQLITE_BUSY')
  }
  if (n === 1555 || n === 2067 || /^SQLITE_CONSTRAINT_(PRIMARYKEY|UNIQUE)$/.test(code)) {
    return new JobLoomError('already_exists')
  }
  if ((n & 255) === 19 || code.startsWith('SQLITE_CONSTRAINT')) return new JobLoomError('invalid_argument')
  if ((n & 255) === 8 || code.startsWith('SQLITE_READONLY')) return new JobLoomError('forbidden')
  return new JobLoomError('backend_unavailable')
}

function statement(db: SQLiteTransaction, sql: string, args: Value[], rows: boolean) {
  let stmt: Statement | undefined
  try {
    stmt = db.prepare(sql) as Statement
    const values = args.map(v => typeof v === 'boolean' ? Number(v) : v)
    if (!rows) return Number(stmt.run(...values).changes)
    stmt.setReadBigInts?.(true)
    stmt.safeIntegers?.(true)
    return stmt.all(...values)
  } catch (error) {
    throw sqliteError(error)
  } finally {
    stmt?.finalize?.()
  }
}

/** Also used directly for a borrowed host transaction. No driver pragmas
 * or transaction-control statements are executed on the caller's handle. */
export function nativeConnection(db: SQLiteTransaction): Connection {
  return {
    async query(sql, args) { return statement(db, sql, args, true) as Row[] },
    async execute(sql, args) { return statement(db, sql, args, false) as number },
  }
}

export async function openNative(options: NativeOptions) {
  const bun = 'Bun' in globalThis
  const moduleName = bun ? 'bun:sqlite' : 'node:sqlite'
  const driver = await import(moduleName)
  const db: NativeDatabase = bun
    ? new driver.Database(options.path, { readonly: options.readOnly, create: !options.readOnly, strict: true, safeIntegers: true })
    : new driver.DatabaseSync(options.path, { readOnly: options.readOnly })
  try {
    const conn = nativeConnection(db)
    await conn.execute('PRAGMA busy_timeout=' + options.busyTimeoutMs, [])
    await conn.execute('PRAGMA foreign_keys=ON', [])
    if (options.readOnly) await conn.execute('PRAGMA query_only=ON', [])
    else if (!options.preserveJournalMode && options.path !== ':memory:') {
      const rows = await conn.query('PRAGMA journal_mode=WAL', [])
      check(rows[0]?.journal_mode === 'wal', 'backend_unavailable')
    }
    return { conn, close: () => db.close() }
  } catch (error) {
    db.close()
    throw sqliteError(error)
  }
}
