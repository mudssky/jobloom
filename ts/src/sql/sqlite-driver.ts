import { stat } from 'node:fs/promises'
import { Worker } from 'node:worker_threads'
import type { ErrorCode } from '../types.js'
import { JobLoomError } from '../worker/domain.js'
import { check, integer, text } from '../worker/validation.js'
import { wait } from '../worker/policy.js'
import { Wakeup } from '../worker/wakeup.js'
import { Driver, Layout, Session } from './driver.js'
import type { Connection, Row, SqlOptions, Transaction, Value } from './driver.js'
import { SQLiteBusyError, sqliteError } from './sqlite-native.js'
import type { Operation } from './sqlite-thread.js'

export interface SQLiteOptions extends SqlOptions {
  /** A local database path or :memory:, not a URL with arbitrary pragmas. */
  path: string
  /** Per-connection SQLite busy timeout (default 5000, range 1–60000). */
  busyTimeoutMs?: number
  /** Preserve a host application's existing journal mode rather than enabling WAL. */
  preserveJournalMode?: boolean
}

type Reply = {
  result?: Row[] | number
  error?: ErrorCode
  busy?: SQLiteBusyError['sqliteCode']
}

class Thread implements Connection {
  readonly #worker = new Worker(new URL('./sqlite-thread.js', import.meta.url), { execArgv: [] })
  #pending?: (message: Reply) => void
  #failed = false

  constructor() {
    const fail = () => {
      this.#failed = true
      this.#pending?.({ error: 'backend_unavailable' })
    }
    this.#worker.on('error', fail)
    this.#worker.on('exit', fail)
    this.#worker.on('messageerror', fail)
    this.#worker.on('message', (reply: Reply) => this.#pending?.(reply))
  }

  exchange(request: Operation): Promise<Row[] | number> {
    check(!this.#failed && !this.#pending, 'backend_unavailable')
    return new Promise((resolve, reject) => {
      this.#pending = reply => {
        this.#pending = undefined
        if (reply.busy) reject(new SQLiteBusyError(reply.busy))
        else if (reply.error) reject(new JobLoomError(reply.error))
        else resolve(reply.result!)
      }
      try { this.#worker.postMessage(request) } catch { this.#pending({ error: 'backend_unavailable' }) }
    })
  }

  query(sql: string, values: Value[]) {
    return this.exchange({ op: 'query', sql, values }) as Promise<Row[]>
  }
  execute(sql: string, values: Value[]) {
    return this.exchange({ op: 'execute', sql, values }) as Promise<number>
  }
  async stop() {
    try { if (!this.#failed) await this.exchange({ op: 'close' }) } finally { await this.#worker.terminate() }
  }
}

export class SQLiteDriver extends Driver {
  readonly wakeup = new Wakeup()
  readonly #connection = new Thread()
  #tail = Promise.resolve()
  #closing?: Promise<void>

  private constructor(layout: Layout) { super(layout) }

  static async open(options: SQLiteOptions) {
    const layout = new Layout('sqlite', options)
    const path = text(options.path), busyTimeoutMs = integer(options.busyTimeoutMs ?? 5000, 1, 60000)
    const preserveJournalMode = options.preserveJournalMode ?? false
    check(!/^file:/i.test(path) && !path.includes('://') && !/[?#]/.test(path))
    check(typeof preserveJournalMode === 'boolean' && (!layout.readOnly || path !== ':memory:'))
    let db: SQLiteDriver | undefined
    try {
      if (!layout.autoMigrate && path !== ':memory:') check((await stat(path)).isFile(), 'backend_unavailable')
      db = new SQLiteDriver(layout)
      await db.#connection.exchange({ op: 'open', options: { path, busyTimeoutMs, preserveJournalMode, readOnly: layout.readOnly } })
      await db.initialize()
      return db
    } catch (error) {
      await db?.close().catch(() => {})
      throw sqliteError(error)
    }
  }

  // A read on this same connection must never see a half-applied transaction.
  #serialize<T>(fn: () => Promise<T>) {
    const task = this.#tail.then(fn)
    this.#tail = task.then(() => {}, () => {})
    return task
  }

  async run<T>(write: boolean, fn: Transaction<T>): Promise<T> {
    this.assertOpen(write)
    return this.#serialize(async () => {
      this.assertOpen(write)
      const start = performance.now()
      for (let attempt = 0; ; attempt++) {
        const q = new Session(this.layout, this.#connection)
        let active = false, committing = false
        try {
          if (write) {
            await q.exec('BEGIN IMMEDIATE')
            active = true
          }
          const result = await fn(q)
          if (write) {
            committing = true
            await q.exec('COMMIT')
            if (q.wakeAfterCommit) this.wakeup.notify()
          }
          return result
        } catch (error) {
          const failure = sqliteError(error)
          if (active) {
            try { await q.exec('ROLLBACK') } catch {
              // Unknown transaction state is fatal to this connection.
              this.markClosed()
              await this.#connection.stop().catch(() => {})
              throw new JobLoomError(committing ? 'outcome_unknown' : 'backend_unavailable')
            }
          }
          if (!(failure instanceof SQLiteBusyError)) {
            if (committing) throw new JobLoomError('outcome_unknown')
            throw failure
          }
          // Restart the entire owned transaction, never just its last SQL.
          if (attempt >= 3 || performance.now() - start >= 5000 || this.closed) throw failure
          await wait(5 * 2 ** attempt)
        }
      }
    })
  }

  async close() {
    if (!this.closed) {
      this.markClosed()
      this.#closing = this.#serialize(() => this.#connection.stop())
    }
    return this.#closing
  }
}
