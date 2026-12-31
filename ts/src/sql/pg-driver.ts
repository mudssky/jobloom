import { Pool } from 'pg'
import type { PoolClient } from 'pg'
import { JobLoomError } from '../worker/domain.js'
import { check, integer, text } from '../worker/validation.js'
import { Driver, Layout, Session, sqlError } from './driver.js'
import type { Connection, Row, SqlOptions, Transaction, Value } from './driver.js'

export interface PostgresOptions extends SqlOptions {
  /** A service-owned PostgreSQL connection URL. Never expose to an Ops client. */
  dsn: string
  maxConnections?: number
}

/** A connected pg.Client or PoolClient already inside the host's BEGIN. */
export interface PostgresTransaction {
  getTransactionStatus(): string | null
  query(sql: string, values: Value[]): Promise<{ rows: Row[]; rowCount: number | null }>
}

// Only internal SQL templates contain markers. No user value is interpolated.
function postgres(sql: string) {
  let index = 0
  return sql.replace(/\?/g, () => '$' + ++index)
}

export class PGConnection implements Connection {
  constructor(private readonly client: PostgresTransaction) {}

  async query(sql: string, values: Value[]) {
    return (await this.client.query(postgres(sql), values)).rows
  }

  async execute(sql: string, values: Value[]) {
    return (await this.client.query(postgres(sql), values)).rowCount ?? 0
  }
}

export class PGDriver extends Driver {
  readonly #pool: Pool
  #closing?: Promise<void>

  private constructor(layout: Layout, url: string, max: number) {
    super(layout)
    this.#pool = new Pool({ connectionString: url, max, connectionTimeoutMillis: 5000 })
    this.#pool.on('error', () => this.disconnect())
  }

  static async open(options: PostgresOptions) {
    const layout = new Layout('postgres', options)
    const dsn = text(options.dsn), max = integer(options.maxConnections ?? 10, 1, 1024)
    check(/^postgres(ql)?:\/\//.test(dsn))
    let db: PGDriver | undefined
    try {
      db = new PGDriver(layout, dsn, max)
      await db.initialize()
      return db
    } catch (error) {
      await db?.close().catch(() => {})
      throw sqlError(error)
    }
  }

  async run<T>(write: boolean, fn: Transaction<T>): Promise<T> {
    this.assertOpen(write)
    let client: PoolClient | undefined, active = false, broken = false, committing = false
    const lost = () => { broken = true; this.disconnect() }
    try {
      client = await this.#pool.connect()
      client.on('error', lost)
      if (write || this.layout.readOnly) {
        await client.query(write ? 'BEGIN' : 'BEGIN READ ONLY')
        active = true
      }
      const result = await fn(new Session(this.layout, new PGConnection(client)))
      if (active) {
        committing = true
        const result = await client.query('COMMIT')
        check(result.command === 'COMMIT', 'backend_unavailable')
      }
      return result
    } catch (error) {
      if (committing) {
        // A socket failure after sending COMMIT cannot justify replaying work.
        lost()
        throw new JobLoomError(write ? 'outcome_unknown' : 'backend_unavailable')
      }
      if (client && active && !broken) {
        try { await client.query('ROLLBACK') } catch { lost() }
      }
      const failure = sqlError(error)
      if (failure.code === 'backend_unavailable') lost()
      throw failure
    } finally {
      if (client) {
        client.off('error', lost)
        client.release(broken)
      }
    }
  }

  async close() {
    if (!this.closed) {
      this.markClosed()
      this.#closing = this.#pool.end().catch(() => { throw new JobLoomError('backend_unavailable') })
    }
    return this.#closing
  }
}
