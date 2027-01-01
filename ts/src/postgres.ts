/** PostgreSQL storage. Install the optional pg peer only in PostgreSQL hosts. */
import { admit } from './sql/admission.js'
import { SqlBackend } from './sql/backend.js'
import { Session, sqlError } from './sql/driver.js'
import { PGConnection, PGDriver } from './sql/pg-driver.js'
import type { PostgresOptions, PostgresTransaction } from './sql/pg-driver.js'
import type { EnqueueRequest } from './worker/domain.js'
import { check, normalizeEnqueue } from './worker/validation.js'
import { localWakeups } from './worker/wakeup.js'

export type { DatabaseNamingConfig } from './sql/driver.js'
export type { PostgresOptions, PostgresTransaction }

/** Pool-backed PostgreSQL with durable expiring leader generations. */
export class PostgresBackend extends SqlBackend {
  private constructor(driver: PGDriver) {
    super(driver)
    if (driver.wakeup) localWakeups.set(this, driver.wakeup)
  }

  /** Verify an existing ledger or explicitly initialize an empty namespace. */
  static async open(options: PostgresOptions) {
    return new PostgresBackend(await PGDriver.open(options))
  }

  /** Borrow a connected client in a host-owned transaction on the same
   * database. No implicit BEGIN, retry, commit, rollback or pool release. */
  async enqueueInTx(transaction: PostgresTransaction, request: EnqueueRequest) {
    this.driver.assertOpen(true)
    const input = normalizeEnqueue(request)
    try {
      check(transaction && typeof transaction.getTransactionStatus === 'function' && transaction.getTransactionStatus() === 'T')
      return await admit(new Session(this.driver.layout, new PGConnection(transaction)), input)
    } catch (error) { throw sqlError(error) }
  }
}
