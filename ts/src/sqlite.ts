/** Native SQLite storage for Node and Bun. No third-party SQLite driver. */
import { admit } from './sql/admission.js'
import { SqlBackend } from './sql/backend.js'
import { Session } from './sql/driver.js'
import { SQLiteDriver } from './sql/sqlite-driver.js'
import type { SQLiteOptions } from './sql/sqlite-driver.js'
import { nativeConnection, sqliteError } from './sql/sqlite-native.js'
import type { SQLiteTransaction } from './sql/sqlite-native.js'
import type { EnqueueRequest } from './worker/domain.js'
import { check, normalizeEnqueue } from './worker/validation.js'
import { localWakeups } from './worker/wakeup.js'

export type { DatabaseNamingConfig } from './sql/driver.js'
export type { SQLiteOptions, SQLiteTransaction }
export { SQLiteBusyError } from './sql/sqlite-native.js'

/** Managed statements use a single dedicated SQLite worker thread. */
export class SQLiteBackend extends SqlBackend {
  private constructor(driver: SQLiteDriver) {
    super(driver)
    localWakeups.set(this, driver.wakeup)
  }

  /** Verify an existing ledger or explicitly initialize an empty namespace. */
  static async open(options: SQLiteOptions) {
    return new SQLiteBackend(await SQLiteDriver.open(options))
  }

  /** Use a host-owned connection to the same file and namespace after BEGIN.
   * Never retries, commits or rolls back. On SQLITE_BUSY_SNAPSHOT restart the
   * entire host transaction on a fresh snapshot. */
  async enqueueInTx(transaction: SQLiteTransaction, request: EnqueueRequest) {
    this.driver.assertOpen(true)
    const input = normalizeEnqueue(request)
    try {
      check(transaction && (transaction.isTransaction === true || transaction.inTransaction === true))
      return await admit(new Session(this.driver.layout, nativeConnection(transaction)), input)
    } catch (error) { throw sqliteError(error) }
  }
}
