import { mkdtemp, rm } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'
import { SQLiteBackend } from 'jobloom/sqlite'

export const postgresEnabled = process.env.JOBLOOM_TEST_EPHEMERAL === '1' && !!process.env.JOBLOOM_TEST_PG_DSN

export async function sqliteFixture(t) {
  const root = await mkdtemp(fileURLToPath(new URL('./.jobloom-test-', import.meta.url)))
  const path = root + '/queue.db'
  const backends = []
  t.after(async () => {
    try { await Promise.all(backends.map(store => store.close())) }
    finally { await rm(root, { recursive: true }) }
  })
  async function open(options = {}) {
    const store = await SQLiteBackend.open({ path, naming: { tablePrefix: 'suite_' }, ...options })
    backends.push(store)
    return store
  }
  return { path, open, store: await open({ autoMigrate: true }), peer: await open() }
}

export async function pgFixture(t) {
  if (!postgresEnabled) throw new Error('a dedicated ephemeral PostgreSQL server is required')
  const { Pool } = await import('pg')
  const { PostgresBackend } = await import('jobloom/postgres')
  const dsn = process.env.JOBLOOM_TEST_PG_DSN
  const schema = 'jobloomts_' + crypto.randomUUID().replaceAll('-', '')
  const backends = []
  const pool = new Pool({ connectionString: dsn, max: 4 })
  pool.on('error', () => {})
  async function open({ naming, ...options } = {}) {
    const store = await PostgresBackend.open({
      dsn, naming: { tablePrefix: 'suite_', ...naming, schema }, ...options,
    })
    backends.push(store)
    return store
  }
  t.after(async () => {
    try {
      await Promise.all(backends.map(store => store.close()))
      // A generated test-local namespace only, never a supplied schema.
      if (!/^jobloomts_[a-f0-9]{32}$/.test(schema)) throw new Error('bad test namespace')
      await pool.query('DROP SCHEMA IF EXISTS "' + schema + '" CASCADE')
    } catch { throw new Error('failed to clean up the isolated PostgreSQL schema') }
    finally { await pool.end() }
  })
  return { schema, open, pool, store: await open({ autoMigrate: true }), peer: await open() }
}
