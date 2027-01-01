import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { SQLiteBackend, SQLiteBusyError } from 'jobloom/sqlite'
import { runConformance } from './conformance.mjs'
import { exactOrdinals, runSqlChecks } from './sql-checks.mjs'
import { sqliteFixture } from './sql-fixture.mjs'

runConformance('sqlite', sqliteFixture)
runSqlChecks('sqlite', sqliteFixture)

test('sqlite C27 WAL snapshot upgrade and immediate writer contention stay caller-owned', async t => {
  const { path, store, peer } = await sqliteFixture(t)
  const a = new DatabaseSync(path), b = new DatabaseSync(path)
  const req = { jobType: 'fetch', submissionId: 'req' }
  try {
    a.exec('PRAGMA busy_timeout=20')
    b.exec('PRAGMA busy_timeout=20')
    assert.equal(a.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
    a.exec('BEGIN DEFERRED')
    assert.equal(a.prepare('SELECT count(*) AS n FROM suite_jobs').get().n, 0)
    const { job: other } = await peer.enqueue({ jobType: 'fetch' })
    await assert.rejects(store.enqueueInTx(a, req),
      error => error instanceof SQLiteBusyError && error.sqliteCode === 'SQLITE_BUSY_SNAPSHOT')
    assert.equal(a.isTransaction, true)
    assert.equal(a.prepare('SELECT count(*) AS n FROM suite_jobs').get().n, 0)
    a.exec('ROLLBACK')
    b.exec('BEGIN IMMEDIATE')
    assert.throws(() => a.exec('BEGIN IMMEDIATE'), { errcode: 5 })
    assert.equal(b.isTransaction, true)
    assert.equal(a.isTransaction, false)
    b.exec('ROLLBACK')
    a.exec('BEGIN IMMEDIATE')
    const { job: admitted } = await store.enqueueInTx(a, req)
    assert.equal(a.isTransaction, true)
    a.exec('COMMIT')
    const rows = await peer.listJobs()
    assert.equal(rows.length, 2)
    assert.equal(rows.find(j => j.id === other.id).status, 'pending')
    const saved = rows.find(j => j.id === admitted.id)
    assert.equal(saved.status, 'pending')
    assert.equal(saved.submissionId, 'req')
  } finally {
    a.close()
    b.close()
  }
})

test('sqlite transaction groups business writes and enqueues; host rollback remains authoritative', async t => {
  const { path, store, peer } = await sqliteFixture(t)
  const raw = new DatabaseSync(path)
  const req = { jobType: 'fetch', submissionId: 'request' }
  try {
    await assert.rejects(store.enqueueInTx(raw, req), { code: 'invalid_argument' })
    raw.exec('CREATE TABLE host_data (id INTEGER PRIMARY KEY)')
    raw.exec('BEGIN IMMEDIATE; INSERT INTO host_data VALUES (1)')
    const out = await store.enqueueInTx(raw, req)
    assert.equal((await peer.listJobs()).length, 0)
    assert.equal(raw.prepare('SELECT id FROM suite_jobs').get().id, out.job.id)
    raw.exec('ROLLBACK')
    assert.equal((await peer.listJobs()).length, 0)
    assert.equal(raw.prepare('SELECT count(*) AS n FROM host_data').get().n, 0)
    raw.exec('BEGIN IMMEDIATE; INSERT INTO host_data VALUES (2)')
    const retry = await store.enqueueInTx(raw, req)
    assert.notEqual(retry.job.id, out.job.id)
    raw.exec('COMMIT')
    assert.equal((await peer.getJob(retry.job.id)).submissionId, 'request')
    assert.equal(raw.prepare('SELECT id FROM host_data').get().id, 2)
  } finally { raw.close() }
})

test('sqlite writer retries are bounded and do not freeze the host event loop', { timeout: 4000 }, async t => {
  const { path, open, peer } = await sqliteFixture(t)
  const writer = await open({ busyTimeoutMs: 15 })
  const lock = new DatabaseSync(path)
  let release
  try {
    lock.exec('BEGIN IMMEDIATE')
    const start = performance.now()
    await assert.rejects(writer.enqueue({ jobType: 'blocked' }),
      error => error instanceof SQLiteBusyError && error.sqliteCode === 'SQLITE_BUSY')
    const elapsed = performance.now() - start
    assert.ok(elapsed >= 35 && elapsed < 2000)
    assert.equal((await peer.listJobs()).length, 0)
    let timerRan = false
    release = setTimeout(() => { timerRan = true; lock.exec('ROLLBACK') }, 40)
    const admitted = await writer.enqueue({ jobType: 'fetch', submissionId: 'admitted' })
    assert.equal(timerRan, true)
    assert.deepEqual((await peer.listJobs()).map(j => j.id), [admitted.job.id])
  } finally {
    clearTimeout(release)
    lock.close()
  }
})

test('sqlite migration ledger fingerprints canonical bytes and rejects unversioned or drifted namespaces', async t => {
  const { path, open } = await sqliteFixture(t)
  const raw = new DatabaseSync(path)
  try {
    const canonical1 = readFileSync(new URL('../contracts/sqlite.sql', import.meta.url))
    const canonical2 = readFileSync(new URL('../contracts/sqlite_0002.sql', import.meta.url))
    const canonical3 = readFileSync(new URL('../contracts/sqlite_0003.sql', import.meta.url))
    const canonical4 = readFileSync(new URL('../contracts/sqlite_0004.sql', import.meta.url))
    const canonical5 = readFileSync(new URL('../contracts/sqlite_0005.sql', import.meta.url))
    const ledger = raw.prepare('SELECT version,checksum FROM suite_schema_migrations ORDER BY version').all()
    assert.equal(ledger.length, 5)
    assert.equal(ledger[0].version, '0001')
    assert.equal(ledger[0].checksum, createHash('sha256').update(canonical1).digest('hex'))
    assert.equal(ledger[1].version, '0002')
    assert.equal(ledger[1].checksum, createHash('sha256').update(canonical2).digest('hex'))
    assert.equal(ledger[2].version, '0003')
    assert.equal(ledger[2].checksum, createHash('sha256').update(canonical3).digest('hex'))
    assert.equal(ledger[3].version, '0004')
    assert.equal(ledger[3].checksum, createHash('sha256').update(canonical4).digest('hex'))
    assert.equal(ledger[4].version, '0005')
    assert.equal(ledger[4].checksum, createHash('sha256').update(canonical5).digest('hex'))
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='idx_suite_jobs_claim'").get().name, 'idx_suite_jobs_claim')
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='idx_suite_jobs_conc'").get().name, 'idx_suite_jobs_conc')
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='suite_workers'").get().name, 'suite_workers')
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='suite_resource_limits'").get().name, 'suite_resource_limits')
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='suite_configs'").get().name, 'suite_configs')
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='suite_config_schemas'").get().name, 'suite_config_schemas')
    for (const tablePrefix of ['X_', 'bad"prefix', 'bad;drop', 'q'.repeat(41)]) {
      await assert.rejects(open({ autoMigrate: true, naming: { tablePrefix } }), { code: 'invalid_argument' })
    }
    // SQLite ignores the PostgreSQL-only schema setting.
    await open({ naming: { schema: 'unused-schema', tablePrefix: 'suite_' } })
    await assert.rejects(open({ naming: { tablePrefix: 'new_' } }), { code: 'invalid_state_transition' })
    raw.exec('CREATE TABLE old_jobs(id TEXT)')
    await assert.rejects(open({ autoMigrate: true, naming: { tablePrefix: 'old_' } }), { code: 'invalid_state_transition' })
    assert.equal(raw.prepare("SELECT name FROM sqlite_schema WHERE name='old_schema_migrations'").get(), undefined)
    raw.exec("INSERT INTO suite_schema_migrations VALUES('9999','future',0)")
    await assert.rejects(open({ autoMigrate: true }), { code: 'invalid_state_transition' })
    // A valid ledger prefix is insufficient if later tables already exist.
    raw.exec("DELETE FROM suite_schema_migrations WHERE version IN ('9999','0005')")
    await assert.rejects(open({ autoMigrate: true }), { code: 'invalid_state_transition' })
    raw.prepare("INSERT INTO suite_schema_migrations VALUES('0005',?,0)").run(ledger[4].checksum)
    raw.exec("UPDATE suite_schema_migrations SET checksum='mismatch' WHERE version='0002'")
    await assert.rejects(open(), { code: 'invalid_state_transition' })
    await assert.rejects(open({ readOnly: true }), { code: 'invalid_state_transition' })
    assert.equal(raw.prepare("SELECT checksum FROM suite_schema_migrations WHERE version='0002'").get().checksum, 'mismatch')
    await assert.rejects(SQLiteBackend.open({ path: path + '?mode=ro', autoMigrate: true }), { code: 'invalid_argument' })
  } finally { raw.close() }
})

test('sqlite upgrades an existing 0001 database without losing existing jobs', async t => {
  const { path, open } = await sqliteFixture(t)
  const raw = new DatabaseSync(path)
  try {
    const ddl0001 = readFileSync(new URL('../contracts/sqlite.sql', import.meta.url), 'utf8')
      .replace(/\b(idx_|uq_)?jobloom_([a-z0-9_]+)\b/g, (_m, idx, suffix) => '"' + (idx ?? '') + 'legacy_' + suffix + '"')
    const sum1 = createHash('sha256').update(readFileSync(new URL('../contracts/sqlite.sql', import.meta.url))).digest('hex')
    const sum2 = createHash('sha256').update(readFileSync(new URL('../contracts/sqlite_0002.sql', import.meta.url))).digest('hex')
    const sum3 = createHash('sha256').update(readFileSync(new URL('../contracts/sqlite_0003.sql', import.meta.url))).digest('hex')
    const sum4 = createHash('sha256').update(readFileSync(new URL('../contracts/sqlite_0004.sql', import.meta.url))).digest('hex')
    const sum5 = createHash('sha256').update(readFileSync(new URL('../contracts/sqlite_0005.sql', import.meta.url))).digest('hex')
    raw.exec(ddl0001)
    raw.prepare('INSERT INTO legacy_schema_migrations (version,checksum,applied_at) VALUES (?,?,?)').run('0001', sum1, 1000)
    raw.prepare(
      "INSERT INTO legacy_jobs (id,queue,job_type,priority,status,payload_json,attempts,max_attempts,fencing_token,run_at,created_at,updated_at) " +
      "VALUES ('legacy_j1','default','fetch',0,'pending','{\"v\":1}',0,3,0,1000,1000,1000)",
    ).run()
    // Non-migrating open refuses an unmigrated 0001 namespace.
    await assert.rejects(open({ naming: { tablePrefix: 'legacy_' } }), { code: 'invalid_state_transition' })
    const upgraded = await open({ autoMigrate: true, naming: { tablePrefix: 'legacy_' } })
    const existing = await upgraded.getJob('legacy_j1')
    assert.equal(existing.id, 'legacy_j1')
    assert.equal(existing.concurrencyKey, undefined)
    assert.deepEqual(existing.payload, { v: 1 })
    const ledger = raw.prepare('SELECT version,checksum FROM legacy_schema_migrations ORDER BY version').all()
    assert.deepEqual(ledger.map(row => ({ ...row })), [
      { version: '0001', checksum: sum1 },
      { version: '0002', checksum: sum2 },
      { version: '0003', checksum: sum3 },
      { version: '0004', checksum: sum4 },
      { version: '0005', checksum: sum5 },
    ])
    await upgraded.setResourceLimit({ resourceKey: 'site:a', maxConcurrency: 1 })
    assert.equal((await upgraded.getResourceLimit('site:a')).maxConcurrency, 1)
  } finally { raw.close() }
})

test('sqlite carries full int64 job, attempt and leader identities without JS Number', async t => {
  const { path, store, peer } = await sqliteFixture(t)
  const raw = new DatabaseSync(path)
  try {
    await exactOrdinals(store, peer,
      (id, value) => raw.prepare('UPDATE suite_jobs SET fencing_token=? WHERE id=?').run(BigInt(value), id),
      value => raw.prepare('UPDATE suite_leader_leases SET generation=?').run(BigInt(value)))
  } finally { raw.close() }
})
