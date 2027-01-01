import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { eventually, runConformance } from './conformance.mjs'
import { exactOrdinals, runSqlChecks } from './sql-checks.mjs'
import { pgFixture, postgresEnabled } from './sql-fixture.mjs'

if (postgresEnabled) {
  runConformance('postgres', pgFixture)
  runSqlChecks('postgres', pgFixture)

  test('postgres validates the eventual Job JSONB before persisting a dispatch or finish policy', async t => {
    const { store, peer } = await pgFixture(t)
    const target = { queue: 'bulk', jobType: 'fetch', payloadJson: '{"private":"VALUE\\u0000"}' }
    const bad = { id: 's', intervalSeconds: 5, expectedRevision: 0, target }
    const invalid = error => error.code === 'invalid_argument' && !String(error).includes('VALUE')
    await assert.rejects(store.declareSchedule(bad), invalid)
    assert.deepEqual(await peer.listScheduleDefinitions(), [])
    const created = await store.declareSchedule({ ...bad, target: { ...target, payloadJson: '{}' } })
    await assert.rejects(store.declareSchedule({ ...bad, expectedRevision: 1 }), invalid)
    assert.deepEqual(await peer.listScheduleDefinitions(), [created])
    assert.equal((await peer.getDispatchState('s')).target.payload_json, '{}')
    await assert.rejects(store.submitRun({ taskType: 'x', items: [{}], onFinish: target }), invalid)
    assert.deepEqual(await peer.listRuns(), [])
    assert.deepEqual(await peer.listJobs(), [])
  })

  test('postgres config commits notify listeners even when the Node worker polls', async t => {
    const { store, schema, pool } = await pgFixture(t)
    const listener = await pool.connect()
    const channel = 'jlq_' + createHash('sha256').update(schema + ':suite_').digest('hex').slice(0, 32)
    let notifications = 0
    listener.on('notification', msg => { if (msg.channel === channel) notifications++ })
    try {
      await listener.query('LISTEN ' + channel)
      await store.upsertConfig({ scopeType: 'global', scopeId: 'default', config: { draining: true } })
      await eventually(() => notifications === 1, 'missing upsert notification')
      assert.equal(await store.deleteConfig('global', 'default'), true)
      await eventually(() => notifications === 2, 'missing delete notification')
    } finally { listener.release(true) }
  })

  test('postgres C24 stale leader after disconnect cannot advance the shared cursor', { timeout: 12000 }, async t => {
    const { store: a, peer: b, open } = await pgFixture(t)
    const start = await a.now(), due = start + 2000
    const state = await a.upsertSchedule({ id: 's', intervalSeconds: 10, mode: 'leader' }, due)
    const old = await a.tryAcquire('scheduler', 'a', 1000)
    assert.ok(old)
    // Drop the actual pool and all physical connections without releasing
    // the durable lease. Other tests and the peer connection are untouched.
    await a.close()
    assert.equal(old.lost.aborted, true)
    assert.equal(await b.tryAcquire('scheduler', 'b', 5000), undefined)
    await eventually(async () => await b.now() >= old.expiresAt + 100, 'original lease did not expire')
    const current = await b.tryAcquire('scheduler', 'b', 5000)
    assert.ok(BigInt(current.generation) > BigInt(old.generation))
    const reconnected = await open()
    assert.equal(await reconnected.renew(old, 5000), undefined)
    assert.equal(await reconnected.release(old), false)
    await eventually(async () => await b.now() >= due, 'schedule is not due')
    const req = { scheduleId: 's', expectedRevision: state.revision, scheduledFor: due, nextRunAt: due + 10000, triggerSource: 'schedule' }
    await assert.rejects(reconnected.claimScheduleRun({ ...req, instanceId: 'a', leader: old }), { code: 'fencing_mismatch' })
    // A new process need not have the old cancellation signal. The row
    // generation, not the in-process boolean, must still fence it out.
    const stale = { ...old, lost: new AbortController().signal }
    await assert.rejects(reconnected.claimScheduleRun({ ...req, instanceId: 'a', leader: stale }), { code: 'fencing_mismatch' })
    const live = await b.claimScheduleRun({ ...req, instanceId: 'b', leader: current })
    assert.equal(live.instanceId, 'b')
    assert.equal(current.lost.aborted, false)
    const rows = await reconnected.listScheduleRuns('s')
    assert.deepEqual(rows.map(run => [run.id, run.instanceId, run.scheduledFor]), [[live.id, 'b', due]])
    assert.equal((await reconnected.getSchedule('s')).nextRunAt, due + 10000)
    assert.equal(await b.release(current), true)
  })

  test('postgres external transaction remains usable after conflicts, rollback and commit belong to the host', async t => {
    const { store, peer, pool, schema } = await pgFixture(t)
    const client = await pool.connect()
    const request = { jobType: 'fetch', submissionId: 'once', dedupKey: 'key' }
    try {
      await client.query('CREATE TABLE ' + schema + '.host_data(id integer PRIMARY KEY)')
      await assert.rejects(store.enqueueInTx(client, request), { code: 'invalid_argument' })
      await client.query('BEGIN')
      await client.query('INSERT INTO ' + schema + '.host_data VALUES (1)')
      const one = await store.enqueueInTx(client, request)
      const two = await store.enqueueInTx(client, request)
      assert.equal(one.job.id, two.job.id)
      assert.equal(two.deduplicated, true)
      await assert.rejects(store.enqueueInTx(client, { ...request, submissionId: 'other' }), { code: 'already_exists' })
      assert.equal(client.getTransactionStatus(), 'T')
      assert.equal((await peer.listJobs()).length, 0)
      assert.equal((await client.query('SELECT id FROM ' + schema + '.suite_jobs')).rows[0].id, one.job.id)
      await client.query('ROLLBACK')
      assert.equal((await peer.listJobs()).length, 0)
      assert.equal((await client.query('SELECT id FROM ' + schema + '.host_data')).rows.length, 0)
      await client.query('BEGIN')
      await client.query('INSERT INTO ' + schema + '.host_data VALUES (2)')
      const admitted = await store.enqueueInTx(client, request)
      assert.equal(client.getTransactionStatus(), 'T')
      await client.query('COMMIT')
      assert.equal((await peer.getJob(admitted.job.id)).submissionId, 'once')
      assert.equal((await client.query('SELECT id FROM ' + schema + '.host_data')).rows[0].id, 2)
    } finally {
      if (client.getTransactionStatus() !== 'I') await client.query('ROLLBACK')
      client.release()
    }
  })

  test('postgres SKIP LOCKED crosses a full candidate page and a locked parent without overclaiming', async t => {
    const { store, peer, pool, schema } = await pgFixture(t)
    const urgent = await store.submitRun({
      taskType: 'fetch', items: [{ priority: 100 }], runConcurrency: 1,
    })
    await store.enqueueBatch(Array.from({ length: 68 }, () => ({ jobType: 'fetch', priority: 50 })))
    const { job: next } = await store.enqueue({ jobType: 'fetch', priority: 0 })
    const locker = await pool.connect()
    let timer
    try {
      await locker.query('BEGIN')
      await locker.query('SELECT id FROM ' + schema + '.suite_runs WHERE id=$1 FOR UPDATE', [urgent.id])
      const locked = await locker.query('SELECT id FROM ' + schema + '.suite_jobs WHERE priority=50 FOR UPDATE')
      assert.equal(locked.rows.length, 68)
      const pending = peer.claim({ workerId: 'worker', limit: 2 })
      const timeout = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('claim waited on a locked row')), 3000) })
      const result = await Promise.race([pending, timeout])
      assert.deepEqual(result.map(item => item.job.id), [next.id])
      assert.equal((await peer.getRun(urgent.id)).runningItems, 0)
    } finally {
      clearTimeout(timer)
      await locker.query('ROLLBACK')
      locker.release()
    }
    assert.equal((await peer.claim({ workerId: 'worker' }))[0].job.runId, urgent.id)
  })

  test('postgres a blocked heartbeat must resample clock_timestamp after obtaining the Job lock', async t => {
    const { store, peer, pool, schema } = await pgFixture(t)
    await store.enqueue({ jobType: 'fetch' })
    const locker = await pool.connect()
    let heartbeat
    try {
      const [claim] = await store.claim({ workerId: 'worker', leaseMs: 350 })
      await locker.query('BEGIN')
      await locker.query('SELECT id FROM ' + schema + '.suite_jobs WHERE id=$1 FOR UPDATE', [claim.job.id])
      assert.ok(await peer.now() < claim.job.lockedUntil)
      heartbeat = assert.rejects(peer.heartbeat(claim.owner, 30000), { code: 'fencing_mismatch' })
      await eventually(async () => await store.now() >= claim.job.lockedUntil, 'lease not expired')
    } finally {
      await locker.query('ROLLBACK')
      locker.release()
    }
    await heartbeat
    assert.equal((await store.rescueExpiredLeases()).length, 1)
  })

  test('postgres schema isolation, migration lock, canonical ledger and unsafe naming rejection', async t => {
    const { pool, schema, open } = await pgFixture(t)
    const { PostgresBackend } = await import('jobloom/postgres')
    const naming = { tablePrefix: 'concurrent_' }
    await Promise.all([open({ autoMigrate: true, naming }), open({ autoMigrate: true, naming })])
    const ledger = (await pool.query('SELECT version,checksum FROM ' + schema + '.concurrent_schema_migrations ORDER BY version')).rows
    const expected = ['0001', '0002', '0003', '0004', '0005', '0006'].map(version => {
      const suffix = version === '0001' ? '' : '_' + version
      const ddl = readFileSync(new URL('../contracts/postgres' + suffix + '.sql', import.meta.url))
      return { version, checksum: createHash('sha256').update(ddl).digest('hex') }
    })
    assert.deepEqual(ledger, expected)
    const index = await pool.query('SELECT indexname FROM pg_catalog.pg_indexes WHERE schemaname=$1 AND indexname=$2',
      [schema, 'idx_concurrent_jobs_claim'])
    assert.equal(index.rows.length, 1)
    for (const invalid of [{ tablePrefix: 'a;drop' }, { tablePrefix: 'x'.repeat(41) }, { schema: 'bad"name' }, { schema: 'A' }]) {
      await assert.rejects(PostgresBackend.open({ dsn: process.env.JOBLOOM_TEST_PG_DSN, naming: invalid }),
        { code: 'invalid_argument' })
    }
    await pool.query('CREATE TABLE ' + schema + '.old_jobs(id TEXT)')
    await assert.rejects(open({ autoMigrate: true, naming: { tablePrefix: 'old_' } }), { code: 'invalid_state_transition' })
    await pool.query("INSERT INTO " + schema + ".concurrent_schema_migrations(version,checksum) VALUES ('9999','future')")
    await assert.rejects(open({ autoMigrate: true, naming }), { code: 'invalid_state_transition' })
    await pool.query("DELETE FROM " + schema + ".concurrent_schema_migrations WHERE version='9999'")
    await pool.query("UPDATE " + schema + ".concurrent_schema_migrations SET checksum='drift' WHERE version='0002'")
    await assert.rejects(open({ readOnly: true, naming }), { code: 'invalid_state_transition' })
    await assert.rejects(open({ autoMigrate: true, naming }), { code: 'invalid_state_transition' })
  })

  test('postgres carries full int64 job, attempt and leader identities without JS Number', async t => {
    const { store, peer, pool, schema } = await pgFixture(t)
    await exactOrdinals(store, peer,
      (id, value) => pool.query('UPDATE ' + schema + '.suite_jobs SET fencing_token=$1 WHERE id=$2', [value, id]),
      value => pool.query('UPDATE ' + schema + '.suite_leader_leases SET generation=$1', [value]))
  })
}
