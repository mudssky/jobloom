import assert from 'node:assert/strict'
import { createHash, randomBytes } from 'node:crypto'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Client } from 'pg'
import { PostgresBackend } from 'jobloom/postgres'
import { JobLoom } from 'jobloom/worker'
import { Session } from '../dist/sql/driver.js'
import { localWakeups } from '../dist/worker/wakeup.js'
import { eventually } from './conformance.mjs'
import { changed, controls } from './governance-fixture.mjs'
import { config, open, redisEnabled } from './redis-fixture.mjs'
import { proxy } from './redis-proxy.mjs'
import { pgFixture, postgresEnabled } from './sql-fixture.mjs'

if (postgresEnabled) {
  test('postgres C42 release of a skipped alternate before assignment preserves its priority', async t => {
    const { store, peer } = await pgFixture(t)
    const holder = async key => {
      await store.setResourceLimit({ resourceKey: key, maxConcurrency: 1 })
      await store.enqueue({ jobType: 'fetch', queue: 'hold', concurrencyKey: key })
      return (await store.claim({ ...controls, queue: 'hold' }))[0].owner
    }
    await holder('Z')
    const release = await holder('A')
    const job = (concurrencyKey, priority) => ({ jobType: 'fetch', concurrencyKey, priority })
    const [target] = await store.enqueueBatch([
      job('M', 1), ...Array(128).fill(job('Z', 3)), ...Array(128).fill(job('A', 2)),
      ...Array.from({ length: 27 }, (_, i) => job('tail-' + i, 0)),
    ])
    const exec = Session.prototype.exec, batches = []
    let released = false
    // Settlement releases capacity without locking the resource row. Commit
    // it on a second connection immediately before reserving the alternate.
    const probe = t.mock.method(Session.prototype, 'exec', async function (sql, args) {
      if (sql.includes('ordered_keys')) batches.push(args.slice(1))
      if (!released && sql.startsWith('UPDATE ' + this.t.jobs + " SET status='running'")) {
        released = true
        await peer.complete(release)
      }
      return exec.call(this, sql, args)
    })
    const claimed = await store.claim(controls)
    probe.mock.restore()
    assert.equal(released, true)
    assert.deepEqual(batches, [['A', 'M', 'Z']])
    assert.deepEqual(claimed.map(r => r.job.id), [])
    assert.equal((await peer.getJob(target.id)).attempts, 0)
    assert.equal((await store.claim(controls))[0].job.concurrencyKey, 'A')
  })

  test('postgres C42 a locked alternate head cannot authorize skipping its unseen successors',
    { timeout: 15000 }, async t => {
      const { store, peer, pool, schema } = await pgFixture(t)
      await store.setResourceLimit({ resourceKey: 'A', maxConcurrency: 1 })
      await store.setResourceLimit({ resourceKey: 'B', maxConcurrency: 1 })
      await store.enqueue({ jobType: 'fetch', queue: 'held', concurrencyKey: 'A' })
      await store.claim({ ...controls, queue: 'held' })
      for (const queue of ['job', 'parent']) {
        const input = { queue, jobType: 'fetch' }
        const claim = () => peer.claim({ ...controls, queue, limit: 1 })
        await store.enqueueBatch(Array(256).fill({ ...input, priority: 10, concurrencyKey: 'A' }))
        const first = { concurrencyKey: 'B', priority: 3 }
        const run = queue === 'parent' && await store.submitRun({ queue, taskType: 'fetch', items: [first] })
        const b1 = run ? (await store.listJobs({ runId: run.id }))[0] : (await store.enqueue({ ...input, ...first })).job
        const [b2, c1] = await store.enqueueBatch([
          { ...input, concurrencyKey: 'B', priority: 2 }, { ...input, concurrencyKey: 'C', priority: 1 },
        ])
        const lock = await pool.connect()
        try {
          await lock.query('BEGIN')
          const table = schema + (run ? '.suite_runs' : '.suite_jobs')
          await lock.query('SELECT id FROM ' + table + ' WHERE id=$1 FOR UPDATE', [run ? run.id : b1.id])
          // Only B1 and C1 were materialized. B2 outranks C1, so yield this
          // pass rather than treating a contested Job or Run as a closed key.
          assert.deepEqual((await claim()).map(row => row.job.id), [])
          assert.equal((await store.getJob(c1.id)).attempts, 0)
        } finally {
          await lock.query('ROLLBACK')
          lock.release()
        }
        const [head] = await claim()
        assert.equal(head.job.id, b1.id)
        // Once B is actually full its entire tail is ineligible.
        assert.equal((await claim())[0].job.id, c1.id)
        await store.complete(head.owner)
        const [next] = await claim()
        assert.equal(next.job.id, b2.id)
        await store.complete(next.owner)
      }
    })

  test('postgres C53 opposite resource priorities discover concurrently without deadlock or overbooking',
    { timeout: 15000 }, async t => {
      const { store, peer, pool, schema } = await pgFixture(t)
      for (const key of ['A', 'B']) await store.setResourceLimit({ resourceKey: key, maxConcurrency: 1 })
      await store.enqueueBatch(['left', 'right'].flatMap(queue =>
        (queue === 'left' ? ['A', 'B'] : ['B', 'A']).map((concurrencyKey, i) =>
          ({ queue, concurrencyKey, jobType: 'fetch', priority: i ? 0 : 10 }))))
      assert.deepEqual(await peer.listConfigs(), [])
      const rows = Session.prototype.rows, discovery = new Map()
      let release
      const ready = new Promise(resolve => { release = resolve })
      // Hold both real sessions *after* non-locking discovery, not after
      // taking opposing resource locks. A replay would also cross this probe.
      const barrier = t.mock.method(Session.prototype, 'rows', async function (sql, args) {
        const result = await rows.call(this, sql, args)
        if (sql.startsWith('SELECT j.id,j.run_id,j.concurrency_key') && this.t.jobs.includes(schema)) {
          const [{ pid }] = await rows.call(this, 'SELECT pg_backend_pid() AS pid', [])
          assert.equal(discovery.has(pid), false)
          discovery.set(pid, result.map(row => row.concurrency_key))
          if (discovery.size === 2) release()
          await ready
        }
        return result
      })
      const left = () => store.claim({ ...controls, queue: 'left', limit: 2 })
      const right = () => peer.claim({ ...controls, queue: 'right', workerId: 'b', limit: 2 })
      const first = (await Promise.all([left(), right()])).flat()
      barrier.mock.restore()
      assert.equal(discovery.size, 2)
      assert.deepEqual([...discovery.values()].sort(), [['A', 'B'], ['B', 'A']])
      const all = [...first, ...await left(), ...await right()]
      assert.deepEqual(all.map(c => c.job.concurrencyKey).sort(), ['A', 'B'])
      const state = await pool.query('SELECT concurrency_key,count(*)::int AS n FROM ' + schema +
        ".suite_jobs WHERE status='running' GROUP BY concurrency_key ORDER BY concurrency_key")
      assert.deepEqual(state.rows, [{ concurrency_key: 'A', n: 1 }, { concurrency_key: 'B', n: 1 }])
      assert.equal((await pool.query('SELECT count(*)::int AS n FROM ' + schema + '.suite_attempts')).rows[0].n, 2)
    })

  test('postgres C54 dedicated LISTEN reuse, principal isolation, disconnect polling and unsubscribe',
    { timeout: 20000 }, async t => {
      const { store, pool, schema, open } = await pgFixture(t)
      const channel = prefix => 'jlq_' + createHash('sha256').update(schema + ':' + prefix).digest('hex').slice(0, 32)
      const sessions = async () => (await pool.query(
        "SELECT pid,usename,query FROM pg_stat_activity WHERE application_name='jobloom-listen' AND query IN ($1,$2)",
        ['LISTEN ' + channel('suite_'), 'LISTEN ' + channel('other_')])).rows
      const a = await open({ listen: true }), b = await open({ listen: true })
      assert.equal(new JobLoom({ backend: store }).pollIntervalMs, 1000)
      assert.equal(new JobLoom({ backend: a }).pollIntervalMs, 2000)
      assert.equal(new JobLoom({ backend: b, pollIntervalMs: 35 }).pollIntervalMs, 35)
      const initial = await sessions()
      assert.equal(initial.length, 1)
      const aliasUrl = new URL(process.env.JOBLOOM_TEST_PG_DSN)
      aliasUrl.searchParams.set('options', '-csearch_path=' + schema)
      const alias = await PostgresBackend.open({
        dsn: aliasUrl.toString(), listen: true, naming: { tablePrefix: 'suite_' },
      })
      try {
        assert.equal((await sessions()).length, 1)
        await sleep(40)
        const wake = localWakeups.get(a).signal
        await alias.upsertConfig({ scopeType: 'global', namespace: 'probe', config: { enabled: true } })
        await eventually(() => wake.aborted, 'physical-schema hints did not reach named listeners')
      } finally { await alias.close() }
      const role = 'jl_test_' + randomBytes(8).toString('hex'), password = randomBytes(24).toString('hex')
      const dsn = new URL(process.env.JOBLOOM_TEST_PG_DSN)
      dsn.username = role
      dsn.password = password
      // Restrict this ephemeral login to the isolated fixture; no credentials
      // or server diagnostics are ever included in test output.
      const create = await pool.query("SELECT format('CREATE ROLE %I LOGIN PASSWORD %L',$1::text,$2::text) AS sql",
        [role, password])
      await pool.query(create.rows[0].sql)
      let different, other
      try {
        await pool.query('GRANT USAGE ON SCHEMA ' + schema + ' TO ' + role)
        await pool.query('GRANT SELECT ON ALL TABLES IN SCHEMA ' + schema + ' TO ' + role)
        different = await open({ listen: true, dsn: dsn.toString() })
        other = await open({ listen: true, naming: { tablePrefix: 'other_' }, autoMigrate: true })
        const extra = await sessions()
        assert.equal(extra.length, 3)
        assert.equal(extra.filter(r => r.usename === role).length, 1)
        assert.equal(extra.filter(r => r.query === 'LISTEN ' + channel('other_')).length, 1)
      } finally {
        await different?.close()
        await other?.close()
        await pool.query('DROP OWNED BY ' + role)
        await pool.query('DROP ROLE ' + role)
      }
      await eventually(async () => (await sessions()).length === 1, 'temporary listeners leaked')
      await sleep(40)
      const hints = [a, b].map(handle => localWakeups.get(handle))
      assert.notEqual(hints[0], hints[1])
      const previous = hints.map(h => h.signal)
      const tx = await pool.connect()
      try {
        await tx.query('BEGIN')
        await store.enqueueInTx(tx, { jobType: 'fetch' })
        await tx.query('ROLLBACK')
      } finally { tx.release(true) }
      await sleep(80)
      assert.ok(previous.every(s => !s.aborted))
      assert.deepEqual(await b.listJobs(), [])

      // Delay only reconnection of the dedicated client, so the observed
      // progress cannot be credited to a reconnect hint rather than polling.
      let reconnect
      const allowed = new Promise(resolve => { reconnect = resolve })
      const connect = Client.prototype.connect
      const barrier = t.mock.method(Client.prototype, 'connect', function (...args) {
        if (this.connectionParameters.application_name === 'jobloom-listen') {
          return allowed.then(() => connect.apply(this, args))
        }
        return connect.apply(this, args)
      })
      const app = new JobLoom({ backend: b, pollIntervalMs: 35, leaseMs: 600 })
      const configs = []
      const unsubscribe = app.onConfigChange('runtime', effective => { configs.push(effective.config.local_limit) })
      let started, aborted
      app.registerJob('fetch', async (job, ctx) => {
        started = job.id
        await new Promise(resolve => ctx.signal.addEventListener('abort', resolve, { once: true }))
        aborted = true
      })
      const loop = app.start()
      try {
        await eventually(() => configs.length === 1, 'initial sync missing')
        await pool.query('SELECT pg_terminate_backend($1)', [initial[0].pid])
        await eventually(async () => (await sessions()).length === 0, 'old listener did not terminate')
        const { job } = await store.enqueue({ jobType: 'fetch' })
        await store.upsertConfig({ scopeType: 'global', scopeId: 'default', config: { local_limit: 2 } })
        await eventually(() => started === job.id && configs.at(-1) === 2, 'polling stopped on listener loss')
        assert.equal((await sessions()).length, 0)
        assert.ok(previous.every(s => !s.aborted))
        reconnect()
        await eventually(async () => (await sessions()).length === 1 && previous.every(s => s.aborted),
          'LISTEN did not reconcile after reconnect')
        const renewed = hints.map(h => h.signal)
        await store.cancelJob(job.id)
        await eventually(() => renewed.every(s => s.aborted), 'commit did not fan out')
        assert.equal((await a.getJob(job.id)).status, 'cancelled')
        assert.equal((await b.getJob(job.id)).status, 'cancelled')
        await eventually(() => aborted, 'cancelled lease did not signal the handler')
        unsubscribe()
        const before = configs.length
        const configHint = hints[0].signal
        await store.upsertConfig({ scopeType: 'global', scopeId: 'default', config: { local_limit: 1 } })
        await eventually(() => configHint.aborted, 'config notification lost')
        await eventually(async () => (await b.listWorkers()).some(w => w.concurrency === 1), 'runtime not updated')
        assert.equal(configs.length, before)
      } finally {
        reconnect()
        barrier.mock.restore()
        unsubscribe()
        await app.stop()
        await loop
      }
      await a.close()
      assert.equal((await sessions()).length, 1)
      await b.close()
      await eventually(async () => (await sessions()).length === 0, 'last subscriber leaked a session')
    })
}

if (redisEnabled) {
  test('redis C55 applied cooldown lost reply remains fail-closed with no replay',
    { timeout: 15000 }, async t => {
      const cfg = config(), { link, options } = await proxy(t, cfg)
      const a = await open(t, options), b = await open(t, cfg)
      const { job } = await a.enqueue({ jobType: 'fetch', concurrencyKey: 'A' })
      await a.setResourceLimit({ resourceKey: 'A', maxConcurrency: 1 })
      const before = await b.now()
      link.dropCooldown = true
      await assert.rejects(a.cooldownResource('A', 5000), { code: 'outcome_unknown' })
      link.setOnline(false)
      const after = await b.now()
      const applied = (await b.getResourceLimit('A')).cooldownUntil
      assert.ok(applied >= before + 5000 && applied <= after + 5000)
      await assert.rejects(a.pauseQueue('default'), { code: 'backend_unavailable' })
      await assert.rejects(a.enqueue({ jobType: 'fetch', disposable: true }), { code: 'backend_unavailable' })
      assert.equal(a.localBacklog, 0)
      assert.deepEqual(await b.claim(controls), [])
      link.setOnline(true)
      await eventually(() => a.scheduleAvailable, 'Redis did not reconnect')
      assert.equal((await a.getResourceLimit('A')).cooldownUntil, applied)
      assert.equal(link.cooldowns, 1)
      assert.equal(link.admissions, 1)
      await eventually(async () => await b.now() >= applied, 'cooldown did not open', 6500)
      const [claim] = await b.claim(controls)
      assert.equal(claim.job.id, job.id)
      assert.equal(claim.job.attempts, 1)
      assert.equal(link.cooldowns, 1)
      assert.equal(a.localBacklog, 0)
    })

  test('redis disposable fallback refuses governed work and controls, including before send', async t => {
    const { options } = await proxy(t, config(), false)
    const backend = await open(t, { ...options, fallback: 'fallback_memory' })
    await assert.rejects(backend.pauseQueue('default'), changed)
    await assert.rejects(backend.cooldownResource('A', 20), changed)
    for (const bounds of [{ executionTimeoutMs: 10 }, { expiresAt: Date.now() + 5000 }]) {
      await assert.rejects(backend.enqueue({ jobType: 'fetch', disposable: true, ...bounds }), changed)
      await assert.rejects(backend.enqueueBatch([{ jobType: 'fetch', ...bounds }]), changed)
      await assert.rejects(backend.submitRun({ taskType: 'fetch', items: [bounds] }), changed)
    }
    assert.throws(() => new JobLoom({ backend, maintenance: { intervalMs: 100, policy: { jobsMs: 1 } } }))
    assert.equal(backend.localBacklog, 0)
    await backend.enqueue({ jobType: 'fetch', disposable: true })
    assert.equal(backend.localBacklog, 1)
  })
}

if (postgresEnabled) {
  test('postgres C53 170 distinct resource keys need one ordered lock batch', async t => {
    const { store } = await pgFixture(t)
    const jobs = await store.enqueueBatch(Array.from({ length: 170 }, (_, i) => ({
      jobType: 'fetch', concurrencyKey: 'item:' + i, priority: i,
    })))
    const original = Client.prototype.query
    let statements = 0, batches = 0
    const counter = t.mock.method(Client.prototype, 'query', function (sql, ...args) {
      statements++
      if (typeof sql === 'string' && sql.includes('ordered_keys')) batches++
      return original.call(this, sql, ...args)
    })
    const [chosen] = await store.claim(controls)
    counter.mock.restore()
    assert.equal(chosen.job.id, jobs.at(-1).id)
    assert.equal(batches, 1)
    assert.ok(statements <= 20, 'limit=1 must not make a round trip per discovered resource')
    t.diagnostic('170 keys, ' + statements + ' statements including BEGIN and COMMIT')
  })

  test('postgres C41 missing pause, resource, cap and maintenance rows serialize with first writers',
    { timeout: 30000 }, async t => {
      const { store, pool, schema } = await pgFixture(t)
      const dsn = new URL(process.env.JOBLOOM_TEST_PG_DSN)
      dsn.searchParams.set('options', '-csearch_path=' + schema)
      const alias = await PostgresBackend.open({ dsn: dsn.toString(), naming: { tablePrefix: 'suite_' } })
      const owner = await pool.connect()
      const { rows: [{ pid }] } = await owner.query('SELECT pg_backend_pid() AS pid')
      const table = name => '"' + schema + '"."suite_' + name + '"'
      const race = async (name, value, start, install) => {
        await owner.query('BEGIN')
        try {
          await owner.query('SELECT pg_advisory_xact_lock(hashtextextended($1,to_regclass($2)::oid::bigint))',
            [value, table(name)])
          const pending = start()
          // No timing assumption: observe the real claimant waiting on this
          // physical table's lock before installing the previously absent row.
          await eventually(async () => (await pool.query(
            'SELECT 1 FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid))', [pid],
          )).rowCount > 0, 'missing first-write guard for ' + name)
          await install(table(name))
          await owner.query('COMMIT')
          return pending
        } finally {
          if (owner.getTransactionStatus() !== 'I') await owner.query('ROLLBACK')
        }
      }
      try {
        await store.enqueue({ jobType: 'fetch', queue: 'held' })
        await store.claim({ ...controls, queue: 'held' })
        const { job } = await store.enqueue({ jobType: 'fetch', concurrencyKey: 'A' })
        const claim = () => alias.claim(controls)
        assert.deepEqual(await race('queue_pauses', 'default', claim, t =>
          owner.query('INSERT INTO ' + t + " (id,queue,paused_at) VALUES ('new','default',clock_timestamp())")), [])
        await store.resumeQueue('default')
        assert.deepEqual(await race('resource_limits', 'A', claim, t =>
          owner.query('INSERT INTO ' + t + ' (resource_key,min_interval_ms,cooldown_until,updated_at)' +
            " VALUES ('A',0,clock_timestamp()+interval '1 minute',clock_timestamp())")), [])
        const { job: other } = await store.enqueue({ jobType: 'fetch', queue: 'under-cap' })
        const underCap = () => alias.claim({ ...controls, queue: 'under-cap' })
        assert.deepEqual(await race('configs', 'global:default', underCap, t =>
          owner.query('INSERT INTO ' + t + ' (namespace,scope_type,scope_id,config_json,updated_at)' +
            " VALUES ('runtime','global','default',$1,clock_timestamp())", [JSON.stringify({ global_limit: 1 })])), [])
        assert.equal((await store.getJob(job.id)).attempts, 0)
        assert.equal((await store.getJob(other.id)).attempts, 0)
        await store.upsertWorker({ workerId: 'offline', status: 'offline' })
        await race('leader_leases', 'maintenance',
          () => assert.rejects(alias.cleanup({ workersMs: 1 }), { code: 'fencing_mismatch' }), t =>
            owner.query('INSERT INTO ' + t + ' (lock_name,holder_id,generation,expires_at,updated_at)' +
              " VALUES ('maintenance','new',1,clock_timestamp()+interval '1 minute',clock_timestamp())"))
        assert.equal((await store.listWorkers({ status: 'offline' })).length, 1)
      } finally {
        owner.release(true)
        await alias.close()
      }
    })
}
