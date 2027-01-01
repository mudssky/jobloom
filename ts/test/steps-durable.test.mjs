import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { RedisBackend } from 'jobloom/redis'
import { JobLoom } from 'jobloom/worker'
import { Session } from '../dist/sql/driver.js'
import { changed, controls, setup, stale } from './governance-fixture.mjs'
import { legacySql } from './legacy-sql.mjs'
import { loseReply } from './lose-reply.mjs'
import { config, fixtureClient, open, redisEnabled } from './redis-fixture.mjs'
import { proxy } from './redis-proxy.mjs'
import { postgresEnabled } from './sql-fixture.mjs'
import { claim, steps } from './steps-fixture.mjs'

steps('C87', async (t, f) => {
  const { store, peer } = f
  const { job, owner } = await claim(store)
  let calls = 0
  const key = 'x@v1'
  await loseReply(t, f, 'step', writer => {
    calls++
    return writer.commitStep(owner, key, 'null')
  })
  assert.equal(await peer.loadStep(owner, key), 'null')
  assert.equal((await peer.listJobSteps(job.id)).steps.length, 1)
  await peer.failOrRetry(owner, { message: 'recover', retryAt: await peer.now() })
  const app = new JobLoom({ backend: store })
  app.registerJob('work', (_, ctx) => ctx.step(key, () => ++calls))
  assert.equal(await app.runOnce(), 1)
  assert.equal(calls, 1)
  assert.equal((await peer.getJob(job.id)).result, null)
})

const target = { queue: 'reports', job_type: 'report', payload_json: '{}', when: ['failed'] }
const id = 'r_j_0001'

for (const name of postgresEnabled ? ['sqlite', 'postgres'] : ['sqlite']) {
  test(name + ' C86 a step mutation that outlasts its proof rolls back', async t => {
    const { store, peer } = await setup(t, name)
    const { owner, job } = await claim(store)
    await store.commitStep(owner, 'x@v1', '1')
    await store.failOrRetry(owner, { message: 'retry', retryAt: await store.now() })
    const before = await peer.listJobSteps(job.id)
    const change = Session.prototype.change
    let until, mutations = 0
    // Delay the driver's return after the actual DML but before COMMIT.
    t.mock.method(Session.prototype, 'change', async function (sql, ...args) {
      await change.call(this, sql, ...args)
      if (!sql.includes('job_steps')) return
      mutations++
      const ms = until - await this.now()
      if (ms > 0) await new Promise(resolve => setTimeout(resolve, ms + 10))
    })
    const [retry] = await store.claim({ ...controls, leaseMs: 250 })
    until = retry.job.lockedUntil
    await assert.rejects(store.loadStep(retry.owner, 'x@v1'), stale)
    assert.deepEqual(await peer.listJobSteps(job.id), before)

    const next = await claim(store, { executionTimeoutMs: 250 })
    until = next.attempt.executionDeadline
    await assert.rejects(store.commitStep(next.owner, 'x@v1', '1'), stale)
    assert.equal((await peer.listJobSteps(next.job.id)).steps.length, 0)
    assert.equal(mutations, 2)
  })
}

async function oldSql(t, name) {
  const { f, naming, withConnection, ledger, legacy } = await legacySql(t, name, 5)
  await legacy(async q => {
    const now = q.stamp(await q.now())
    await q.change('INSERT INTO ' + q.t.runs +
      ' (id,task_type,status,total_items,completed_items,created_at,updated_at,finished_at,on_finish_json,terminal_generation)' +
      " VALUES ('r','work','completed',1,1,?,?,?,?,1)", [now, now, now, JSON.stringify(target)])
    await q.change('INSERT INTO ' + q.t.jobs +
      ' (id,run_id,queue,job_type,status,created_at,updated_at,run_at,finished_at,attempts,fencing_token)' +
      " VALUES (?,'r','default','work','completed',?,?,?,?,1,1)", [id, now, now, now, now])
    await q.change('INSERT INTO ' + q.t.run_finishes + " VALUES ('r',1,'completed',1,1,0,0,?,NULL)", [now])
  })
  for (const readOnly of [true, false]) await assert.rejects(f.open({ naming, readOnly }), changed)
  assert.equal((await withConnection(ledger)).at(-1).version, '0005')
  await (await f.open({ naming, autoMigrate: true })).close()
  assert.equal((await withConnection(ledger)).at(-1).version, '0006')
  await assert.rejects(legacy(q => q.rows('SELECT id FROM ' + q.t.jobs + q.lock(true))), changed)
  return f.open({ naming, readOnly: true })
}

// Source archives don't require Git history. An optional, fingerprinted
// historical dispatcher can create the same retained M9 data and then try
// to write again after the barrier, on a fresh connection.
const marker = `
if redis.call('GET', KEYS[1] .. ':v1/version') ~= '0003' then return '{"error":"invalid_state_transition"}' end
return '{"data":[]}'`

async function oldRedis(t) {
  const opts = config(), prefix = opts.keyPrefix + ':v1/'
  const old = await fixtureClient(t, opts), path = process.env.JOBLOOM_TEST_REDIS_0003_SCRIPT
  const code = path ? readFileSync(path, 'utf8') : marker
  const invoke = async (client, op, body) => JSON.parse(await client.eval(code, {
    keys: [opts.keyPrefix], arguments: [op, JSON.stringify(body)],
  }))
  if (path) {
    assert.equal(createHash('sha256').update(code).digest('hex'),
      '266ccb2996532c2c0577c968a3f387458c9389e92832ef020144e0c29e4ef06b')
    const run = await invoke(old, 'submit_run', { id: 'r', task_type: 'work', items: [{ item_key: 'x' }], on_finish: target })
    assert.equal(run.data.id, 'r')
    const { data: [{ attempt }] } = await invoke(old, 'claim', { worker_id: 'old', lease_duration_ms: 60000 })
    const done = await invoke(old, 'complete', { job_id: id, attempt_id: attempt.id, fencing_token: attempt.fencing_token })
    assert.equal(done.data.status, 'completed')
  } else {
    const now = Date.now()
    const completed = { status: 'completed', created_at: now, started_at: now, updated_at: now, finished_at: now }
    const job = { ...completed, id, run_id: 'r', queue: 'default', job_type: 'work', payload_json: '{}',
      run_at: now, priority: 0, max_attempts: 3, attempts: 1, fencing_token: '1' }
    const history = { run_id: 'r', terminal_generation: '1', status: 'completed', total_items: 1, completed_items: 1,
      failed_items: 0, cancelled_items: 0, finished_at: now, outcome: 'skipped' }
    const run = { ...completed, id: 'r', task_type: 'work', queue: 'default', control_status: 'active', run_concurrency: 1,
      total_items: 1, completed_items: 1, running_items: 0, failed_items: 0, cancelled_items: 0,
      on_finish: target, terminal_generation: '1' }
    await old.multi().set(prefix + 'initialized', '1').set(prefix + 'version', '0003')
      .hSet(prefix + 'jobs', id, JSON.stringify(job)).hSet(prefix + 'runs', 'r', JSON.stringify(run))
      .rPush(prefix + 'run:finishes:r', JSON.stringify(history)).exec()
  }
  old.destroy()
  for (const readOnly of [true, false]) await assert.rejects(RedisBackend.open({ ...opts, readOnly }), changed)
  const check = await fixtureClient(t, opts)
  assert.equal(await check.get(prefix + 'version'), '0003')
  assert.deepEqual(await RedisBackend.upgradeStorage(opts), { done: true, version: '0004', inspected: 0 })
  assert.equal(await check.get(prefix + 'version'), '0004')
  assert.equal(await check.exists(prefix + 'steps:' + id), 0)
  assert.deepEqual(await invoke(check, 'claim', { worker_id: 'legacy' }), { error: changed.code })
  return open(t, { ...opts, readOnly: true })
}

steps('C88', async (t, name) => {
  const reader = name === 'redis' ? await oldRedis(t) : await oldSql(t, name)
  const job = await reader.getJob(id)
  assert.equal(job.status, 'completed')
  assert.equal(job.fencingToken, '1')
  const history = await reader.listRunFinishes('r')
  assert.deepEqual(history.finishes.map(r => [r.terminalGeneration, r.outcome]), [['1', 'skipped']])
  assert.deepEqual(await reader.listJobSteps(id), { jobId: id, present: true, steps: [] })
})

if (redisEnabled) {
  test('redis C85 explicitly enabled fallback never serves step operations, even on a healthy link', async t => {
    const { store, opts } = await setup(t, 'redis')
    const { owner, job } = await claim(store)
    await store.commitStep(owner, 'x@v1', '1')
    const { link, options } = await proxy(t, opts)
    const fallback = await open(t, { ...options, fallback: 'fallback_memory' })
    const unavailable = { code: 'backend_unavailable' }
    for (const online of [true, false]) {
      link.setOnline(online)
      await assert.rejects(fallback.loadStep(owner, 'x@v1'), unavailable)
      await assert.rejects(fallback.commitStep(owner, 'y@v1', '2'), unavailable)
      await assert.rejects(fallback.listJobSteps(job.id), unavailable)
    }
    assert.equal(fallback.localBacklog, 0)
    assert.equal((await store.listJobSteps(job.id)).steps.length, 1)
  })
}

if (postgresEnabled) {
  test('postgres C80 step owner transactions override a repeatable-read session default before locking', async t => {
    const { store, peer } = await setup(t, 'postgres')
    const { owner } = await claim(store)
    const { Client } = await import('pg')
    const query = Client.prototype.query
    t.mock.method(Client.prototype, 'query', function (sql, ...args) {
      return query.call(this, sql === 'BEGIN' ? 'BEGIN ISOLATION LEVEL REPEATABLE READ' : sql, ...args)
    })
    const one = Session.prototype.one, observed = []
    t.mock.method(Session.prototype, 'one', async function (sql, ...args) {
      if (sql.includes('FROM ' + this.t.jobs) && sql.endsWith('FOR UPDATE')) {
        observed.push((await one.call(this, 'SHOW transaction_isolation')).transaction_isolation)
      }
      return one.call(this, sql, ...args)
    })
    await store.commitStep(owner, 'x@v1', 'null')
    assert.equal(await peer.loadStep(owner, 'x@v1'), 'null')
    assert.deepEqual(observed, ['read committed', 'read committed'])
  })

  test('postgres C86 an archive lock wait cannot extend the lease', async t => {
    const f = await setup(t, 'postgres')
    const { owner, job } = await claim(f.store, {}, { leaseMs: 600 })
    await f.store.commitStep(owner, 'x@v1', '1')
    const blocker = await f.pool.connect()
    try {
      await blocker.query('BEGIN')
      await blocker.query('SELECT ordinal FROM ' + f.schema + '.suite_job_steps WHERE job_id=$1 FOR UPDATE', [job.id])
      const after = assert.rejects(f.peer.loadStep(owner, 'x@v1'), stale)
      await f.at(job.lockedUntil)
      await blocker.query('COMMIT')
      await after
    } finally { blocker.release(true) }
    assert.equal((await f.store.listJobSteps(job.id)).steps[0].reusedAttempt, undefined)
  })
}
