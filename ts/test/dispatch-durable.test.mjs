import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { RedisBackend } from 'jobloom/redis'
import { JobLoomError } from 'jobloom/worker'
import { Session } from '../dist/sql/driver.js'
import { declare, dispatch, finish, fire, forbidden, seedDue } from './dispatch-fixture.mjs'
import { changed, controls } from './governance-fixture.mjs'
import { legacySql } from './legacy-sql.mjs'
import { config, fixtureClient, open } from './redis-fixture.mjs'
import { proxy } from './redis-proxy.mjs'

const unknown = { code: 'outcome_unknown' }

// Lose the response *after* the actual driver commit. The adapter must
// classify it as ambiguous, not roll forward with a retry on another writer.
async function loseReply(t, f, operation, send) {
  if (f.name === 'redis') {
    const { link, options } = await proxy(t, f.opts)
    const writer = await open(t, options)
    const flag = operation === 'dispatch' ? 'dropDelivery' : 'dropSettlement'
    link[flag] = true
    await assert.rejects(send(writer), unknown)
    assert.equal(link[flag], false)
    assert.equal(writer.localBacklog, 0)
    await writer.close()
    return
  }
  const writer = await f.open()
  const [proto, method] = f.name === 'sqlite' ? [Session.prototype, 'exec'] : [(await import('pg')).Client.prototype, 'query']
  const original = proto[method]
  let commits = 0
  const hook = t.mock.method(proto, method, function (...args) {
    const pending = original.apply(this, args)
    if (args[0] !== 'COMMIT') return pending
    return pending.then(() => { commits++; throw new Error('lost committed reply') })
  })
  try {
    await assert.rejects(send(writer), unknown)
    assert.equal(commits, 1)
  } finally {
    hook.mock.restore()
    await writer.close()
  }
}

dispatch('C75', async (t, f) => {
  const { store, peer } = f
  const due = await seedDue(t, f)
  const { id } = await store.submitRun({ taskType: 'work', items: [{}], onFinish: finish })
  await loseReply(t, f, 'dispatch', writer => writer.dispatchSchedule(fire(due)))
  await assert.rejects(peer.dispatchSchedule(fire(due)), changed)
  const [member] = await peer.claim(controls)
  await loseReply(t, f, 'settle', writer => writer.complete(member.owner))
  const reader = f.name === 'redis' ? await open(t, f.opts) : await f.open()
  assert.equal((await reader.getSchedule('s')).nextRunAt, due + 10000)
  assert.deepEqual((await reader.listScheduleDeliveries('s')).map(r => r.scheduledFor), [due])
  assert.deepEqual((await reader.listRunFinishes(id)).finishes.map(r =>
    [r.terminalGeneration, r.status, r.outcome, r.jobStatus]), [['1', 'completed', 'enqueued', 'pending']])
  assert.equal((await reader.listJobs()).length, 3)
})

dispatch('C75', async (t, f) => {
  const { store, peer } = f
  const due = await seedDue(t, f)
  const { id } = await store.submitRun({ taskType: 'work', items: [{}], onFinish: finish })
  const [member] = await store.claim(controls)
  if (f.name === 'redis') {
    const blocked = { code: 'already_exists' }
    // A deliberate identity collision is rejected by the script's preflight.
    const uuid = crypto.randomUUID(), raw = await fixtureClient(t, f.opts)
    const jobs = f.opts.keyPrefix + ':v1/jobs'
    const occupied = 'job_' + uuid.replaceAll('-', '')
    await raw.hSet(jobs, occupied, '{}')
    t.mock.method(crypto, 'randomUUID', () => uuid, { times: 1 })
    await assert.rejects(store.dispatchSchedule(fire(due)), blocked)
    await raw.hDel(jobs, occupied)
    const target = 'fin_' + id + '_1'
    await raw.hSet(jobs, target, '{}')
    await assert.rejects(store.complete(member.owner), blocked)
    await raw.hDel(jobs, target)

    // A conflict in the *last* projected Run must not settle the first.
    const expiry = await store.now() + 250
    const expiring = delay => store.submitRun({
      taskType: 'expire', items: [{ expiresAt: expiry + delay }], onFinish: finish,
    })
    const one = await expiring(0), two = await expiring(1)
    const last = 'fin_' + two.id + '_1'
    await raw.hSet(jobs, last, '{}')
    await f.at(expiry + 1)
    await assert.rejects(store.expireJobs(2), blocked)
    for (const run of [one, two]) {
      assert.deepEqual((await peer.listRunFinishes(run.id)).finishes, [])
      assert.equal((await peer.listJobs({ runId: run.id }))[0].status, 'pending')
    }
    await raw.hDel(jobs, last)
    assert.equal(await store.expireJobs(2), 2)

    const { options } = await proxy(t, config(), false)
    const fallback = await open(t, { ...options, fallback: 'fallback_memory' })
    await assert.rejects(fallback.dispatchSchedule(fire(due)), changed)
    await assert.rejects(fallback.submitRun({ taskType: 'work', items: [{}], onFinish: finish }), changed)
    assert.equal(fallback.localBacklog, 0)
  } else {
    const original = Session.prototype.exec
    const hook = t.mock.method(Session.prototype, 'exec', function (sql, values) {
      // Both inserts are after target Job admission and before commit.
      if ([this.t.schedule_runs, this.t.run_finishes].some(table => sql.startsWith('INSERT INTO ' + table))) {
        throw new JobLoomError('backend_unavailable')
      }
      return original.call(this, sql, values)
    })
    const failure = { code: 'backend_unavailable' }
    await assert.rejects(store.dispatchSchedule(fire(due)), failure)
    await assert.rejects(store.complete(member.owner), failure)
    hook.mock.restore()
    assert.equal((await peer.listJobs()).length, 1)
  }
  assert.equal((await peer.getSchedule('s')).nextRunAt, due)
  assert.deepEqual(await peer.listScheduleDeliveries('s'), [])
  assert.equal((await peer.getRun(id)).status, 'running')
  assert.equal((await peer.getJob(member.job.id)).status, 'running')
  assert.deepEqual((await peer.listRunFinishes(id)).finishes, [])
  assert.equal((await store.complete(member.owner)).status, 'completed')
}, 'precommit failure leaves no partial delivery or terminal edge')

async function oldSql(t, name) {
  const { f, naming, withConnection, ledger, legacy } = await legacySql(t, name, 4)
  const next = await legacy(async q => {
    const clock = await q.now(), now = q.stamp(clock)
    await q.change('INSERT INTO ' + q.t.schedules +
      " (id,name,interval_seconds,paused,revision,next_run_at,updated_at) VALUES ('cb','cb',60,?,7,?,?)",
    [true, q.stamp(clock + 60000), now])
    for (const id of ['h1', 'h2']) await q.change('INSERT INTO ' + q.t.schedule_runs +
      ' (id,schedule_id,trigger_source,instance_id,status,started_at,finished_at,duration_ms)' +
      " VALUES (?,'cb','manual','legacy','completed',?,?,0)", [id, now, now])
    await q.change('INSERT INTO ' + q.t.runs +
      ' (id,task_type,status,total_items,completed_items,created_at,updated_at,finished_at)' +
      " VALUES ('r','work','completed',1,1,?,?,?)", [now, now, now])
    await q.change('INSERT INTO ' + q.t.jobs +
      ' (id,run_id,queue,job_type,status,created_at,updated_at,run_at,finished_at)' +
      " VALUES ('r_j_0001','r','default','work','completed',?,?,?,?)", [now, now, now, now])
    return clock + 60000
  })
  const version = async () => (await withConnection(ledger)).at(-1).version
  await assert.rejects(f.open({ naming, readOnly: true }), changed)
  await assert.rejects(f.open({ naming }), changed)
  assert.equal(await version(), '0004')
  const operator = await f.open({ naming, autoMigrate: true })
  assert.equal(await version(), '0005')
  return {
    next, operator, inspect: () => f.open({ naming, readOnly: true }),
    async barred() {
      for (const table of ['schedules', 'jobs']) {
        await assert.rejects(legacy(q => q.rows('SELECT id FROM ' + q.t[table] + q.lock(true))), changed)
      }
    },
  }
}

// The optional released dispatcher is fingerprinted before EVAL; source
// tarballs can still construct the historical rows without a Git checkout.
const marker = `
if redis.call('GET', KEYS[1] .. ':v1/version') ~= '0002' then return '{"error":"invalid_state_transition"}' end
return '{"data":[]}'`

async function loadRows(client, prefix, now, next) {
  const cb = { id: 'cb', name: 'cb', interval_seconds: 60, timezone: 'UTC', mode: 'cas', allow_concurrent: false,
    enabled: true, paused: true, revision: 7, next_run_at: next, consecutive_failures: 0, updated_at: now }
  const completed = { status: 'completed', created_at: now, started_at: now, updated_at: now, finished_at: now }
  const run = { ...completed, id: 'r', task_type: 'work', queue: 'default', control_status: 'active',
    run_concurrency: 1, total_items: 1, completed_items: 1, running_items: 0, failed_items: 0, cancelled_items: 0 }
  const job = { ...completed, id: 'r_j_0001', run_id: 'r', queue: 'default', job_type: 'work', payload_json: '{}',
    priority: 0, attempts: 1, max_attempts: 3, fencing_token: '1', run_at: now }
  const tx = client.multi().set(prefix + 'initialized', '1').set(prefix + 'version', '0002')
    .hSet(prefix + 'schedules', 'cb', JSON.stringify(cb)).zAdd(prefix + 'schedule_ids', { score: 0, value: 'cb' })
    .hSet(prefix + 'runs', 'r', JSON.stringify(run)).hSet(prefix + 'jobs', job.id, JSON.stringify(job))
  for (const id of ['h1', 'h2']) {
    tx.hSet(prefix + 'schedule_runs', id, JSON.stringify({ id, schedule_id: 'cb', trigger_source: 'manual',
      instance_id: 'legacy', status: 'completed', started_at: now, finished_at: now, duration_ms: 0 }))
    const value = String(now).padStart(14, '0') + id
    for (const suffix of ['history', 'finished']) tx.zAdd(prefix + 'schedule:' + suffix + ':cb', { score: 0, value })
  }
  await tx.exec()
}

async function oldRedis(t) {
  const opts = config(), prefix = opts.keyPrefix + ':v1/'
  const client = await fixtureClient(t, opts)
  const path = process.env.JOBLOOM_TEST_REDIS_0002_SCRIPT
  const code = path ? readFileSync(path, 'utf8') : marker
  const legacy = async (connection, op, body) => JSON.parse(await connection.eval(code, {
    keys: [opts.keyPrefix], arguments: [op, JSON.stringify(body)],
  }))
  const [seconds, micros] = await client.sendCommand(['TIME'])
  const now = Number(seconds) * 1000 + Math.floor(Number(micros) / 1000), next = now + 60000
  if (path) {
    assert.equal(createHash('sha256').update(code).digest('hex'),
      'b413335d033e8948cd88b8757ad0751c598c053c8e3a174160c35bef40f029d3')
    const invoke = async (op, body) => {
      const reply = await legacy(client, op, body)
      assert.equal(reply.error, undefined, op)
      return reply.data
    }
    for (let i = 1; i <= 7; i++) await invoke('upsert_schedule', {
      id: 'cb', name: 'cb', interval_seconds: 53 + i, initial_next_run_at: next,
    })
    await invoke('upsert_schedule', { id: 'live', name: 'live', interval_seconds: 60, initial_next_run_at: now })
    await invoke('pause_schedule', { schedule_id: 'cb' })
    for (const run_id of ['h1', 'h2']) {
      const owner = { schedule_id: 'cb', instance_id: 'legacy', run_id }
      await invoke('claim_schedule_run', { ...owner, trigger_source: 'manual', lease_duration_ms: 60000 })
      await invoke('finish_schedule_run', { ...owner, status: 'completed' })
    }
    await invoke('submit_run', { id: 'r', task_type: 'work', items: [{ item_key: 'x' }] })
    const [{ attempt }] = await invoke('claim', { worker_id: 'old', lease_duration_ms: 60000 })
    await invoke('complete', { job_id: attempt.job_id, attempt_id: attempt.id, fencing_token: attempt.fencing_token })
  } else {
    await loadRows(client, prefix, now, next)
    const row = JSON.parse(await client.hGet(prefix + 'schedules', 'cb'))
    await client.multi().hSet(prefix + 'schedules', 'live',
      JSON.stringify({ ...row, id: 'live', name: 'live', paused: false, next_run_at: now }))
      .zAdd(prefix + 'schedule_ids', { value: 'live', score: 0 }).exec()
  }
  client.destroy()
  const verifier = await fixtureClient(t, opts)
  const version = () => verifier.get(prefix + 'version')
  await assert.rejects(RedisBackend.open({ ...opts, readOnly: true }), changed)
  await assert.rejects(RedisBackend.open(opts), changed)
  assert.equal(await version(), '0002')
  assert.equal(await verifier.exists(prefix + 'schedule_ids:active'), 0)
  const page = await RedisBackend.upgradeStorage(opts, 1)
  assert.equal(page.inspected, 1)
  assert.equal(page.done, false)
  assert.equal(await version(), '0002')
  await assert.rejects(RedisBackend.open(opts), changed)
  assert.equal((await RedisBackend.upgradeStorage(opts, 1)).done, true)
  assert.equal(await version(), '0003')
  return {
    next, operator: await open(t, opts), inspect: () => open(t, { ...opts, readOnly: true }),
    async barred() {
      for (const op of ['list_schedules', 'claim']) {
        const fresh = await fixtureClient(t, opts)
        assert.deepEqual(await legacy(fresh, op, { worker_id: 'legacy' }), { error: changed.code })
      }
    },
  }
}

dispatch('C76', async (t, name) => {
  const { next, operator, inspect, barred } = name === 'redis' ? await oldRedis(t) : await oldSql(t, name)
  await operator.declareSchedule(declare())
  await barred()
  const reader = await inspect()
  const [cb] = await reader.listScheduleDefinitions('cb')
  assert.equal(cb.kind, 'callback')
  assert.equal(cb.schedule.paused, true)
  assert.equal(cb.schedule.nextRunAt, next)
  assert.equal(cb.revision, 7)
  assert.deepEqual((await reader.listScheduleRuns('cb')).map(r => r.id).sort(), ['h1', 'h2'])
  assert.deepEqual(await reader.listScheduleDeliveries('cb'), [])
  assert.deepEqual(await reader.listRunFinishes('r'), { finishes: [], truncated: false })
  assert.equal((await reader.getRun('r')).completedItems, 1)
  assert.equal((await reader.getJob('r_j_0001')).status, 'completed')
  if (name === 'redis') {
    assert.deepEqual((await reader.listDueSchedules({ cutoff: await reader.now() })).map(row => row.id), ['live'])
  }
  await assert.rejects(reader.declareSchedule(declare('other')), forbidden)
  assert.deepEqual(await operator.claim(controls), [])
})
