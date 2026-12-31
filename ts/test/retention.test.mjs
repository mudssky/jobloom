import assert from 'node:assert/strict'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { MemoryBackend, scheduleOwner } from 'jobloom/worker'
import { ReadyQueues } from '../dist/worker/ready.js'
import { pgFixture, postgresEnabled, sqliteFixture } from './sql-fixture.mjs'
import { config, inspect, open, redisEnabled } from './redis-fixture.mjs'

const empty = { jobs: 0, runs: 0, scheduleRuns: 0 }
const expired = { jobsMs: 1, deadMs: 1, receiptsMs: 1, scheduleRunsMs: 1 }
const missing = { code: 'not_found' }
const invalid = { code: 'invalid_state_transition' }
const stale = { code: 'fencing_mismatch' }
const max = '9223372036854775807'
const almost = '9223372036854775806'
const request = { workerId: 'worker' }

async function fixture(t, name) {
  if (name === 'memory') {
    // Capture private fixture references at heap insertion without giving
    // production callers any token-setting or snapshot-mutation capability.
    const rows = new Map(), push = ReadyQueues.prototype.push
    t.mock.method(ReadyQueues.prototype, 'push', function (job, now) {
      rows.set(job.id, job)
      return push.call(this, job, now)
    })
    const store = new MemoryBackend()
    return { store, peer: store, seed: (id, token) => { rows.get(id).fencingToken = token } }
  }
  if (name === 'redis') {
    const opts = config(), raw = await inspect(t, opts)
    return {
      store: await open(t, opts), peer: await open(t, opts),
      async seed(id, token) {
        const row = JSON.parse(await raw('HGET', 'jobs', id))
        row.fencing_token = token
        await raw('HSET', 'jobs', id, JSON.stringify(row))
      },
    }
  }
  if (name === 'postgres') {
    const { store, peer, pool, schema } = await pgFixture(t)
    return { store, peer, seed: (id, token) =>
      pool.query('UPDATE ' + schema + '.suite_jobs SET fencing_token=$1 WHERE id=$2', [token, id]) }
  }
  const { DatabaseSync } = await import('node:sqlite')
  const { store, peer, path } = await sqliteFixture(t)
  return { store, peer, seed(id, token) {
    const db = new DatabaseSync(path)
    try { db.prepare('UPDATE suite_jobs SET fencing_token=? WHERE id=?').run(BigInt(token), id) }
    finally { db.close() }
  } }
}

const names = ['memory', 'sqlite']
if (postgresEnabled) names.push('postgres')
if (redisEnabled) names.push('redis')

for (const name of names) {
  test(name + ' retention is opt-in and respects independent receipt, DLQ and active key lifetimes', async t => {
    const { store, peer } = await fixture(t, name)
    const input = { jobType: 'fetch', dedupKey: 'resource', submissionId: 'receipt' }
    const { job: old } = await store.enqueue(input)
    const [first] = await store.claim(request)
    await store.complete(first.owner)
    const { job: dead } = await store.enqueue({ jobType: 'fetch' })
    const [terminal] = await store.claim(request)
    await store.failOrRetry(terminal.owner, { message: 'failed' })
    const { job: waiting } = await store.enqueue({ jobType: 'fetch' })
    const [retry] = await store.claim(request)
    await store.failOrRetry(retry.owner, { message: 'later', retryAt: await store.now() + 60_000 })
    const { job: current } = await store.enqueue({ jobType: 'fetch', dedupKey: 'resource' })
    const [active] = await store.claim(request)
    const { job: spare } = await store.enqueue({ jobType: 'fetch' })
    await store.cancelJob(spare.id)
    await sleep(5)
    for (const bad of [{ jobsMs: -1 }, { deadMs: 0.1 }, { receiptsMs: 315360000001 }, { scheduleRunsMs: NaN },
      { limit: 0 }, { limit: 65 }, { limit: 2.5 }, { jobsMs: null }]) {
      await assert.rejects(peer.cleanup({ ...expired, ...bad }), { code: 'invalid_argument' })
    }
    assert.deepEqual(await peer.cleanup(), empty)
    assert.deepEqual(await peer.cleanup({ jobsMs: 0, deadMs: 0, receiptsMs: 1 }), empty)
    assert.deepEqual(await peer.cleanup({ jobsMs: 1 }), { ...empty, jobs: 1 })
    await assert.rejects(store.getJob(spare.id), missing)
    assert.equal((await store.enqueue(input)).job.id, old.id)
    assert.equal((await store.getJob(dead.id)).status, 'dead')
    assert.deepEqual(await peer.cleanup({ deadMs: 1 }), { ...empty, jobs: 1 })
    await assert.rejects(store.getJob(dead.id), missing)
    assert.deepEqual(await peer.cleanup({ jobsMs: 1, receiptsMs: 1 }), { ...empty, jobs: 1 })
    await assert.rejects(store.getJob(old.id), missing)
    await assert.rejects(store.listAttempts(old.id), missing)
    assert.equal((await store.enqueue({ jobType: 'fetch', dedupKey: 'resource' })).job.id, current.id)
    assert.notEqual((await store.enqueue({ jobType: 'fetch', submissionId: 'receipt' })).job.id, old.id)
    assert.equal((await store.getJob(waiting.id)).status, 'retry_wait')
    await store.heartbeat(active.owner)
    assert.deepEqual(await peer.queueStats(), [{
      queue: 'default', pending: 1, running: 1, retry_wait: 1, completed: 0, dead: 0, cancelled: 0,
    }])
  })

  test(name + ' cleanup protects a whole Run until all member windows elapse and preserves children', async t => {
    const { store, peer } = await fixture(t, name)
    const run = await store.submitRun({ taskType: 'fetch', items: [{}, {}] })
    const [first] = await store.claim(request)
    await store.failOrRetry(first.owner, { message: 'dead' })
    const [second] = await store.claim(request)
    await sleep(5)
    assert.deepEqual(await peer.cleanup(expired), empty)
    await store.complete(second.owner)
    const child = await peer.rerunFailed(run.id)
    await sleep(5)
    assert.deepEqual(await peer.cleanup({ jobsMs: 1 }), empty)
    assert.deepEqual(await peer.cleanup({ deadMs: 1 }), empty)
    assert.equal((await store.listJobs({ runId: run.id })).length, 2)
    assert.deepEqual(await peer.cleanup(expired), { ...empty, jobs: 2, runs: 1 })
    await assert.rejects(store.getRun(run.id), missing)
    await assert.rejects(store.cloneRun(run.id), missing)
    await assert.rejects(store.getJob(first.job.id), missing)
    await assert.rejects(store.listAttempts(second.job.id), missing)
    assert.equal((await store.getRun(child.id)).parentRunId, run.id)
    assert.equal((await store.listJobs({ runId: child.id })).length, 1)
    assert.deepEqual(await peer.cleanup(expired), empty)
  })

  test(name + ' cleanup enforces per-class limits, preserves live schedule guards, leaders and summaries', async t => {
    const { store, peer } = await fixture(t, name)
    const state = await store.upsertSchedule({ id: 'tick', intervalSeconds: 10 }, await store.now() + 60_000)
    const guard = await store.tryAcquire('scheduler', 'worker', 30_000)
    const manual = () => store.claimScheduleRun({ scheduleId: state.id, instanceId: 'worker', triggerSource: 'manual' })
    for (let i = 0; i < 2; i++) {
      const { job } = await store.enqueue({ jobType: 'x' })
      await store.cancelJob(job.id)
      const run = await store.submitRun({ taskType: 'x', items: [{}, {}] })
      await store.cancelRun(run.id)
      await store.finishScheduleRun(scheduleOwner(await manual()), { status: 'failed', summary: 'retained' })
    }
    const live = await manual()
    const before = await store.getSchedule(state.id)
    await sleep(5)
    for (let i = 0; i < 2; i++) {
      assert.deepEqual(await peer.cleanup({ ...expired, limit: 1 }), { jobs: 3, runs: 1, scheduleRuns: 1 })
      assert.equal((await store.listScheduleRuns(state.id)).length, 2 - i)
      assert.equal((await store.listJobs()).length, (1 - i) * 3)
    }
    assert.deepEqual(await peer.cleanup(expired), empty)
    assert.deepEqual(await store.getSchedule(state.id), before)
    assert.equal(before.consecutiveFailures, 2)
    assert.equal(before.runningRunId, live.id)
    assert.equal(before.nextRunAt, state.nextRunAt)
    await assert.rejects(manual(), { code: 'schedule_already_running' })
    await store.heartbeatScheduleRun(scheduleOwner(live), 30_000)
    assert.ok(await store.release(guard))
  })

  test(name + ' int64 saturation rejects the entire claim, cancellation fences the last possible owner', async t => {
    const { store, peer, seed } = await fixture(t, name)
    const run = await store.submitRun({ taskType: 'fetch', runConcurrency: 2, items: [{ priority: 2 }, { priority: 1 }] })
    const members = await store.listJobs({ runId: run.id })
    const normal = members.find(j => j.priority === 2), full = members.find(j => j.priority === 1)
    await seed(full.id, max)
    await assert.rejects(peer.claim({ ...request, limit: 2 }), invalid)
    assert.equal((await store.getRun(run.id)).runningItems, 0)
    for (const row of members) {
      const saved = await store.getJob(row.id)
      assert.equal(saved.status, 'pending')
      assert.equal(saved.attempts, 0)
      assert.equal(saved.fencingToken, row.id === normal.id ? '0' : max)
      assert.deepEqual(await store.listAttempts(row.id), [])
    }
    await seed(normal.id, almost)
    const [last] = await peer.claim(request)
    assert.equal(last.attempt.attemptNo, max)
    const cancelled = await store.cancelRun(run.id)
    assert.equal(cancelled.cancelledItems, 2)
    assert.equal(cancelled.runningItems, 0)
    for (const row of members) assert.equal((await store.getJob(row.id)).fencingToken, max)
    const { job } = await store.enqueue({ jobType: 'single' })
    await seed(job.id, almost)
    const [single] = await peer.claim(request)
    await store.cancelJob(job.id)
    for (const { owner } of [single, last]) {
      const saved = await peer.getJob(owner.jobId)
      assert.equal(saved.fencingToken, max)
      assert.equal(saved.status, 'cancelled')
      assert.equal(saved.activeAttemptId ?? saved.lockedBy ?? saved.lockedUntil, undefined)
      assert.equal((await peer.listAttempts(saved.id))[0].status, 'lost')
      await assert.rejects(peer.heartbeat(owner), stale)
      await assert.rejects(peer.complete(owner), stale)
      await assert.rejects(peer.failOrRetry(owner, { message: 'retry', retryAt: await peer.now() }), stale)
    }
  })
}

test('Memory: exact later-of-Run deadline, oversized groups and the pass-wide member budget', async () => {
  let now = 0
  const store = new MemoryBackend({ clock: () => now })
  await store.submitRun({ taskType: 'fetch', items: [{}, {}] })
  const [first] = await store.claim(request)
  await store.failOrRetry(first.owner, { message: 'dead' })
  now = 100
  await store.complete((await store.claim(request))[0].owner)
  now = 109
  assert.deepEqual(await store.cleanup({ jobsMs: 1, deadMs: 10 }), empty)
  now++
  assert.deepEqual(await store.cleanup({ jobsMs: 1, deadMs: 10 }), { ...empty, runs: 1, jobs: 2 })
  for (const size of [1025, 700, 700]) {
    const group = await store.submitRun({ taskType: 'batch', items: Array.from({ length: size }, () => ({})) })
    await store.cancelRun(group.id)
  }
  now++
  for (let i = 0; i < 2; i++) assert.deepEqual(await store.cleanup(expired), { ...empty, runs: 1, jobs: 700 })
  assert.deepEqual(await store.cleanup(expired), empty)
  assert.equal((await store.listRuns())[0].totalItems, 1025)
})

if (postgresEnabled) {
  test('postgres cleanup skips locked Runs, children and standalone Jobs without a partial group', async t => {
    const { store, peer, schema, pool } = await pgFixture(t)
    const groups = []
    for (let n = 0; n < 3; n++) {
      const run = await store.submitRun({ taskType: 'fetch', items: [{}, {}] })
      groups.push(await store.cancelRun(run.id))
    }
    const { job } = await store.enqueue({ jobType: 'fetch' })
    await store.cancelJob(job.id)
    await sleep(5)
    const client = await pool.connect()
    let timer
    try {
      await client.query('BEGIN')
      await client.query('SELECT id FROM ' + schema + '.suite_runs WHERE id=$1 FOR UPDATE', [groups[0].id])
      await client.query('SELECT id FROM ' + schema + '.suite_jobs WHERE run_id=$1 LIMIT 1 FOR UPDATE', [groups[1].id])
      await client.query('SELECT id FROM ' + schema + '.suite_jobs WHERE id=$1 FOR UPDATE', [job.id])
      const timeout = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('blocked cleanup')), 3000) })
      assert.deepEqual(await Promise.race([timeout, peer.cleanup(expired)]), { ...empty, runs: 1, jobs: 2 })
      for (const group of groups.slice(0, 2)) assert.equal((await peer.listJobs({ runId: group.id })).length, 2)
      await assert.rejects(peer.getRun(groups[2].id), missing)
    } finally {
      clearTimeout(timer)
      await client.query('ROLLBACK')
      client.release()
    }
    assert.deepEqual(await peer.cleanup(expired), { ...empty, runs: 2, jobs: 5 })
  })
}
