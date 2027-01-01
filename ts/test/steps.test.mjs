import assert from 'node:assert/strict'
import { JobLoom, JobLoomError, RetryAfter } from 'jobloom/worker'
import { MemorySteps } from '../dist/worker/memory-steps.js'
import { changed, controls, invalid, missing, stale } from './governance-fixture.mjs'
import { fixtureClient } from './redis-fixture.mjs'
import { claim, corpus, sqlite, steps } from './steps-fixture.mjs'

const unavailable = { code: 'backend_unavailable' }
const absent = id => ({ jobId: id, present: false, steps: [] })

steps('C77', async (t, { store, peer, at }, v) => {
  const [first, hit, next] = v.steps.filter(s => s.op === 'step')
  const submit = new JobLoom({ backend: store }), resume = new JobLoom({ backend: peer })
  const { job } = await submit.enqueue('work')
  const calls = []
  submit.registerJob('work', async (copy, ctx) => {
    // The host may edit its own snapshot without retargeting the proof.
    Object.assign(copy, { id: 'elsewhere', activeAttemptId: 'other', fencingToken: '0' })
    await ctx.step(first.step_key, () => { calls.push(1); return null }, { label: 'decode' })
    throw new RetryAfter(0)
  })
  assert.equal(await submit.runOnce(), 1)
  assert.equal((await store.getJob(job.id)).status, 'retry_wait')
  const [before] = (await resume.listJobSteps(job.id)).steps
  assert.equal(before.committedAttempt, '1')
  assert.equal(before.sizeBytes, 4)
  resume.registerJob('work', async (_, ctx) => {
    const saved = await ctx.step(hit.step_key, () => { calls.push('unexpected'); return 1 }, { label: 'other' })
    const [reused] = (await store.listJobSteps(job.id)).steps
    await at(reused.reusedAt + 2)
    const again = await ctx.step(hit.step_key, () => { calls.push('unexpected'); return 2 })
    const same = (await store.listJobSteps(job.id)).steps[0].reusedAt === reused.reusedAt
    const fresh = await ctx.step(next.step_key, async () => { calls.push(2); return true })
    return { saved, again, same, fresh }
  })
  assert.equal(await resume.runOnce(), 1)
  const end = await store.getJob(job.id)
  assert.deepEqual(end.result, { saved: null, again: null, same: true, fresh: true })
  assert.equal(end.status, v.expected.status)
  assert.equal(end.attempts, v.expected.attempts)
  assert.deepEqual(calls, [1, 2])
  const timeline = (await resume.listJobSteps(job.id)).steps
  assert.equal(timeline.length, v.expected.steps)
  assert.equal(timeline[0].label, 'decode')
  assert.equal(timeline[0].reusedAttempt, v.expected.reused_attempt)
  assert.equal(timeline[1].committedAttempt, '2')
  assert.equal(timeline[1].reusedAttempt, undefined)
})

steps('C78', async (t, { store, peer }) => {
  const { owner, job } = await claim(store)
  const key = 'x@v1', { max_result_bytes: limit, max_depth: depth } = corpus.limits
  const before = await store.getJob(job.id)
  for (const bad of corpus.invalid_keys) {
    await assert.rejects(store.loadStep(owner, bad), invalid)
    await assert.rejects(store.commitStep(owner, bad, '1'), invalid)
  }
  for (const bad of [...corpus.invalid_json, '\ufeff1', '{"x":[{"a":1,"a":2}]}', '{"\\udc00":0}', '1.0', '-0E3']) {
    await assert.rejects(store.commitStep(owner, key, bad), invalid)
  }
  const nested = n => '['.repeat(n) + '0' + ']'.repeat(n)
  await assert.rejects(store.commitStep(owner, key, nested(depth + 1)), invalid)
  const full = JSON.stringify('🌱'.repeat(1023) + 'ab')
  assert.equal(Buffer.byteLength(full), limit)
  await assert.rejects(store.commitStep(owner, key, full + ' '), invalid)
  for (const label of [key, '', ' label', 'a\nb', '\ud800', '🌱'.repeat(65), null]) {
    await assert.rejects(store.commitStep(owner, key, '1', label), invalid)
  }
  assert.deepEqual(await peer.listJobSteps(job.id), { jobId: job.id, present: true, steps: [] })
  const values = [...corpus.valid_json, full, nested(depth), ' { "escaped" : "\\u0000", "e1": "1e5" }\n']
  for (const [index, raw] of values.entries()) {
    const name = corpus.valid_keys[index] ?? 'item' + index + '@v1'
    assert.equal(await peer.loadStep(owner, name), undefined)
    await store.commitStep(owner, name, raw, '🌱'.repeat(64))
    assert.equal(await peer.loadStep(owner, name), raw)
  }
  const timeline = await peer.listJobSteps(job.id)
  assert.deepEqual(timeline.steps.map(r => r.sizeBytes), values.map(value => Buffer.byteLength(value)))
  assert.deepEqual(await store.getJob(job.id), before)
})

steps('C78', async (t, { store }) => {
  const app = new JobLoom({ backend: store })
  let executed = 0, error
  const cycle = {}; cycle.self = cycle
  let shared = [0]
  for (let i = 0; i < 15; i++) shared = Array(16).fill(shared)
  const exotic = [shared, undefined, NaN, 1.5, Infinity, 9007199254740992, 2n, '\ud800', cycle, [, 2], [undefined],
    () => 1, { get x() { executed++ } }, { toJSON() { executed++ } }, new Date(), '🌱'.repeat(1024)]
  app.registerJob('work', async (_, ctx) => {
    try {
      const fn = () => { executed++; return true }
      await assert.rejects(ctx.step('bad', fn), invalid)
      await assert.rejects(ctx.step('x@v1', fn, { label: 'x@v1' }), invalid)
      await assert.rejects(ctx.step('x@v1', Promise.resolve(1)), invalid)
      for (const value of exotic) await assert.rejects(ctx.step('x@v1', () => value), invalid)
      const output = await ctx.step('x@v1', () => corpus.handoff.value)
      output.items.push(4)
      return await ctx.step('x@v1', fn)
    } catch (e) { error = e; throw e }
  })
  const { job } = await app.enqueue('work')
  await app.runOnce()
  if (error) throw error
  assert.equal(executed, 0)
  assert.deepEqual((await store.getJob(job.id)).result, corpus.handoff.value)
  assert.equal((await app.listJobSteps(job.id)).steps.length, 1)
}, 'rejects eager promises and unrepresentable callback outputs; hits return fresh data')

steps('C78', async (t, f) => {
  const { store, peer, name } = f
  const { job, owner } = await claim(store)
  const key = 'data@v1'
  // A prior implementation stored a decimal, structurally valid but incompatible.
  if (name === 'memory') {
    const real = MemorySteps.prototype.commit
    t.mock.method(MemorySteps.prototype, 'commit', function (id, attempt, key, now) {
      return real.call(this, id, attempt, key, now, '1.0', 3)
    }, { times: 1 })
  }
  await store.commitStep(owner, key, '123')
  if (name === 'sqlite') await sqlite(f, db => db.exec("UPDATE suite_job_steps SET result_json='1.0'"))
  if (name === 'postgres') await f.pool.query('UPDATE ' + f.schema + ".suite_job_steps SET result_json='1.0'")
  if (name === 'redis') {
    const client = await fixtureClient(t, f.opts), hash = f.opts.keyPrefix + ':v1/steps:' + job.id
    const row = JSON.parse(await client.hGet(hash, key))
    await client.hSet(hash, key, JSON.stringify({ ...row, result_json: '1.0' }))
  }
  await assert.rejects(peer.loadStep(owner, key), changed)
  await store.failOrRetry(owner, { message: 'retry', retryAt: await store.now() })
  const app = new JobLoom({ backend: peer })
  let runs = 0
  app.registerJob('work', (_, ctx) => ctx.step(key, () => ++runs))
  await assert.rejects(app.runOnce(), changed)
  assert.equal(runs, 0)
  assert.equal((await store.getJob(job.id)).status, 'running')
  assert.equal((await store.listJobSteps(job.id)).steps.length, 1)
}, 'incompatible private bytes never become a miss')

steps('C79', async (t, { store, peer, at, controlled }) => {
  const { owner, job } = await claim(store, {}, { leaseMs: controlled ? 100 : 400 })
  await store.commitStep(owner, 'read@v1', '1')
  for (const proof of [{ ...owner, attemptId: 'other' }, { ...owner, fencingToken: '2' }]) {
    await assert.rejects(store.loadStep(proof, 'read@v1'), stale)
    await assert.rejects(store.commitStep(proof, 'read@v1', '1'), stale)
  }
  await assert.rejects(store.loadStep({ ...owner, jobId: 'missing' }, 'read@v1'), missing)
  await at(job.lockedUntil)
  await assert.rejects(store.loadStep(owner, 'read@v1'), stale)
  await assert.rejects(store.commitStep(owner, 'read@v1', '1'), stale)
  assert.deepEqual(await peer.rescueExpiredLeases(), [job.id])
  const [fresh] = await peer.claim(controls)
  const before = await peer.getJob(job.id)
  await assert.rejects(store.commitStep(owner, 'late@v1', '2'), stale)
  await assert.rejects(store.loadStep(owner, 'read@v1'), stale)
  assert.equal(await peer.loadStep(fresh.owner, 'read@v1'), '1')
  const { steps } = await peer.listJobSteps(job.id)
  assert.equal(steps.length, 1)
  assert.equal(steps[0].reusedAttempt, '2')
  assert.deepEqual(await store.getJob(job.id), before)
})

async function race(...commits) {
  const replies = await Promise.allSettled(commits)
  assert.equal(replies.filter(r => r.status === 'fulfilled').length, 1)
  assert.equal(replies.find(r => r.status === 'rejected').reason.code, changed.code)
}

steps('C80', async (t, { store, peer }) => {
  const { max_steps: count, max_total_bytes: bytes, max_result_bytes: single } = corpus.limits
  for (const metric of ['count', 'bytes']) {
    const { owner, job } = await claim(store)
    const before = await peer.getJob(job.id)
    const n = metric === 'count' ? count - 1 : bytes / single
    for (let i = 0; i < n; i++) {
      const raw = metric === 'count' ? '0' : JSON.stringify('a'.repeat(single - 2 - Number(i + 1 === n)))
      await store.commitStep(owner, 'seed' + i + '@v1', raw)
    }
    await race(store.commitStep(owner, 'x@v1', '1'), peer.commitStep(owner, 'y@v1', '2'))
    const rows = (await peer.listJobSteps(job.id)).steps
    assert.deepEqual(rows.map(row => row.ordinal), Array.from({ length: n + 1 }, (_, i) => i + 1))
    if (metric === 'bytes') assert.equal(rows.reduce((sum, row) => sum + row.sizeBytes, 0), bytes)
    assert.deepEqual(await peer.getJob(job.id), before)
    await assert.rejects(store.commitStep(owner, 'extra@v1', '0'), changed)
    assert.equal(await peer.loadStep(owner, 'extra@v1'), undefined)
    await store.complete(owner)
  }
})

steps('C80', async (t, { store, peer }, vector) => {
  const app = new JobLoom({ backend: store })
  const { max_attempts: maxAttempts, expect } = vector.steps.find(s => s.op === 'run_once')
  let calls = 0
  app.registerJob('work', async (job, ctx) => {
    const count = job.payload
    for (let i = 0; i <= count; i++) {
      await ctx.step('x' + i + '@v1', () => {
        calls++
        if (!count) throw new JobLoomError(changed.code)
        return count === 4 ? 'x'.repeat(4094) : 1
      })
    }
  })
  for (const count of [32, 4, 0]) {
    calls = 0
    const { job } = await app.enqueue('work', count, { maxAttempts })
    assert.equal(await app.runOnce(), 1)
    const settled = await peer.getJob(job.id)
    assert.equal(calls, count + 1)
    assert.equal((await peer.listJobSteps(job.id)).steps.length, count)
    assert.equal(settled.attempts, expect.attempts)
    assert.equal(settled.status, count ? expect.status : 'retry_wait')
    assert.equal(settled.lastErrorCode, count ? expect.error_code : 'handler_error')
  }
}, 'only an unhandled commit rejection is permanent, not a callback with the same code')

steps('C81', async (t, { store, peer }) => {
  const { owner, job } = await claim(store)
  const key = 'x@v1'
  await race(store.commitStep(owner, key, '1', 'phase'), peer.commitStep(owner, key, '2', 'phase'))
  const saved = await peer.loadStep(owner, key)
  assert.ok(['1', '2'].includes(saved))
  await store.commitStep(owner, key, saved, 'phase')
  await assert.rejects(store.commitStep(owner, key, saved + ' ', 'phase'), changed)
  await assert.rejects(peer.commitStep(owner, key, saved), changed)
  await peer.failOrRetry(owner, { message: 'retry', retryAt: await peer.now() })
  const app = new JobLoom({ backend: peer })
  let calls = 0, error
  app.registerJob('work', async (_, ctx) => {
    const k = 'nest@v1', forbidden = () => ++calls
    try {
      await assert.rejects(ctx.step(k, () => { throw new Error('transient') }), /transient/)
      const pending = ctx.step(k, async () => {
        await assert.rejects(ctx.step(k, forbidden), changed)
        return ctx.step('other@v1', () => 'inner')
      })
      await assert.rejects(ctx.step(k, forbidden), changed)
      assert.equal(await pending, 'inner')
      return await ctx.step(k, forbidden)
    } catch (e) { error = e; throw e }
  })
  assert.equal(await app.runOnce(), 1)
  if (error) throw error
  assert.equal(calls, 0)
  assert.equal((await store.getJob(job.id)).result, 'inner')
  const rows = (await store.listJobSteps(job.id)).steps
  assert.deepEqual(rows.map(r => r.ordinal), [1, 2, 3])
  assert.equal(rows[0].label, 'phase')
})

steps('C82', async (t, { store, peer }) => {
  const run = await store.submitRun({ taskType: 'work', maxAttempts: 1, items: [{}] })
  const [old] = await store.claim(controls)
  const id = old.job.id
  await store.commitStep(old.owner, 'x@v1', 'true')
  await store.failOrRetry(old.owner, { message: 'permanent' })
  for (const operation of ['cloneRun', 'rerunFailed']) {
    const child = await peer[operation](run.id)
    const [job] = await store.listJobs({ runId: child.id })
    assert.notEqual(job.id, id)
    assert.deepEqual(await peer.listJobSteps(job.id), { jobId: job.id, present: true, steps: [] })
    const [fresh] = await store.claim(controls)
    assert.equal(fresh.job.id, job.id)
    assert.equal(await store.loadStep(fresh.owner, 'x@v1'), undefined)
    await store.complete(fresh.owner)
  }
  await peer.retryDeadJob(id)
  const app = new JobLoom({ backend: store })
  let calls = 0
  app.registerJob('work', (_, ctx) => ctx.step('x@v1', () => ++calls))
  assert.equal(await app.runOnce(), 1)
  assert.equal(calls, 0)
  assert.equal((await peer.getJob(id)).result, true)
  const { steps } = await store.listJobSteps(id)
  assert.equal(steps.length, 1)
  assert.equal(steps[0].reusedAttempt, '2')
})

async function noArchive(t, f, ids) {
  for (const id of ids) assert.deepEqual(await f.peer.listJobSteps(id), absent(id))
  // A LEFT JOIN or a missing-Job short circuit could otherwise mask an orphan.
  if (f.name === 'redis') {
    const client = await fixtureClient(t, f.opts)
    for (const id of ids) assert.equal(await client.exists(f.opts.keyPrefix + ':v1/steps:' + id), 0)
  }
  if (f.name === 'postgres') {
    const rows = await f.pool.query('SELECT job_id FROM ' + f.schema + '.suite_job_steps WHERE job_id=ANY($1)', [ids])
    assert.equal(rows.rowCount, 0)
  }
  if (f.name === 'sqlite') await sqlite(f, db => {
    const stmt = db.prepare('SELECT count(*) AS n FROM suite_job_steps WHERE job_id=?')
    for (const id of ids) assert.equal(stmt.get(id).n, 0)
  })
}

steps('C83', async (t, f) => {
  const { store, peer, at } = f
  const { owner, job } = await claim(store)
  await store.commitStep(owner, 'kept@v1', 'null')
  await store.failOrRetry(owner, { message: 'dead' })
  const run = await store.submitRun({ taskType: 'work', items: [{}, {}], runConcurrency: 2 })
  const members = await store.claim({ ...controls, limit: 2 })
  assert.equal(members.length, 2)
  for (const c of members) {
    await store.commitStep(c.owner, 'item@v1', '1')
    await store.complete(c.owner)
  }
  await at((await store.getRun(run.id)).finishedAt + 10)
  const plan = { jobsMs: 1, deadMs: 1 }
  const [sweep, replay] = await Promise.allSettled([store.cleanup(plan), peer.retryDeadJob(job.id)])
  assert.equal(sweep.status, 'fulfilled')
  assert.equal(sweep.value.runs, 1)
  await noArchive(t, f, members.map(c => c.job.id))
  if (replay.status === 'fulfilled') {
    assert.equal((await peer.listJobSteps(job.id)).steps.length, 1)
    const [next] = await peer.claim(controls)
    assert.equal(await store.loadStep(next.owner, 'kept@v1'), 'null')
    const done = await store.complete(next.owner)
    await at(done.finishedAt + 10)
    await store.cleanup(plan)
  } else assert.equal(replay.reason.code, missing.code)
  await noArchive(t, f, [job.id])
})

steps('C85', async (t, { store, peer }) => {
  const app = new JobLoom({ backend: store })
  let calls = 0
  app.registerJob('plain', () => 'done')
  app.registerJob('step', (_, ctx) => ctx.step('lazy@v1', () => ++calls))
  const spies = ['loadStep', 'commitStep', 'listJobSteps'].map(method => t.mock.method(store, method))
  const { job } = await app.enqueue('plain')
  assert.equal(await app.runOnce(), 1)
  assert.equal((await peer.getJob(job.id)).result, 'done')
  assert.ok(spies.every(spy => spy.mock.callCount() === 0))
  for (const method of ['loadStep', 'commitStep']) {
    const operation = store[method]
    store[method] = undefined
    const { job: target } = await app.enqueue('step')
    await assert.rejects(app.runOnce(), unavailable)
    assert.equal((await peer.getJob(target.id)).status, 'running')
    assert.equal(calls, 0)
    store[method] = operation
  }
  assert.ok(spies.every(spy => spy.mock.callCount() === 0))
})

steps('C85', async (t, { store }) => {
  const app = new JobLoom({ backend: store })
  const commit = store.commitStep
  let calls = 0
  const lost = t.mock.method(store, 'commitStep', async function (...args) {
    await commit.call(this, ...args)
    throw new JobLoomError('outcome_unknown')
  })
  app.registerJob('work', (_, ctx) => ctx.step('work@v1', () => ++calls))
  const { job } = await app.enqueue('work')
  await assert.rejects(app.runOnce(), { code: 'outcome_unknown' })
  assert.equal(lost.mock.callCount(), 1)
  assert.equal(calls, 1)
  assert.equal((await store.getJob(job.id)).status, 'running')
  assert.equal((await app.listJobSteps(job.id)).steps.length, 1)
}, 'worker never retries an ambiguous storage decision as a callback failure')

steps('C86', async (t, { store, peer, controlled, at }) => {
  const timeout = controlled ? 100 : 400
  const a = await claim(store, { executionTimeoutMs: timeout }, { leaseMs: 1000 })
  if (controlled) await at(a.attempt.startedAt + 30)
  await store.heartbeat(a.owner, 10000)
  await at(a.attempt.executionDeadline)
  await assert.rejects(store.commitStep(a.owner, 'x@v1', '0'), stale)
  await assert.rejects(store.loadStep(a.owner, 'x@v1'), stale)
  const b = await claim(store)
  await peer.cancelJob(b.job.id)
  await assert.rejects(store.commitStep(b.owner, 'y@v1', '0'), stale)
  for (const { job } of [a, b]) assert.deepEqual((await store.listJobSteps(job.id)).steps, [])
})

steps('C86', async (t, { store, peer }) => {
  const app = new JobLoom({ backend: store })
  const commit = t.mock.method(store, 'commitStep')
  const entered = Promise.withResolvers(), release = Promise.withResolvers()
  let savedContext, detached
  app.registerJob('work', async (_, ctx) => {
    savedContext = ctx
    const pending = ctx.step('late@v1', () => { entered.resolve(); return release.promise })
    detached = assert.rejects(pending, stale)
    await entered.promise
  })
  const { job } = await app.enqueue('work')
  assert.equal(await app.runOnce(), 1)
  release.resolve('late')
  await detached
  await assert.rejects(savedContext.step('late@v1', () => 1), stale)
  assert.equal(commit.mock.callCount(), 0)
  assert.deepEqual((await peer.listJobSteps(job.id)).steps, [])
  assert.equal((await peer.getJob(job.id)).status, 'completed')
}, 'detached callback and expired handler cannot submit a late result')

steps('C86', async (t, { store, peer }) => {
  const app = new JobLoom({ backend: store })
  const entered = Promise.withResolvers(), release = Promise.withResolvers()
  const cancel = new AbortController(), commit = t.mock.method(store, 'commitStep')
  app.registerJob('work', (_, ctx) => ctx.step('cancel@v1', () => { entered.resolve(); return release.promise }))
  const { job } = await app.enqueue('work')
  const running = app.runOnce({ signal: cancel.signal })
  await entered.promise
  cancel.abort(new JobLoomError('fencing_mismatch'))
  await assert.rejects(running, stale)
  release.resolve('too late')
  assert.deepEqual((await peer.listJobSteps(job.id)).steps, [])
  assert.equal(commit.mock.callCount(), 0)
  assert.equal((await peer.getJob(job.id)).status, 'running')
}, 'aborting a pending callback releases the worker without waiting for user work')

steps('C86', async (t, { store, peer }) => {
  const app = new JobLoom({ backend: store })
  const entered = Promise.withResolvers(), finish = Promise.withResolvers()
  app.registerJob('work', (_, ctx) => ctx.step('external@v1', () => { entered.resolve(); return finish.promise }))
  const { job } = await app.enqueue('work')
  const pending = app.runOnce()
  await entered.promise
  // Revocation is visible to the store before the next automatic beat.
  // Returning from a successful external call is not proof of ownership.
  await peer.cancelJob(job.id)
  finish.resolve('late')
  await assert.rejects(pending, stale)
  assert.deepEqual((await peer.listJobSteps(job.id)).steps, [])
  assert.equal((await peer.getJob(job.id)).status, 'cancelled')
}, 'a peer can cancel during user work, fencing an asynchronous late result')

steps('C81', async (t, { store }) => {
  const app = new JobLoom({ backend: store })
  const first = Promise.withResolvers(), finish = Promise.withResolvers()
  app.registerJob('work', (job, ctx) => ctx.step('shared@v1', async () => {
    if (job.payload === 1) { first.resolve(); await finish.promise }
    return job.payload
  }))
  const a = await app.enqueue('work', 1)
  const pending = app.runOnce()
  await first.promise
  try {
    const b = await app.enqueue('work', 2)
    assert.equal(await app.runOnce(), 1)
    assert.equal((await store.getJob(b.job.id)).result, 2)
  } finally { finish.resolve(); await pending }
  assert.equal((await store.getJob(a.job.id)).result, 1)
}, 'concurrent handlers on one worker can independently run the same step key')
