import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { JobLoom } from 'jobloom/worker'
import { ReadyQueues } from '../dist/worker/ready.js'
import { Session } from '../dist/sql/driver.js'
import { eventually } from './conformance.mjs'
import { changed, controls, governance, invalid, missing, setup, stale } from './governance-fixture.mjs'
import { fixtureClient } from './redis-fixture.mjs'
import { names } from './storage-fixture.mjs'

const fetchJob = { jobType: 'fetch' }

governance('C40', async (_t, { store, peer }) => {
  const app = new JobLoom({ backend: store })
  const queue = 'bulk', bulk = { ...controls, queue, limit: 3 }
  assert.deepEqual(await app.pauseQueue(queue), { queue, paused: true })
  const [initial] = await peer.listQueuePauses({ queue })
  await app.pauseJobType(queue, 'fetch')
  await app.pauseQueue(queue)
  const pauses = await peer.listQueuePauses({ queue })
  assert.equal(pauses.length, 2)
  assert.deepEqual(pauses.find(p => !p.jobType), initial)
  const [j, k, other] = await peer.enqueueBatch([
    { ...fetchJob, queue }, { jobType: 'index', queue }, { ...fetchJob, queue: 'live' },
  ])
  const run = await peer.submitRun({ queue, taskType: 'fetch', items: [{ itemKey: 'm' }] })
  await store.pauseRun(run.id)
  assert.deepEqual(await peer.claim(bulk), [])
  assert.equal((await peer.claim({ ...controls, queue: 'live' }))[0].job.id, other.id)
  await app.resumeQueue(queue)
  await app.resumeQueue(queue)
  assert.deepEqual((await peer.claim(bulk)).map(c => c.job.id), [k.id])
  await app.resumeJobType(queue, 'fetch')
  const active = await peer.claim({ ...bulk, limit: 2 })
  assert.deepEqual(active.map(c => c.job.id), [j.id])
  await app.pauseQueue(queue)
  await peer.heartbeat(active[0].owner)
  assert.equal((await peer.complete(active[0].owner)).status, 'completed')
  await app.pauseJobType(queue, 'fetch')
  await app.resumeJobType(queue, 'fetch')
  const later = await peer.enqueue({ ...fetchJob, queue })
  assert.deepEqual(await peer.claim(bulk), [])
  assert.equal((await peer.getJob(later.job.id)).attempts, 0)
  assert.notEqual((await app.listQueuePauses())[0].id, initial.id)
  await app.resumeQueue(queue)
  assert.deepEqual(await peer.listQueuePauses(), [])
  const saved = await peer.getRun(run.id)
  assert.deepEqual([saved.controlStatus, saved.runningItems], ['paused', 0])
  const [member] = await store.listJobs({ runId: run.id })
  assert.deepEqual([member.status, member.attempts], ['pending', 0])
  for (const method of ['pauseQueue', 'resumeQueue']) await assert.rejects(app[method](''), invalid)
  for (const method of ['pauseJobType', 'resumeJobType']) await assert.rejects(app[method](queue, ''), invalid)
})

governance('C41', async (_t, { store, peer }) => {
  for (const order of ['racing', 'pause-first', 'claim-first']) {
    const queue = order
    const [high, low] = await store.enqueueBatch([{ ...fetchJob, queue, priority: 10 }, { ...fetchJob, queue }])
    const claim = () => peer.claim({ ...controls, queue })
    let first
    if (order === 'pause-first') {
      await store.pauseQueue(queue)
      first = await claim()
      assert.equal(first.length, 0)
    } else if (order === 'claim-first') {
      first = await claim()
      await store.pauseQueue(queue)
      assert.equal(first.length, 1)
    } else {
      ;[first] = await Promise.all([claim(), store.pauseQueue(queue)])
    }
    assert.deepEqual(await store.claim({ workerId: 'b', queue }), [])
    assert.deepEqual(first.map(c => c.job.id), first.length ? [high.id] : [])
    const j = await store.getJob(high.id), k = await store.getJob(low.id)
    assert.deepEqual([j.status, j.attempts, j.lockedBy], first.length ? ['running', 1, 'a'] : ['pending', 0, undefined])
    assert.deepEqual([k.status, k.attempts], ['pending', 0])
    assert.equal((await peer.listQueuePauses({ queue })).length, 1)
  }
})

// Measure actual candidate reads. Redis MONITOR is used only on the disposable
// service: count Lua reads of this random namespace, never log or retain frames.
async function meter(t, f) {
  let inspected = 0, promoted = 0, lookups = 0
  let barrier = async () => {}
  if (f.name === 'memory') {
    const original = ReadyQueues.prototype.take
    t.mock.method(ReadyQueues.prototype, 'take', function (...args) {
      const result = original.apply(this, args)
      inspected += result.inspected
      promoted += result.promoted
      return result
    })
  } else if (f.name === 'redis') {
    const monitor = await fixtureClient(t, f.opts), client = await fixtureClient(t, f.opts)
    const prefix = f.opts.keyPrefix + ':v1/'
    let mark, reached
    await monitor.MONITOR(line => {
      if (mark && line.includes(mark)) reached = true
      if (!line.includes('lua]') || !line.includes(prefix)) return
      if (line.includes('"HGET" "' + prefix + 'jobs"')) inspected++
      else if (line.includes('"ZRANGE"')) lookups++
    })
    barrier = async () => {
      mark = crypto.randomUUID()
      reached = false
      await client.echo(mark)
      await eventually(() => reached, 'missing Redis inspection barrier')
    }
  } else {
    const rows = Session.prototype.rows
    t.mock.method(Session.prototype, 'rows', async function (sql, args) {
      const result = await rows.call(this, sql, args)
      if (sql.startsWith('SELECT j.id,j.run_id,j.concurrency_key')) inspected += result.length
      if (sql.startsWith('SELECT concurrency_key FROM') || sql.startsWith('SELECT count(*) AS closed_count')) lookups++
      return result
    })
  }
  return async (options = {}) => {
    inspected = promoted = lookups = 0
    const rows = await f.peer.claim({ ...controls, limit: 1, ...options })
    await barrier()
    assert.ok(inspected > 0, 'no observed candidate reads')
    return { rows, inspected, promoted, lookups }
  }
}

governance('C42', async (t, name, vector) => {
  const corpus = JSON.parse(readFileSync(new URL('../../spec/v1/conformance/' + vector.initial_state.fixture, import.meta.url)))
  const item = v => ({ priority: v.priority, concurrencyKey: v.concurrency_key })
  for (const shape of corpus.shapes) for (const mode of ['capacity', 'cooldown']) {
    for (const { blocked_count: n, max_calls: max } of [...corpus.windows, { blocked_count: 768, max_calls: 13 }]) {
      await t.test([mode, shape, n].join(' '), async ctx => {
        const f = await setup(ctx, name)
        const { store, peer, at } = f, { concurrencyKey: key } = item(corpus.blocked)
        await store.setResourceLimit({ resourceKey: key, maxConcurrency: 1 })
        let holder
        if (mode === 'capacity') {
          await store.enqueue({ ...fetchJob, queue: 'other', concurrencyKey: key })
          ;[holder] = await store.claim({ workerId: 'holder', queue: 'other', leaseMs: 60000 })
        }
        const items = Array.from({ length: n }, () => item(corpus.blocked))
        items.push(item(corpus.winner))
        if (shape === 'standalone') await peer.enqueueBatch(items.map(job => ({ ...fetchJob, ...job })))
        else await peer.submitRun({ taskType: 'fetch', items })
        const until = holder ? undefined : await store.cooldownResource(key, 500)
        const claim = await meter(ctx, f), observed = []
        let winner
        for (let round = 0; round < max && !winner; round++) {
          const { rows, inspected, promoted, lookups } = await claim()
          assert.ok(inspected <= corpus.candidate_budget)
          assert.equal(promoted, 0)
          observed.push({ inspected, promoted, lookups })
          assert.ok(rows.length <= corpus.limit)
          ;[winner] = rows
        }
        ctx.diagnostic(JSON.stringify(observed))
        assert.equal(winner?.job.concurrencyKey, corpus.winner.concurrency_key)
        assert.equal((await peer.queueStats()).find(q => q.queue === 'default').pending, n)
        const pending = await peer.listJobs({ queue: 'default', status: 'pending', limit: 200 })
        assert.ok(pending.every(j => j.attempts === 0))
        await store.complete(winner.owner)
        if (holder) await store.complete(holder.owner)
        else await at(until)
        assert.equal((await peer.claim(controls))[0].job.concurrencyKey, key)
      })
    }
  }
  await t.test('reopen the head mid-scan before the next call', async ctx => {
    const { store, peer } = await setup(ctx, name)
    await store.setResourceLimit({ resourceKey: 'A', maxConcurrency: 1 })
    await store.enqueue({ ...fetchJob, queue: 'other', concurrencyKey: 'A' })
    const [owner] = await store.claim({ ...controls, queue: 'other' })
    const items = [...Array(767).fill(item(corpus.blocked)), item(corpus.winner), item(corpus.winner)]
    await store.submitRun({ taskType: 'fetch', items })
    const [first] = await peer.claim(controls)
    if (first) {
      assert.equal(first.job.concurrencyKey, 'B')
      await peer.complete(first.owner)
    }
    await store.complete(owner.owner)
    assert.equal((await peer.claim(controls))[0].job.concurrencyKey, 'A')
  })
  for (const shape of corpus.shapes) {
    await t.test('high cardinality priority probe: ' + shape, async ctx => {
      const f = await setup(ctx, name)
      const { store, peer } = f
      const n = 513
      const items = [...Array(n).fill(item(corpus.blocked)), item(corpus.winner),
        ...Array.from({ length: 200 }, (_, i) => ({ priority: -1, concurrencyKey: 'tail-' + i }))]
      const request = { ...controls, acceptedJobTypes: ['fetch'] }
      await store.setResourceLimit({ resourceKey: 'A', maxConcurrency: 1 })
      await store.enqueue({ ...fetchJob, queue: 'other', concurrencyKey: 'A' })
      const [owner] = await store.claim({ ...request, queue: 'other' })
      if (shape === 'standalone') await store.enqueueBatch(items.map(job => ({ ...fetchJob, ...job })))
      else await store.submitRun({ taskType: 'fetch', items })
      const claim = await meter(ctx, f)
      let winner
      for (let i = 0; !winner && i < Math.ceil((n + 1) / 64); i++) {
        const { rows, inspected } = await claim()
        assert.ok(inspected <= corpus.candidate_budget)
        ;[winner] = rows
      }
      assert.equal(winner?.job.concurrencyKey, 'B')
      await peer.complete(winner.owner)
      // Opening A must put it back ahead of the lower-priority tail.
      const [started] = await peer.claim(request)
      if (started) await peer.complete(started.owner)
      await store.complete(owner.owner)
      assert.equal((await peer.claim(request))[0].job.concurrencyKey, 'A')
    })
  }
  await mixedWindows(t, name, corpus)
})

async function mixedWindows(t, name, corpus) {
  const { keys, winner, per_key: sizes, max_calls: rounds } = corpus.mixed
  const { head, tail, other_keys: count, priorities: [high, middle, low, last] } = corpus.reopen
  const [a, b] = keys
  const filler = Array.from({ length: count }, (_, i) => ({ concurrencyKey: 'tail-' + i, priority: -1 }))
  const keyed = (concurrencyKey, priority) => ({ concurrencyKey, priority })
  const push = (store, items) => store.enqueueBatch(items.map(item => ({ ...fetchJob, ...item })))
  async function hold(store, resources) {
    for (const resourceKey of resources) {
      await store.setResourceLimit({ resourceKey, maxConcurrency: 1 })
      await store.enqueue({ ...fetchJob, queue: 'other', concurrencyKey: resourceKey })
    }
    assert.equal((await store.claim({ ...controls, queue: 'other', limit: resources.length })).length, resources.length)
  }
  async function probe(ctx, claim, options = {}) {
    const { rows, inspected, promoted, lookups } = await claim(options)
    assert.ok(inspected <= corpus.candidate_budget)
    assert.ok(rows.length <= corpus.limit)
    ctx.diagnostic(JSON.stringify({ inspected, promoted, lookups }))
    return rows[0]
  }

  for (const shape of corpus.shapes) for (const size of sizes) for (const grouped of [false, true]) {
    const label = [shape, grouped ? 'grouped' : 'alternating', size].join(' ')
    await t.test('two closed streams: ' + label, async ctx => {
      const f = await setup(ctx, name), { store, peer } = f
      await hold(store, keys)
      // Distinct priorities force the intended order even at identical run_at.
      const items = Array.from({ length: size * 2 }, (_, i) =>
        keyed(grouped ? (i < size ? a : b) : keys[i % 2], size * 2 - i))
      items.push(keyed(winner, 0))
      // Exercise both a complete key inventory and its high-cardinality fallback.
      if (size > head) items.push(...filler)
      if (shape === 'run') await store.submitRun({ taskType: 'fetch', items })
      else await push(store, items)
      const claim = await meter(ctx, f)
      let selected
      for (let i = 0; !selected && i < rounds; i++) selected = await probe(ctx, claim)
      assert.equal(selected?.job.concurrencyKey, winner)
      assert.equal((await peer.queueStats()).find(r => r.queue === 'default').pending, items.length - 1)
      assert.ok((await peer.listJobs({ queue: 'default', status: 'pending', limit: 200 })).every(j => j.attempts === 0))
    })
  }

  for (const change of ['type', 'run', 'insert', 'due']) {
    await t.test('reconsider a higher-ranked gap on ' + change, async ctx => {
      const f = await setup(ctx, name), { store, peer, at } = f
      await hold(store, [a])
      const another = { ...fetchJob, ...keyed(winner, last) }
      await push(store, [...Array(head).fill(keyed(a, high)), ...Array(tail).fill(keyed(a, low)), another, ...filler])
      const claim = await meter(ctx, f), filter = { acceptedJobTypes: ['fetch', 'priority'] }
      // Use an unkeyed winner in two branches to catch NOT IN dropping NULL.
      const x = { jobType: 'priority', priority: middle, concurrencyKey: change === 'type' || change === 'due' ? 'X' : undefined }
      let resume
      if (change === 'type') {
        await store.pauseJobType('default', x.jobType)
        await store.enqueue(x)
        resume = () => store.resumeJobType('default', x.jobType)
      } else if (change === 'run') {
        const run = await store.submitRun({ taskType: x.jobType, items: [{ priority: x.priority }] })
        await store.pauseRun(run.id)
        resume = () => store.resumeRun(run.id)
      } else if (change === 'due') {
        const runAt = await store.now() + (f.controlled ? 1 : 900)
        await store.enqueue({ ...x, runAt })
        resume = () => at(runAt)
      } else resume = () => store.enqueue(x)
      const first = await probe(ctx, claim, filter)
      if (first) {
        assert.equal(first.job.concurrencyKey, winner)
        await peer.complete(first.owner)
        await store.enqueue(another)
      }
      await resume()
      const second = await probe(ctx, claim, filter)
      assert.equal(second?.job.jobType, x.jobType)
      assert.equal(second?.job.priority, middle)
      assert.equal(second?.job.concurrencyKey, x.concurrencyKey)
    })
  }
  if (name !== 'sqlite' && name !== 'postgres') return
  await t.test('recheck a timed second stream after the final lock wait', async ctx => {
    const f = await setup(ctx, name), { store, peer, at } = f
    await hold(store, [a])
    await store.setResourceLimit({ resourceKey: b, maxConcurrency: 1 })
    await push(store, [...Array(head).fill(keyed(a, high)), ...Array(tail).fill(keyed(b, low)), ...filler])
    const { job: c } = await store.enqueue({ ...fetchJob, ...keyed(winner, last) })
    const claim = await meter(ctx, f)
    const first = Session.prototype.first
    let waited = false
    const until = await store.cooldownResource(b, 600)
    // The two priority probes skipped A and then A+B. Delay only after C
    // was locked in the real transaction; B opens before final assignment.
    ctx.mock.method(Session.prototype, 'first', async function (sql, args, ...rest) {
      const result = await first.call(this, sql, args, ...rest)
      if (!waited && args?.[0] === c.id && sql.includes(' FROM ' + this.t.jobs + ' WHERE id=?')) {
        waited = true
        await at(until)
      }
      return result
    })
    assert.equal(await probe(ctx, claim), undefined)
    assert.ok(waited)
    assert.equal((await peer.getJob(c.id)).attempts, 0)
    assert.equal((await probe(ctx, claim)).job.concurrencyKey, b)
  })
}

governance('C43', async (_t, { store, peer }) => {
  const key = 'A', set = limit => store.setResourceLimit({ resourceKey: key, ...limit })
  const jobs = await peer.enqueueBatch([4, 3, 2, 1].map(priority => ({ ...fetchJob, priority, concurrencyKey: key })))
  await set({ minIntervalMs: 60000 })
  for (const [i, job] of jobs.entries()) {
    const [next] = await peer.claim(controls)
    assert.equal(next.job.id, job.id)
    const gate = (await peer.getResourceLimit(key)).nextAllowedAt
    assert.equal(gate, i % 2 ? undefined : next.attempt.startedAt + 60000)
    await store.complete(next.owner)
    if (i === 0) {
      assert.equal((await set({ minIntervalMs: 1 })).nextAllowedAt, gate)
      assert.deepEqual(await peer.claim(controls), [])
      assert.equal((await set({ maxConcurrency: 2 })).nextAllowedAt, undefined)
    } else if (i === 1) await set({ minIntervalMs: 60000 })
    else if (i === 2) assert.equal((await set({ minIntervalMs: 0 })).nextAllowedAt, undefined)
  }
  assert.equal((await peer.getResourceLimit(key)).nextAllowedAt, undefined)
})

governance('C44', async (_t, { store, peer, at, controlled }) => {
  const app = new JobLoom({ backend: store }), key = 'A'
  const [a1, a2, b] = await store.enqueueBatch(['A', 'A', 'B'].map((concurrencyKey, i) =>
    ({ ...fetchJob, concurrencyKey, priority: 10 - i })))
  await assert.rejects(app.cooldownResource(key, 500), missing)
  await app.setResourceLimit({ resourceKey: key, maxConcurrency: 2 })
  for (const invalidDelay of [0, -1, 1.5, NaN, 86400001, null]) {
    await assert.rejects(app.cooldownResource(key, invalidDelay), invalid)
  }
  assert.equal((await peer.getResourceLimit(key)).cooldownUntil, undefined)
  const first = await app.cooldownResource(key, 500)
  if (controlled) await at(first - 499)
  assert.equal(await peer.cooldownResource(key, 20), first)
  if (controlled) await at(first - 498)
  const until = await app.cooldownResource(key, 998)
  assert.ok(until > first)
  if (controlled) assert.equal(until, first + 500)
  const replaced = await peer.setResourceLimit({ resourceKey: key, minIntervalMs: 0 })
  assert.equal(replaced.cooldownUntil, until)
  await assert.rejects(app.deleteResourceLimit(key), changed)
  assert.equal((await peer.claim(controls))[0].job.id, b.id)
  await at(until - (controlled ? 1 : 200))
  assert.deepEqual(await peer.claim(controls), [])
  await at(until)
  await app.setResourceLimit({ resourceKey: key, minIntervalMs: 60000 })
  const [firstA] = await peer.claim(controls)
  assert.equal(firstA.job.id, a1.id)
  const retryAt = until + 2000
  const retry = await peer.failOrRetry(firstA.owner, { message: '429', retryAt })
  assert.deepEqual([retry.status, retry.runAt], ['retry_wait', retryAt])
  assert.equal((await peer.getResourceLimit(key)).cooldownUntil, until)
  const next = await app.cooldownResource(key, controlled ? 10 : 100)
  await at(next)
  assert.deepEqual(await peer.claim(controls), [])
  await app.deleteResourceLimit(key)
  await app.setResourceLimit({ resourceKey: key, maxConcurrency: 1 })
  assert.equal((await peer.claim(controls))[0].job.id, a2.id)
})

governance('C45', async (_t, { store, peer, at, controlled }) => {
  const scale = controlled ? 1 : 16
  const [j, last, early] = await store.enqueueBatch([
    { ...fetchJob, priority: 3, maxAttempts: 2, executionTimeoutMs: 50 * scale, cacheKey: 'result_v1' },
    { ...fetchJob, priority: 2, maxAttempts: 1, executionTimeoutMs: 50 * scale },
    { ...fetchJob, priority: 1, maxAttempts: 1, executionTimeoutMs: 30 * scale },
  ])
  const [first] = await store.claim({ workerId: 'a', leaseMs: 25 * scale })
  const [tie] = await peer.claim({ workerId: 'b', leaseMs: 50 * scale })
  const [short] = await store.claim({ workerId: 'c', leaseMs: 20 * scale })
  assert.deepEqual([first, tie, short].map(c => c.job.id), [j.id, last.id, early.id])
  const cutoff = first.attempt.startedAt + 50 * scale
  assert.equal(first.job.lockedUntil, first.attempt.startedAt + 25 * scale)
  assert.equal(first.attempt.executionDeadline, cutoff)
  assert.equal(tie.job.lockedUntil, tie.attempt.executionDeadline)
  assert.ok(short.job.lockedUntil < short.attempt.executionDeadline)
  await at(first.attempt.startedAt + 10 * scale)
  const proof = first.owner
  await peer.heartbeat(proof, 1000 * scale, 'before')
  assert.equal((await store.getJob(j.id)).lockedUntil, cutoff)
  await at(Math.max(cutoff, tie.job.lockedUntil, short.attempt.executionDeadline))
  const [rescued] = await Promise.all([
    peer.rescueExpiredLeases(),
    assert.rejects(store.heartbeat(proof, 10000, 'late'), stale),
    assert.rejects(peer.complete(proof, { late: true }), stale),
    assert.rejects(store.failOrRetry(proof, { message: 'late' }), stale),
    assert.rejects(peer.failOrRetry(proof, { message: 'late', retryAt: cutoff + 10 }), stale),
  ])
  const swept = rescued.concat(await store.rescueExpiredLeases())
  assert.deepEqual(swept.sort(), [j.id, last.id, early.id].sort())
  assert.deepEqual(await peer.rescueExpiredLeases(), [])
  for (const [job, code] of [[j, 'execution_timeout'], [last, 'execution_timeout'], [early, 'lease_expired']]) {
    const history = await peer.listAttempts(job.id)
    assert.equal(history.length, 1)
    assert.deepEqual([history[0].status, history[0].errorCode, history[0].result], ['lost', code, undefined])
    const saved = await store.getJob(job.id)
    assert.equal(saved.lastErrorCode, code)
    assert.equal(saved.result, undefined)
    assert.equal(saved.status, job === j ? 'retry_wait' : 'dead')
  }
  assert.equal((await peer.getJob(j.id)).phase, 'before')
  assert.equal(await peer.cacheGet('result_v1'), undefined)
  if (controlled) await at(cutoff + 1)
  const [next] = await peer.claim(controls)
  assert.deepEqual([next.job.id, next.job.attempts, next.job.fencingToken], [j.id, 2, '2'])
  assert.equal(next.job.lockedUntil, next.attempt.startedAt + 50 * scale)
  assert.equal(next.job.lockedUntil, next.attempt.executionDeadline)
  await assert.rejects(store.complete(proof), stale)
  await peer.complete(next.owner)
})

governance('C46', async (_t, { store, peer, at, controlled }) => {
  const origin = await store.now(), ttl = controlled ? 100 : 400
  await store.pauseQueue('default')
  const input = {
    ...fetchJob, expiresAt: origin + ttl, runAt: origin + ttl / 2, dedupKey: 'shared', submissionId: 'rec',
  }
  const { job: j } = await peer.enqueue(input)
  const parent = await peer.submitRun({ taskType: 'fetch', items: [{ itemKey: 'm', expiresAt: input.expiresAt + 10 }] })
  await store.pauseRun(parent.id)
  const [m] = await store.listJobs({ runId: parent.id })
  await at(input.expiresAt - (controlled ? 1 : 150))
  assert.equal(await peer.expireJobs(1), 0)
  await at(input.expiresAt + 10)
  const bump = await store.enqueue({ ...fetchJob, dedupKey: 'shared', priority: 100 })
  assert.deepEqual([bump.job.id, bump.priorityBumped], [j.id, false])
  const maintenance = new JobLoom({ backend: peer })
  assert.equal(await maintenance.expireJobs(1), 1)
  assert.equal((await store.getJob(j.id)).status, 'cancelled')
  assert.equal((await store.getJob(m.id)).status, 'pending')
  assert.equal(await maintenance.expireJobs(1), 1)
  assert.equal(await maintenance.expireJobs(1), 0)
  for (const job of [j, m]) {
    const row = await store.getJob(job.id)
    assert.deepEqual([row.status, row.attempts, row.lastErrorCode], ['cancelled', 0, 'job_expired'])
    assert.ok(row.finishedAt >= row.expiresAt)
    assert.deepEqual(await peer.listAttempts(row.id), [])
  }
  const done = await peer.getRun(parent.id)
  assert.deepEqual([done.status, done.controlStatus, done.cancelledItems, done.failedItems, done.runningItems],
    ['failed', 'paused', 1, 0, 0])
  const receipt = await store.enqueue(input)
  assert.deepEqual([receipt.job.id, receipt.deduplicated], [j.id, true])
  const fresh = await peer.enqueue({ ...fetchJob, dedupKey: 'shared' })
  assert.notEqual(fresh.job.id, j.id)
  assert.equal(fresh.deduplicated, false)
  assert.deepEqual(await store.previewDeadJobs(), [])
  await assert.rejects(peer.cloneRun(parent.id), changed)
})

governance('C47', async (_t, { store, peer, at, controlled }) => {
  const timeout = controlled ? 50 : 450, expiresAt = await store.now() + timeout
  const [finish, retry, lost, waiting] = await store.enqueueBatch([3, 2, 1, 0].map(priority => ({
    ...fetchJob, priority, expiresAt, executionTimeoutMs: priority === 1 ? timeout : undefined,
  })))
  const [one] = await store.claim(controls)
  const [two] = await peer.claim({ workerId: 'b' })
  const [three] = await store.claim({ workerId: 'c' })
  assert.deepEqual([one.job.id, two.job.id, three.job.id], [finish.id, retry.id, lost.id])
  await at(three.job.lockedUntil)
  assert.deepEqual(await peer.claim(controls), [])
  await store.heartbeat(one.owner)
  await peer.failOrRetry(two.owner, { message: 'retry', code: 'upstream', retryAt: expiresAt + timeout })
  assert.deepEqual(await peer.rescueExpiredLeases(), [lost.id])
  assert.equal((await store.complete(one.owner)).status, 'completed')
  assert.equal(await peer.expireJobs(), 1)
  for (const [job, status, cause] of [[retry, 'failed', 'upstream'], [lost, 'lost', 'execution_timeout']]) {
    const saved = await store.getJob(job.id)
    assert.deepEqual([saved.status, saved.attempts, saved.lastErrorCode], ['cancelled', 1, 'job_expired'])
    const [attempt] = await peer.listAttempts(job.id)
    assert.deepEqual([attempt.status, attempt.errorCode], [status, cause])
  }
  const unstarted = await peer.getJob(waiting.id)
  assert.deepEqual([unstarted.status, unstarted.attempts], ['cancelled', 0])
  assert.deepEqual(await store.previewDeadJobs(), [])
})

governance('C48', async (_t, { store, peer }) => {
  const app = new JobLoom({ backend: peer })
  const input = { ...fetchJob, dedupKey: 'shared' }
  const lookup = () => app.getJobByDedupKey('default', 'shared')
  const revoke = job => app.cancelByDedupKey('default', 'shared', job.id, job.fencingToken)
  const { job: old } = await store.enqueue(input)
  assert.equal((await lookup()).id, old.id)
  assert.equal(old.fencingToken, '0')
  const [first] = await store.claim(controls)
  await assert.rejects(revoke(old), changed)
  await store.complete(first.owner)
  await assert.rejects(revoke(first.job), missing)
  assert.equal(await lookup(), undefined)
  const { job: fresh } = await store.enqueue(input)
  await assert.rejects(revoke(old), changed)
  assert.equal((await lookup()).id, fresh.id)
  assert.equal((await lookup()).status, 'pending')
  await assert.rejects(revoke({ ...fresh, fencingToken: 0 }), invalid)
  await assert.rejects(revoke({ ...fresh, fencingToken: '9223372036854775808' }), invalid)
  assert.equal((await revoke(fresh)).status, 'cancelled')
  assert.equal((await store.getJob(fresh.id)).attempts, 0)
  assert.equal((await store.getJob(old.id)).status, 'completed')
  const { job: later } = await store.enqueue(input)
  const [active] = await store.claim(controls)
  assert.equal(active.job.id, later.id)
  await revoke(active.job)
  await assert.rejects(store.complete(active.owner), stale)
  await assert.rejects(store.getJobByDedupKey('', 'key'), invalid)
  await assert.rejects(store.getJobByDedupKey('default', ''), invalid)
})

for (const name of names) {
  test(name + ' C45 runtime aborts at the cutoff and ignores late Promise results, progress and cache fills', async t => {
    const { store, peer } = await setup(t, name, true)
    const app = new JobLoom({ backend: store, leaseMs: 3000 })
    let invoked = false, signalled = false, lateCode
    app.registerJob('fetch', async (_, ctx) => {
      invoked = true
      await new Promise(resolve => ctx.signal.addEventListener('abort', resolve, { once: true }))
      signalled = true
      await sleep(10)
      try { await ctx.setPhase('late') } catch (error) { lateCode = error.code }
      return 'ignored'
    }, { cache: { ttlMs: 10000 } })
    const { job } = await app.enqueue('fetch', {}, { executionTimeoutMs: 250, maxAttempts: 1, cacheKey: 'v1:late' })
    await assert.rejects(app.runOnce(), stale)
    assert.equal(invoked && signalled, true)
    assert.equal(lateCode, 'fencing_mismatch')
    await eventually(async () => await peer.now() >= (await store.getJob(job.id)).lockedUntil, 'lease still live')
    assert.deepEqual(await peer.rescueExpiredLeases(), [job.id])
    assert.equal((await peer.getJob(job.id)).lastErrorCode, 'execution_timeout')
    assert.equal((await peer.getJob(job.id)).result, undefined)
    assert.equal(await peer.cacheGet('v1:late'), undefined)
  })

  test(name + ' C46 admission, clone and expiry recovery without any handlers', async t => {
    const { store, peer, at } = await setup(t, name)
    const app = new JobLoom({ backend: store, rescueIntervalMs: 30, schedulerOnly: true })
    for (const executionTimeoutMs of [0, -1, 2.2, 86400001, null]) {
      await assert.rejects(app.enqueue('fetch', {}, { executionTimeoutMs }), invalid)
      await assert.rejects(app.submitRun({ taskType: 'fetch', items: [{}, { executionTimeoutMs }] }), invalid)
    }
    const now = await store.now(), end = now + 500
    await assert.rejects(app.enqueue('fetch', {}, { expiresAt: now }), invalid)
    await assert.rejects(app.enqueueBatch([fetchJob, { ...fetchJob, runAt: end, expiresAt: end }]), invalid)
    assert.deepEqual(await peer.listJobs(), [])
    assert.deepEqual(await peer.listRuns(), [])
    const bounds = { executionTimeoutMs: 5000, expiresAt: end }
    const parent = await app.submitRun({ taskType: 'fetch', items: [bounds] })
    const [c] = await peer.claim(controls)
    await store.failOrRetry(c.owner, { message: 'dead' })
    for (const child of [await peer.cloneRun(parent.id), await peer.rerunFailed(parent.id)]) {
      const [row] = await store.listJobs({ runId: child.id })
      assert.deepEqual([row.executionTimeoutMs, row.expiresAt], [bounds.executionTimeoutMs, bounds.expiresAt])
    }
    const { value: [j] } = await app.enqueueChunks([{ ...fetchJob, ...bounds }], { chunkSize: 1 }).next()
    assert.deepEqual([j.executionTimeoutMs, j.expiresAt], [bounds.executionTimeoutMs, bounds.expiresAt])
    await peer.pauseQueue('default')
    await at(end)
    await assert.rejects(peer.retryDeadJob(c.job.id), changed)
    await assert.rejects(peer.rerunFailed(parent.id), changed)
    const loop = app.start()
    try {
      await eventually(async () => (await peer.getJob(j.id)).status === 'cancelled', 'no-handler recovery missing')
      assert.equal((await peer.listJobs({ status: 'cancelled' })).length, 3)
    } finally { await app.stop(); await loop }
  })
}

test('memory C42 a saturated key is skipped as a unit even across distinct Run and type heads', async t => {
  const { store } = await setup(t, 'memory')
  await store.setResourceLimit({ resourceKey: 'A', maxConcurrency: 1 })
  await store.enqueue({ ...fetchJob, queue: 'other', concurrencyKey: 'A' })
  const [holder] = await store.claim({ ...controls, queue: 'other' })
  for (let i = 0; i < 300; i++) {
    await store.submitRun({ taskType: 'kind-' + i, items: [{ concurrencyKey: 'A', priority: 10 }] })
  }
  const winners = await store.enqueueBatch(Array.from({ length: 2 }, () => ({ ...fetchJob, concurrencyKey: 'B' })))
  const types = ['fetch', ...Array.from({ length: 300 }, (_, i) => 'kind-' + i)]
  for (const acceptedJobTypes of [types, undefined]) {
    const [winner] = await store.claim({ ...controls, acceptedJobTypes })
    assert.ok(winners.some(j => j.id === winner.job.id))
    await store.complete(winner.owner)
  }
  await store.complete(holder.owner)
  assert.equal((await store.claim(controls))[0].job.concurrencyKey, 'A')
})

test('memory C45 a local permit wait consumes the hard timeout before a callback can start', async t => {
  const { store } = await setup(t, 'memory', true)
  const app = new JobLoom({ backend: store, leaseMs: 3000 })
  let release, entered = 0
  const hold = new Promise(resolve => { release = resolve })
  app.registerJob('fetch', async () => { entered++; await hold }, {
    rateLimit: { resource: 'local', maxConcurrency: 1 },
  })
  await app.enqueue('fetch')
  const active = app.runOnce()
  try {
    await eventually(() => entered === 1, 'permit not acquired')
    const { job } = await app.enqueue('fetch', {}, { executionTimeoutMs: 100, maxAttempts: 1 })
    await assert.rejects(app.runOnce(), stale)
    assert.equal(entered, 1)
    await eventually(async () => (await store.rescueExpiredLeases()).includes(job.id), 'lost waiter not rescued')
    assert.equal((await store.getJob(job.id)).lastErrorCode, 'execution_timeout')
  } finally {
    release()
    await active
  }
})

test('older adapters cannot silently ignore bounded admissions or start unguarded maintenance', async () => {
  let calls = 0
  const send = () => { calls++ }
  const backend = { mode: 'memory', enqueue: send, enqueueBatch: send, submitRun: send, cleanup: send, leader: {} }
  const app = new JobLoom({ backend })
  const input = { jobType: 'fetch', executionTimeoutMs: 100 }
  await assert.rejects(app.enqueue('fetch', {}, { executionTimeoutMs: 100 }), changed)
  await assert.rejects(app.enqueueBatch([input]), changed)
  await assert.rejects(app.enqueueChunks([input], { chunkSize: 1 }).next(), changed)
  await assert.rejects(app.submitRun({ taskType: 'fetch', items: [input] }), changed)
  await assert.rejects(app.pauseQueue('default'), { code: 'backend_unavailable' })
  assert.throws(() => new JobLoom({ backend, maintenance: { intervalMs: 10, policy: { jobsMs: 1 } } }), invalid)
  assert.equal(calls, 0)
})

for (const name of names) {
  test(name + ' C47 retry beyond expiry, exhausted budget and competing expiration passes', async t => {
    const { store, peer, at } = await setup(t, name)
    const expiresAt = await store.now() + 400
    const [later, exhausted, permanent] = await store.enqueueBatch([3, 2, 1].map(priority => ({
      ...fetchJob, priority, expiresAt, maxAttempts: priority === 2 ? 1 : 3, dedupKey: 'work-' + priority,
    })))
    const [one, two, three] = await peer.claim({ ...controls, limit: 3 })
    const retry = { message: 'later', retryAt: expiresAt + 60000 }
    assert.equal((await peer.failOrRetry(one.owner, retry)).status, 'retry_wait')
    await at(expiresAt)
    await store.failOrRetry(two.owner, retry)
    await store.failOrRetry(three.owner, { message: 'permanent' })
    const counts = await Promise.all([store.expireJobs(1), peer.expireJobs(1)])
    assert.equal(counts[0] + counts[1], 1)
    assert.equal((await store.getJob(later.id)).status, 'cancelled')
    assert.equal((await store.listAttempts(later.id))[0].status, 'retry')
    for (const target of [permanent, exhausted]) {
      const saved = await peer.getJob(target.id)
      assert.equal(saved.status, 'dead')
      assert.equal((await peer.listAttempts(target.id))[0].status, 'failed')
      await assert.rejects(peer.retryDeadJob(target.id), changed)
      const [result] = await store.replayDeadJobs({ targets: [{ id: target.id, fencingToken: saved.fencingToken }] })
      assert.equal(result.error.code, 'invalid_state_transition')
    }
    for (const j of [later, exhausted, permanent]) {
      assert.equal(await store.getJobByDedupKey(j.queue, j.dedupKey), undefined)
    }
  })
}
