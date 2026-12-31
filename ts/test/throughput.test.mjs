import assert from 'node:assert/strict'
import test from 'node:test'
import { JobLoom, JobLoomError, MemoryBackend, PermanentFailure } from 'jobloom/worker'
import { eventually } from './conformance.mjs'

const invalid = { code: 'invalid_argument' }
const cache = { ttlMs: 60_000, coalesce: true }
const key = 'v1:item'
const task = { jobType: 'fetch', cacheKey: key }

function gate() {
  let release
  const blocked = new Promise(resolve => { release = resolve })
  return { blocked, release }
}

test('fairQueues rotates eligible queues, preserves priorities and stops at a failed claim', async () => {
  for (const fairQueues of [[], ['a', 'a'], [' '], Array.from({ length: 65 }, (_, i) => 'q' + i)]) {
    assert.throws(() => new JobLoom({ fairQueues }), invalid)
  }
  assert.throws(() => new JobLoom({ queue: 'one', fairQueues: ['two'] }), invalid)
  const b = new MemoryBackend(), seen = [], calls = []
  const fairQueues = ['sleep', 'bulk', 'fast']
  const app = new JobLoom({ backend: b, fairQueues })
  fairQueues.reverse()
  app.registerJob('fetch', job => { seen.push([job.queue, job.priority]) })
  const paused = await b.submitRun({ taskType: 'fetch', queue: 'sleep', items: [{ priority: 100 }] })
  await b.pauseRun(paused.id)
  await app.enqueue('unknown', {}, { queue: 'sleep' })
  await app.enqueueBatch(['bulk', 'fast'].flatMap(queue => [0, 10].map(priority => ({ jobType: 'fetch', queue, priority }))))
  const claim = b.claim.bind(b)
  b.claim = async r => { calls.push(r.queue); return claim(r) }
  assert.equal(await app.runOnce({ limit: 4 }), 4)
  assert.deepEqual(seen, [['bulk', 10], ['fast', 10], ['bulk', 0], ['fast', 0]])
  calls.length = 0
  assert.equal(await app.runOnce({ limit: 10 }), 0)
  assert.deepEqual(calls, ['sleep', 'bulk', 'fast'])
  await app.enqueue('fetch', {}, { queue: 'outside' })
  assert.equal(await app.runOnce({ queue: 'outside' }), 1)
  calls.length = 0
  b.claim = async r => { calls.push(r.queue); throw new JobLoomError('backend_unavailable') }
  await assert.rejects(app.runOnce(), { code: 'backend_unavailable' })
  assert.equal(calls.length, 1)
})

test('worker slots share the starting position and claim only when free', { timeout: 6000 }, async () => {
  const app = new JobLoom({ fairQueues: ['a', 'b'], concurrency: 2 })
  const busy = gate(), seen = []
  app.registerJob('fetch', async j => { seen.push(j.queue); await busy.blocked })
  for (const queue of ['a', 'a', 'b', 'b']) await app.enqueue('fetch', null, { queue })
  const loop = app.start()
  try {
    await eventually(() => seen.length === 2, 'missing concurrent claims')
    assert.deepEqual(seen.sort(), ['a', 'b'])
    assert.equal((await app.backend.listJobs({ status: 'pending' })).length, 2)
    assert.equal((await app.backend.listJobs({ status: 'running' })).length, 2)
  } finally {
    const stop = app.stop()
    busy.release()
    await Promise.all([stop, loop])
  }
})

test('chunked admission waits for each acknowledgement and consumer; publishes only the confirmed prefix', async () => {
  const b = new MemoryBackend(), app = new JobLoom({ backend: b }), pending = gate()
  app.registerJob('fetch', () => {}, { retry: { maxAttempts: 7 } })
  let pulled = 0, closed = false, writes = 0
  const admit = b.enqueueBatch.bind(b)
  b.enqueueBatch = async rows => { writes++; await pending.blocked; return admit(rows) }
  async function* source() {
    const payload = { n: 0 }
    try {
      for (let i = 0; i < 5; i++) {
        payload.n = i
        pulled++
        yield { jobType: 'fetch', submissionId: 'input-' + i, payload }
      }
    } finally { closed = true }
  }
  const iterator = app.enqueueChunks(source(), { chunkSize: 2 })
  const first = iterator.next()
  await eventually(() => writes === 1, 'did not start batch')
  assert.equal(pulled, 2)
  assert.equal((await b.listJobs()).length, 0)
  pending.release()
  const { value } = await first
  assert.deepEqual(value.map(j => j.payload.n), [0, 1])
  assert.equal(value[0].maxAttempts, 7)
  assert.equal(pulled, 2)
  assert.equal((await iterator.next()).value.length, 2)
  assert.equal((await iterator.next()).value.length, 1)
  assert.equal((await iterator.next()).done, true)
  assert.equal(closed, true)
  assert.equal(writes, 3)
  const invalidInput = app.enqueueChunks([{ jobType: 'new' }, { jobType: 'fetch', submissionId: 'input-1' }], { chunkSize: 2 })
  await assert.rejects(invalidInput.next(), { code: 'already_exists' })
  assert.equal((await b.listJobs()).length, 5)
  for (const chunkSize of [0, 1025, 1.5]) await assert.rejects(app.enqueueChunks([], { chunkSize }).next(), invalid)
})

test('input, delivery, cancellation and ambiguous storage failures never prefetch or replay chunks', async () => {
  const b = new MemoryBackend(), app = new JobLoom({ backend: b })
  let pulled = 0, closed = 0
  function* input() {
    try {
      for (let i = 0; i < 20; i++) { pulled++; yield { jobType: 'fetch' } }
    } finally { closed++ }
  }
  const ctrl = new AbortController()
  const stream = app.enqueueChunks(input(), { chunkSize: 2, signal: ctrl.signal })
  await stream.next()
  ctrl.abort()
  await assert.rejects(stream.next(), { name: 'AbortError' })
  assert.equal(pulled, 2)
  await assert.rejects(async () => {
    for await (const _ of app.enqueueChunks(input(), { chunkSize: 3 })) throw new Error('consumer stopped')
  }, /consumer stopped/)
  assert.equal(pulled, 5)
  function* broken() {
    yield { jobType: 'one' }
    throw new Error('source stopped')
  }
  await assert.rejects(app.enqueueChunks(broken(), { chunkSize: 2 }).next(), /source stopped/)
  const write = b.enqueueBatch.bind(b)
  let calls = 0
  b.enqueueBatch = async rows => {
    calls++
    const result = await write(rows)
    if (calls === 2) throw new JobLoomError('outcome_unknown')
    return result
  }
  const uncertain = app.enqueueChunks(input(), { chunkSize: 2 })
  assert.equal((await uncertain.next()).value.length, 2)
  await assert.rejects(uncertain.next(), { code: 'outcome_unknown' })
  assert.equal(pulled, 9)
  assert.equal(closed, 3)
  assert.equal(calls, 2)
  assert.equal((await b.listJobs()).length, 9)
})

test('chunk cancellation releases a stalled producer but never hides a confirmed in-flight acknowledgement',
  { timeout: 3000 }, async () => {
    const app = new JobLoom(), ctrl = new AbortController()
    let pulls = 0, closed = 0
    const source = {
      [Symbol.asyncIterator]() { return this },
      async next() { pulls++; return new Promise(() => {}) },
      async return() { closed++; return new Promise(() => {}) },
    }
    const first = app.enqueueChunks(source, { chunkSize: 1, signal: ctrl.signal }).next()
    await eventually(() => pulls === 1, 'not reading')
    ctrl.abort()
    await assert.rejects(first, { name: 'AbortError' })
    assert.equal(closed, 1)
    assert.deepEqual(await app.backend.listJobs(), [])
    const during = new AbortController(), write = app.backend.enqueueBatch.bind(app.backend)
    app.backend.enqueueBatch = async rows => { during.abort(); return write(rows) }
    const stream = app.enqueueChunks([task, task], { chunkSize: 1, signal: during.signal })
    assert.equal((await stream.next()).value.length, 1)
    await assert.rejects(stream.next(), { name: 'AbortError' })
    assert.equal((await app.backend.listJobs()).length, 1)
  })

test('coalesced jobs renew independent leases, re-read after confirmed fill, and cancelled waiters never unlock it',
  { timeout: 7000 }, async () => {
    const b = new MemoryBackend(), events = [], fill = gate()
    const app = new JobLoom({ backend: b, leaseMs: 600, observe: e => events.push(e) })
    let calls = 0
    app.registerJob('fetch', async () => { calls++; await fill.blocked; return null }, { cache })
    const first = await app.enqueueBatch([task, task, task])
    const owner = app.runOnce()
    await eventually(() => calls === 1, 'no fill')
    const ctrl = new AbortController()
    const waiter = app.runOnce({ signal: ctrl.signal })
    const last = app.runOnce()
    try {
      await eventually(async () => (await b.listJobs({ status: 'running' })).length === 3, 'missing waiters')
      const initial = await b.listJobs({ status: 'running' })
      await eventually(async () => (await b.listJobs({ status: 'running' })).every(j =>
        j.lockedUntil > initial.find(row => j.id === row.id).lockedUntil), 'waiters did not heartbeat')
      ctrl.abort()
      await assert.rejects(waiter, { name: 'AbortError' })
      assert.equal(calls, 1)
      assert.equal(await b.cacheGet(key), undefined)
    } finally { fill.release() }
    assert.deepEqual(await Promise.all([owner, last]), [1, 1])
    assert.equal(calls, 1)
    assert.equal(await b.cacheGet(key), null)
    assert.deepEqual(events.map(event => event.cacheHit), [false, true])
    const jobs = await Promise.all(first.map(j => b.getJob(j.id)))
    assert.equal(jobs.filter(j => j.status === 'completed' && j.result === null).length, 2)
    assert.equal(jobs.filter(j => j.status === 'running').length, 1)
  })

test('coalescing hands over failed, lost and uncertain fills without sharing errors or stale results', async () => {
  for (const failure of ['handler', 'lost', 'ambiguous']) {
    const b = new MemoryBackend(), app = new JobLoom({ backend: b }), fill = gate()
    let calls = 0
    const complete = b.complete.bind(b)
    b.complete = async (owner, result) => {
      const job = await complete(owner, result)
      if (result === 1 && failure === 'ambiguous') throw new JobLoomError('outcome_unknown')
      return job
    }
    app.registerJob('fetch', async () => {
      const n = ++calls
      if (n === 1) {
        await fill.blocked
        if (failure === 'handler') throw new PermanentFailure()
      }
      return n
    }, { cache })
    await app.enqueueBatch([task, task])
    const one = app.runOnce()
    await eventually(() => calls === 1, 'no fill')
    const [active] = await b.listJobs({ status: 'running' })
    const two = app.runOnce()
    await eventually(async () => (await b.listJobs({ status: 'running' })).length === 2, 'no waiter')
    if (failure === 'lost') await b.cancelJob(active.id)
    fill.release()
    if (failure === 'handler') assert.equal(await one, 1)
    else await assert.rejects(one, { code: failure === 'lost' ? 'fencing_mismatch' : 'outcome_unknown' })
    assert.equal(await two, 1)
    assert.equal(calls, 2)
    assert.equal(await b.cacheGet(key), 2)
  }
})

test('coalescing is optional, never crosses cache authorities or runs for local fallback / unkeyed work', async () => {
  const b = new MemoryBackend(), other = new MemoryBackend(), app = new JobLoom({ backend: b })
  const authorities = new Map()
  b.jobCache = id => authorities.get(id) ?? null
  const stalled = gate()
  let calls = 0
  const handler = async () => { calls++; await stalled.blocked; return 'done' }
  app.registerJob('fetch', handler, { cache })
  app.registerJob('normal', handler, { cache: { ttlMs: 1000 } })
  const same = { jobType: 'normal', cacheKey: key }
  const jobs = await app.enqueueBatch([task, task, task, task, { jobType: 'fetch' }, same, same])
  authorities.set(jobs[0].id, b)
  authorities.set(jobs[1].id, other)
  for (const j of jobs.slice(4)) authorities.set(j.id, b)
  const all = Promise.all(jobs.map(() => app.runOnce()))
  try { await eventually(() => calls === 7, 'work was incorrectly coalesced') }
  finally { stalled.release() }
  await all
})
