import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { JobLoom, JobLoomError } from 'jobloom/worker'
import { dispatch } from './dispatch-fixture.mjs'
import { controls, invalid } from './governance-fixture.mjs'

const cases = JSON.parse(readFileSync(new URL('../../spec/v1/conformance/queue-policies.json', import.meta.url)))
const { queues, turns } = cases
function worker(backend, strategy, weights, jobType, run = () => {}) {
  const queuePolicy = { strategy, queues: [...queues], weights: weights && [...weights] }
  const app = new JobLoom({ backend, queuePolicy })
  // Mutating the caller's arrays must not change future starts or probes.
  queuePolicy.queues.reverse()
  queuePolicy.weights?.reverse()
  app.registerJob(jobType, run)
  return app
}

dispatch('C70', async (t, { store, peer }, vector) => {
  const claim = t.mock.method(store, 'claim')
  for (const queuePolicy of [...cases.invalid, { strategy: 'strict', queues: Array.from({ length: 65 }, (_, i) => 'q' + i) }]) {
    assert.throws(() => new JobLoom({ backend: store, queuePolicy }), invalid)
  }
  const policy = { strategy: 'strict', queues }
  for (const other of [{ queue: 'default' }, { fairQueues: ['default'] }]) {
    assert.throws(() => new JobLoom({ backend: store, queuePolicy: policy, ...other }), invalid)
  }
  assert.equal(claim.mock.callCount(), 0)
  const many = Array.from({ length: 64 }, (_, i) => 'q' + i)
  assert.doesNotThrow(() => new JobLoom({ backend: store,
    queuePolicy: { strategy: 'weighted', queues: many, weights: many.map((_, i) => i ? 64 : 1) } }))
  assert.equal(claim.mock.callCount(), 0)
  for (const { strategy, cycle, weights } of cases.backlog) {
    const got = [], jobType = 'fetch.' + strategy
    const app = worker(store, strategy, weights, jobType, job => { got.push([job.queue, job.priority]) })
    await peer.enqueueBatch(queues.flatMap(queue => vector.initial_state.per_queue_priorities.map(priority =>
      ({ queue, jobType, priority }))))
    assert.equal(await app.runOnce({ limit: turns }), turns)
    const counts = new Map(queues.map(q => [q, 0]))
    const expected = Array.from({ length: turns }, (_, i) => {
      const q = cycle[i % cycle.length]
      counts.set(q, counts.get(q) + 1)
      return [q, turns - counts.get(q)]
    })
    assert.deepEqual(got, expected)
    assert.deepEqual([...counts.values()], vector.expected.counts[strategy])
  }
  assert.equal(claim.mock.callCount(), turns * 3)
  assert.ok(claim.mock.calls.every(c => c.arguments[0].limit === 1))
  const app = new JobLoom({ backend: store }), got = []
  app.registerJob('unchanged', job => { got.push(job.priority) })
  for (const priority of [1, 3, 2]) await app.enqueue('unchanged', {}, { priority })
  assert.equal(await app.runOnce({ limit: 3 }), 3)
  assert.deepEqual(got, [3, 2, 1])
  const rotation = new JobLoom({ backend: store, fairQueues: queues }), legacy = []
  rotation.registerJob('legacy', job => { legacy.push(job.queue) })
  await peer.enqueueBatch(['b', 'b', 'c'].map(queue => ({ queue, jobType: 'legacy' })))
  assert.equal(await rotation.runOnce({ limit: 3 }), 3)
  assert.deepEqual(legacy, ['b', 'c', 'b'])
})

dispatch('C71', async (t, f, vector) => {
  const { store, peer, at } = f, blocked = []
  let probes = [], fault, stop
  const original = store.claim.bind(store)
  t.mock.method(store, 'claim', async request => {
    probes.push(request.queue)
    assert.equal(request.limit, 1)
    if (request.queue === 'b' && fault === 'backend_unavailable') throw new JobLoomError(fault)
    const result = await original(request)
    if (request.queue === 'b' && fault === 'outcome_unknown') {
      assert.equal(result.length, 1)
      throw new JobLoomError(fault)
    }
    if (stop) stop.abort()
    return result
  })
  for (const hole of vector.initial_state.holes) {
    const jobType = 'fetch.' + hole, base = { queue: 'a', jobType }
    if (hole === 'run_paused') {
      const parent = await peer.submitRun({ queue: 'a', taskType: jobType, items: [{}] })
      await peer.pauseRun(parent.id)
      blocked.push(...await peer.listJobs({ runId: parent.id }))
    } else if (hole !== 'empty') {
      if (hole === 'unsupported_type') base.jobType = 'other'
      if (hole === 'queue_paused') await peer.pauseQueue('a')
      if (hole === 'type_paused') await peer.pauseJobType('a', jobType)
      if (hole === 'saturated' || hole === 'cooldown') {
        const key = base.concurrencyKey = 'blocked.' + hole
        await peer.setResourceLimit({ resourceKey: key, maxConcurrency: 1 })
        if (hole === 'cooldown') await peer.cooldownResource(key, 30000)
        else {
          await peer.enqueue({ queue: 'holding', jobType: 'owner', concurrencyKey: key })
          assert.equal((await peer.claim({ ...controls, queue: 'holding', limit: 1 })).length, 1)
          probes = []
        }
      }
      if (hole === 'expired') base.expiresAt = await peer.now() + 150
      blocked.push((await peer.enqueue(base)).job)
      if (base.expiresAt) await at(base.expiresAt)
    }
    await peer.enqueueBatch(['b', 'c'].flatMap(queue => Array.from({ length: 9 }, () => ({ queue, jobType }))))
    for (const { strategy, weights, probes: expected } of cases.holes) {
      const app = worker(store, strategy, weights, jobType)
      for (const path of expected) {
        probes = []
        assert.equal(await app.runOnce(), 1)
        assert.deepEqual(probes, path, hole + ': ' + strategy)
      }
    }
    if (hole === 'queue_paused') await peer.resumeQueue('a')
  }
  for (const job of blocked) assert.equal((await peer.getJob(job.id)).attempts, 0)

  for (const { strategy, weights } of cases.backlog) {
    const jobType = 'probe.' + strategy
    const fresh = () => worker(store, strategy, weights, jobType)
    probes = []
    assert.equal(await fresh().runOnce(), 0)
    assert.deepEqual(probes, queues)
    await peer.enqueueBatch(['b', 'c'].map(queue => ({ queue, jobType })))
    for (fault of ['backend_unavailable', 'outcome_unknown']) {
      probes = []
      await assert.rejects(fresh().runOnce(), { code: fault })
      assert.deepEqual(probes, ['a', 'b'])
    }
    fault = undefined
    stop = new AbortController()
    probes = []
    await assert.rejects(fresh().runOnce({ signal: stop.signal }), { name: 'AbortError' })
    assert.deepEqual(probes, ['a'])
    stop = undefined
    const jobs = await peer.listJobs({ jobType })
    assert.deepEqual(jobs.map(j => [j.queue, j.status, j.attempts]).sort(), [['b', 'running', 1], ['c', 'pending', 0]])
  }
})

dispatch('C72', async (t, { store, peer }, vector) => {
  const { slots: concurrency, queue_policy: queuePolicy, backlog } = vector.initial_state
  const app = new JobLoom({ backend: store, concurrency, queuePolicy })
  const probes = [], winners = []
  const firstWaiting = Promise.withResolvers(), resume = Promise.withResolvers(), two = Promise.withResolvers()
  const release = Promise.withResolvers(), claim = store.claim.bind(store)
  t.mock.method(store, 'claim', async request => {
    probes.push(request.queue)
    const result = await claim(request)
    if (request.queue === 'a') {
      firstWaiting.resolve()
      await resume.promise
    }
    return result
  })
  app.registerJob('fetch', async job => {
    winners.push(job.queue)
    if (job.queue === 'b') resume.resolve()
    if (winners.length === 2) two.resolve()
    await release.promise
  })
  await peer.enqueueBatch(queues.flatMap(queue => Array.from({ length: backlog[queue] }, () => ({ queue, jobType: 'fetch' }))))
  const first = app.runOnce()
  await firstWaiting.promise
  const second = app.runOnce()
  await two.promise
  try {
    assert.equal(await app.runOnce(), 0)
    await assert.rejects(app.start(), { code: 'already_exists' })
    assert.equal((await peer.listJobs({ status: 'running' })).length, 2)
    assert.deepEqual(probes, ['a', 'b', 'b', 'c'])
    assert.deepEqual(winners, ['b', 'c'])
  } finally { release.resolve() }
  assert.deepEqual(await Promise.all([first, second]), [1, 1])
  probes.length = 0
  assert.equal(await app.runOnce({ queue: 'c' }), 1)
  assert.equal(await app.runOnce(), 1)
  assert.deepEqual(probes, ['c', 'c'])
  assert.equal((await app.enqueue('fetch')).job.queue, 'default')
})
