import assert from 'node:assert/strict'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { JobLoomOpsClient } from 'jobloom'
import { createFetchHandler, createReadOnlyHandler, JobLoom } from 'jobloom/worker'
import { replay } from '../dist/worker/governance.js'
import { eventually } from './conformance.mjs'
import { controls, governance, invalid, missing, setup, stale } from './governance-fixture.mjs'
import { fixtureClient } from './redis-fixture.mjs'
import { names } from './storage-fixture.mjs'

const base = 'https://example.test/mount', mount = '/mount'
const options = { mount, writes: true, authorize: () => true, publicLabels: ['remote_busy'] }
const request = (path, body) => new Request(base + '/api/v1/' + path, body === undefined ? undefined : {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: typeof body === 'string' ? body : JSON.stringify(body),
})
const client = serve => new JobLoomOpsClient(base, { fetch: (url, init) => serve(new Request(url, init)) })
const reviewed = '9007199254740993'
const stamp = ms => new Date(ms).toISOString()
const proof = ({ id, fencingToken }) => ({ id, fencing_token: fencingToken })

async function fail(f, input = {}, large = false) {
  const { store, peer, seed } = f
  const { job } = await store.enqueue({ jobType: 'fetch', ...input, payload: { test: 'PAYLOAD_SENTINEL' } })
  if (large) await seed(job.id, '9007199254740992')
  const [c] = await peer.claim({ ...controls, queue: job.queue })
  assert.equal(c.job.id, job.id)
  return peer.failOrRetry(c.owner, { code: 'remote_busy', message: 'PRIVATE_SENTINEL' })
}

// Only fixtures may seed tied instants. Adjust Redis' finish-order indexes
// alongside the authoritative row so paging executes the real recurring query.
async function finishAt(t, f, job, when) {
  if (job.finishedAt === when) return
  if (f.name === 'memory') f.rows.get(job.id).finishedAt = when
  if (f.name === 'postgres') {
    await f.pool.query('UPDATE ' + f.schema + '.suite_jobs SET finished_at=$1 WHERE id=$2', [stamp(when), job.id])
  }
  if (f.name === 'sqlite') {
    const { DatabaseSync } = await import('node:sqlite')
    const db = new DatabaseSync(f.path)
    try { db.prepare('UPDATE suite_jobs SET finished_at=? WHERE id=?').run(when, job.id) }
    finally { db.close() }
  }
  if (f.name === 'redis') {
    const raw = await fixtureClient(t, f.opts)
    const prefix = f.opts.keyPrefix + ':v1/'
    const row = JSON.parse(await raw.hGet(prefix + 'jobs', job.id))
    const part = value => value ? Buffer.byteLength(value) + ':' + value : '-'
    const member = ms => String(ms).padStart(14, '0') + job.id
    const tx = raw.multi()
    for (const q of [undefined, job.queue]) for (const type of [undefined, job.jobType]) {
      for (const code of [undefined, job.lastErrorCode]) {
        const key = prefix + 'dead:' + part(q) + part(type) + part(code)
        tx.zRem(key, member(row.finished_at))
        tx.zAdd(key, { score: 0, value: member(when) })
      }
    }
    tx.hSet(prefix + 'jobs', job.id, JSON.stringify({ ...row, finished_at: when }))
    await tx.exec()
  }
  assert.equal((await f.peer.getJob(job.id)).finishedAt, when)
}

governance('C49', async (t, f) => {
  const { store, peer } = f, app = new JobLoom({ backend: peer })
  const [a, b] = (await store.enqueueBatch(['DEDUP_SENTINEL_A', 'DEDUP_SENTINEL_B'].map(dedupKey =>
    ({ jobType: 'fetch', dedupKey })))).sort((l, r) => l.id < r.id ? -1 : 1)
  await f.seed(b.id, '9007199254740992')
  const claims = await store.claim({ ...controls, limit: 2 })
  assert.deepEqual(claims.map(c => c.job.id), [a.id, b.id])
  const [sameA, sameB] = await Promise.all(claims.map(c =>
    store.failOrRetry(c.owner, { code: 'remote_busy', message: 'PRIVATE_SENTINEL' })))
  const tied = Math.max(sameA.finishedAt, sameB.finishedAt)
  await finishAt(t, f, sameA, tied)
  await finishAt(t, f, sameB, tied)
  await f.at(tied + 1)
  const parent = await store.submitRun({ taskType: 'fetch', items: [{}] })
  const [c] = await store.claim(controls)
  const member = await store.failOrRetry(c.owner, { code: 'remote_busy', message: 'private' })
  assert.equal((await peer.getRun(parent.id)).failedItems, 1)
  await store.enqueue({ jobType: 'fetch' })
  const [privateClaim] = await peer.claim(controls)
  await peer.failOrRetry(privateClaim.owner, { code: 'private_code', message: 'PRIVATE_SENTINEL' })
  await fail(f, { queue: 'other' })
  await fail(f, { jobType: 'index' })
  await f.at(await store.now() + 1)
  const upper = await fail(f)
  const serve = createReadOnlyHandler(peer, () => app.health(), options)
  const ops = client(serve)
  const query = { queue: 'default', job_type: 'fetch', error_code: 'remote_busy',
    finished_from: stamp(tied), finished_before: stamp(upper.finishedAt), limit: 1 }
  const first = await ops.previewDeadJobs(query)
  assert.deepEqual(first.jobs, [{
    id: b.id, queue: 'default', job_type: 'fetch', finished_at: stamp(tied),
    fencing_token: reviewed, last_error_code: 'remote_busy',
  }])
  assert.ok(first.next_cursor)
  const next = await ops.previewDeadJobs({ ...query, cursor: first.next_cursor })
  assert.deepEqual(next.jobs.map(j => j.id), [a.id])
  assert.equal(next.next_cursor, undefined)
  const all = await ops.previewDeadJobs()
  assert.equal(all.jobs.length, 6)
  assert.ok(all.jobs.every(j => j.id !== member.id))
  assert.doesNotMatch(JSON.stringify(all),
    /private_code|SENTINEL|payload|result|last_error_message|dedup_key|run_id|locked_until|metadata/)
  for (const invalidQuery of [
    'error_code=private_code', 'limit=101', 'queue=one&queue=two', 'finished_from=bad',
    'finished_before=2026-02-30T00:00:00.000Z', 'resource_key=x', 'dedup_key=x',
    'finished_from=' + stamp(tied) + '&finished_before=' + stamp(tied),
    'finished_from=' + stamp(upper.finishedAt) + '&finished_before=' + stamp(tied),
  ]) {
    assert.equal((await serve(request('jobs/dead?' + invalidQuery))).status, 400)
  }
  assert.equal((await peer.listJobs({ status: 'dead' })).length, 7)
})

governance('C50', async (t, f, vector) => {
  const { store, peer } = f, app = new JobLoom({ backend: peer })
  let calls = 0
  app.registerJob('fetch', () => { calls++ })
  const ops = client(createFetchHandler(app, options))
  const gone = await fail(f)
  await finishAt(t, f, gone, gone.finishedAt - 10000)
  const changed = await fail(f), good = await fail(f, {}, true), taken = await fail(f, { dedupKey: 'shared' })
  const page = await ops.previewDeadJobs()
  assert.equal(page.jobs.length, 4)
  const targets = [changed, good, taken, gone].map(j => {
    const snapshot = page.jobs.find(row => row.id === j.id)
    assert.equal(snapshot.fencing_token, j.fencingToken)
    return proof(j)
  })
  await store.retryDeadJob(changed.id)
  const [again] = await store.claim(controls)
  assert.deepEqual([again.job.id, again.job.fencingToken], [changed.id, '2'])
  await store.failOrRetry(again.owner, { message: 'second' })
  const replacement = await store.enqueue({ jobType: 'fetch', dedupKey: 'shared' })
  assert.equal((await store.cleanup({ deadMs: 5000 })).jobs, 1)
  const start = performance.now()
  const { results } = await ops.replayDeadJobs({ targets, max_per_second: 10 })
  assert.ok(performance.now() - start >= 3 * vector.expected.min_start_gap_ms)
  assert.deepEqual(results.map(row => row.id), targets.map(row => row.id))
  assert.deepEqual(results.map(row => row.ok ? 'requeued' : row.error.code),
    vector.steps.at(-1).expect.outcomes)
  const saved = await store.getJob(good.id)
  assert.deepEqual([saved.status, saved.attempts, saved.fencingToken], ['pending', 0, reviewed])
  assert.equal((await store.getJob(changed.id)).fencingToken, '2')
  assert.equal((await store.getJob(changed.id)).status, 'dead')
  assert.equal((await store.getJob(taken.id)).status, 'dead')
  assert.equal((await store.getJob(replacement.job.id)).status, 'pending')
  assert.equal(calls, 0)
  const latest = (await ops.previewDeadJobs()).jobs.find(row => row.id === changed.id)
  const input = { targets: [{ id: latest.id, fencing_token: latest.fencing_token }] }
  const other = client(createFetchHandler(new JobLoom({ backend: store }), options))
  const concurrent = await Promise.all([ops.replayDeadJobs(input), other.replayDeadJobs(input)])
  assert.deepEqual(concurrent.map(r => r.results[0].ok).sort(), [false, true])
  assert.equal(concurrent.find(r => !r.results[0].ok).results[0].error.code, 'invalid_state_transition')
})

governance('C51', async (t, { store, peer }, vector) => {
  const dead = await fail({ store, peer })
  const app = new JobLoom({ backend: store })
  const grants = vector.initial_state.ops.grants
  const readOnly = createReadOnlyHandler(store, () => app.health(), options)
  const calls = ['pauseQueue', 'resumeQueue', 'pauseJobType', 'resumeJobType', 'listQueuePauses',
    'previewDeadJobs', 'replayDeadJobs', 'expireJobs'].map(verb => t.mock.method(store, verb))
  const count = () => calls.reduce((total, fn) => total + fn.mock.callCount(), 0)
  for (const step of vector.steps) {
    const handler = createFetchHandler(app, { ...options, authorize: (_req, permission) => grants[step.actor] === permission })
    const path = step.path.slice('/api/v1/'.length)
    const body = step.body && structuredClone(step.body)
    if (body?.targets) for (const target of body.targets) target.id = dead.id
    const before = count()
    const response = await handler(request(path, body))
    assert.equal(response.status, step.expect.status)
    if (step.expect.status !== 200) assert.equal(count(), before)
    else {
      const reply = await response.json()
      if ('paused' in step.expect) assert.equal(reply.paused, step.expect.paused)
      if ('expired' in step.expect) assert.equal(reply.expired, step.expect.expired)
      if ('count' in step.expect) assert.equal(reply.pauses.length, step.expect.count)
    }
    if (step.method === 'POST') {
      const n = count()
      assert.equal((await readOnly(request(path, body))).status, 403)
      assert.equal(count(), n)
    }
  }
  const writable = createFetchHandler(app, options)
  const before = count()
  for (const [path, body] of [
    ['queues/pause', '{"queue":"a","que\\u0075e":"b"}'],
    ['queues/resume', { queue: 'x', job_type: null }], ['queues/pause', { queue: 'x', job_type: '' }],
    ['queues/pause?queue=x', { queue: 'x' }], ['queues/pause', { queue: 'x', dedup_key: 'private' }],
    ['queues/pause', { queue: 'x'.repeat(65536) }], ['maintenance/expire', { limit: null }],
    ['maintenance/expire', { workers_ms: 1 }], ['jobs/replay', { targets: [proof(dead)], max_per_second: null }],
    ['jobs/replay', { targets: [proof(dead)], max_per_second: 101 }],
    ['jobs/replay', { targets: [proof(dead), { id: 'other', fencing_token: '01' }] }],
    ['jobs/replay', { targets: [{ ...proof(dead), job_type: 'fetch' }] }],
    ['jobs/replay', '{"targets":[{"id":"a","id":"b","fencing_token":"1"}]}'],
  ]) assert.equal((await writable(request(path, body))).status, 400)
  assert.equal(count(), before)
  assert.deepEqual(await peer.listQueuePauses(), [])
  const saved = await peer.getJob(dead.id)
  assert.deepEqual([saved.status, saved.fencingToken], ['dead', '1'])
})

governance('C52', async (_t, f) => {
  const { store, peer, at, controlled } = f
  const scheduler = await store.tryAcquire('scheduler', 'scheduler', 30000)
  const scale = controlled ? 1 : 25, window = 20 * scale
  const old = await store.tryAcquire('maintenance', 'a', 30 * scale)
  const start = old.expiresAt - 30 * scale
  const upsert = (id, ttl) => peer.upsertWorker({ workerId: id, ttlMs: ttl * scale })
  await upsert('graceful', 100)
  const vanished = await upsert('vanished', 10)
  await upsert('replaced', 5)
  if (controlled) await at(start + 1)
  await peer.deregisterWorker('graceful')
  await at(start + (controlled ? 20 : 16) * scale)
  assert.equal((await store.cleanup({}, old)).workers, 0)
  assert.equal((await store.cleanup({ workersMs: window }, old)).workers, 0)
  await at(start + 29 * scale)
  const earlier = (await store.listWorkers({ status: 'offline' })).find(w => w.workerId === 'replaced')
  assert.ok(earlier)
  await at(old.expiresAt)
  const current = await peer.tryAcquire('maintenance', 'b', 20000)
  assert.ok(BigInt(current.generation) > BigInt(old.generation))
  const live = await peer.upsertWorker({
    workerId: 'replaced', queues: ['bulk'], jobTypes: ['fetch'], concurrency: 2, metadata: { lang: 'en' }, ttlMs: 30000,
  })
  assert.equal(live.startedAt, earlier.startedAt)
  assert.ok(live.expiresAt > earlier.expiresAt)
  const plan = { workersMs: window, limit: 1 }
  await assert.rejects(store.cleanup(plan, { ...old, lost: new AbortController().signal }), stale)
  await assert.rejects(store.cleanup(plan, scheduler), stale)
  await assert.rejects(store.cleanup(plan), stale)
  // A durable registration may commit well after the maintenance lease
  // started. Its own expiry, not the old lease, anchors the retention window.
  await at(Math.max(start + 33 * scale, vanished.expiresAt + window))
  for (const n of [1, 1, 0]) assert.equal((await peer.cleanup(plan, current)).workers, n)
  await assert.rejects(peer.heartbeatWorker({ workerId: 'vanished' }), missing)
  const heartbeat = patch => store.heartbeatWorker({ workerId: 'replaced', ttlMs: 30000, ...patch })
  const retained = await heartbeat()
  assert.deepEqual([retained.queues, retained.jobTypes, retained.concurrency, retained.metadata],
    [['bulk'], ['fetch'], 2, { lang: 'en' }])
  const cleared = await heartbeat({ queues: [], jobTypes: [], metadata: null })
  assert.deepEqual([cleared.queues, cleared.jobTypes, cleared.concurrency, cleared.metadata ?? null], [[], [], 2, null])
  for (const bad of [{ workerId: '' }, { queues: null }, { jobTypes: [''] }, { concurrency: 0 }, { ttlMs: 0 }]) {
    await assert.rejects(heartbeat(bad), invalid)
  }
  const race = await upsert('race', 1)
  await at(race.expiresAt + window)
  await Promise.all([peer.cleanup(plan, current), store.upsertWorker({ workerId: 'race', ttlMs: 30000 })])
  assert.deepEqual((await peer.listWorkers({ status: 'online' })).map(w => w.workerId), ['race', 'replaced'])
  assert.deepEqual(await peer.listWorkers({ status: 'offline' }), [])
  assert.equal((await store.renew(scheduler, 30000)).generation, scheduler.generation)
  assert.equal(await peer.release(current), true)
  assert.equal(await store.release(scheduler), true)
  if (f.opts) {
    const client = await fixtureClient(_t, f.opts)
    for (const index of ['workers:expiry', 'workers:ids']) {
      assert.equal(await client.zCard(f.opts.keyPrefix + ':v1/' + index), 2)
    }
  }
})

for (const name of names) {
  test(name + ' C52 automatic maintenance is single-flight, opt-in and independent from expiry', async t => {
    const { store, peer } = await setup(t, name, true)
    await store.upsertWorker({ workerId: 'offline', status: 'offline' })
    const worker = new JobLoom({ backend: peer, schedulerOnly: true, rescueIntervalMs: 10 })
    const running = worker.start()
    await sleep(50)
    await worker.stop()
    await running
    assert.ok((await store.listWorkers()).find(w => w.workerId === 'offline'))
    let active = 0, high = 0, passes = 0
    const clean = store.cleanup.bind(store)
    t.mock.method(store, 'cleanup', async (policy, proof) => {
      high = Math.max(high, ++active)
      passes++
      try {
        assert.equal(proof.lockName, 'maintenance')
        await sleep(35)
        return await clean(policy, proof)
      } finally { active-- }
    })
    const maintenance = { intervalMs: 25, policy: { workersMs: 1, limit: 1 } }
    const app = new JobLoom({ backend: store, maintenance, schedulerOnly: true })
    const loop = app.start()
    try {
      await eventually(async () => !(await peer.listWorkers()).some(w => w.workerId === 'offline'), 'worker retained')
      assert.equal(await peer.tryAcquire('maintenance', 'second', 1000), undefined)
      await eventually(() => passes >= 2, 'missing next bounded cleanup')
      assert.equal(high, 1)
    } finally { await app.stop(); await loop }
    const term = await peer.tryAcquire('maintenance', 'second', 1000)
    assert.ok(term)
    await peer.release(term)
  })
}

test('replay snapshots its proof list, spaces starts monotonically and stops on cancellation', async () => {
  const signal = new AbortController(), starts = []
  const targets = ['a', 'b', 'c', 'd'].map(id => ({ id, fencingToken: '1' }))
  const seen = []
  const pending = replay({ targets, maxPerSecond: 10, signal: signal.signal }, async target => {
    starts.push(performance.now())
    seen.push(target.id)
    if (target.id === 'a') await sleep(160)
    if (target.id === 'c') signal.abort()
  })
  targets[1].id = 'replacement'
  await assert.rejects(pending, { name: 'AbortError' })
  assert.deepEqual(seen, ['a', 'b', 'c'])
  assert.ok(starts[1] - starts[0] >= 150 && starts[2] - starts[1] >= 100)
})

test('older Ops endpoints and failed replies cannot trigger legacy writes or cross-authority replay', async () => {
  const paths = []
  const ops = new JobLoomOpsClient(base, { fetch: async url => {
    paths.push(new URL(url).pathname)
    return Response.json({ code: 'not_found', message: 'unknown route' }, { status: 404 })
  } })
  await assert.rejects(ops.previewDeadJobs(), missing)
  await assert.rejects(ops.replayDeadJobs({ targets: [{ id: 'j', fencing_token: reviewed }] }), missing)
  assert.deepEqual(paths, ['/mount/api/v1/jobs/dead', '/mount/api/v1/jobs/replay'])
  for (const token of [1, '01', '9223372036854775808']) {
    assert.throws(() => ops.replayDeadJobs({ targets: [{ id: 'j', fencing_token: token }] }), TypeError)
  }
  assert.equal(paths.length, 2)
  const malformed = client(async () => Response.json({ results: [] }))
  await assert.rejects(malformed.replayDeadJobs({ targets: [{ id: 'j', fencing_token: reviewed }] }),
    { code: 'outcome_unknown' })
  const unsafe = client(async () => Response.json({ results: [
    { id: 'j', ok: false, error: { code: 'outcome_unknown', message: 'PRIVATE_SENTINEL' } },
  ] }))
  const redacted = await unsafe.replayDeadJobs({ targets: [{ id: 'j', fencing_token: reviewed }] })
  assert.doesNotMatch(JSON.stringify(redacted), /PRIVATE_SENTINEL/)
  assert.equal(redacted.results[0].error.code, 'outcome_unknown')
})
