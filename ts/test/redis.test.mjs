import assert from 'node:assert/strict'
import test from 'node:test'
import { createFetchHandler, JobLoom, PermanentFailure, RetryAfter, scheduleOwner } from 'jobloom/worker'
import { RedisBackend } from 'jobloom/redis'
import * as wire from '../dist/redis/wire.js'
import { eventually, runConformance } from './conformance.mjs'
import { config, inspect, open, redisEnabled, redisFixture } from './redis-fixture.mjs'
import { proxy } from './redis-proxy.mjs'

const unavailable = { code: 'backend_unavailable' }
const fallback = 'fallback_memory'
const disposable = { jobType: 'fetch', disposable: true }
const connected = (b, online) => eventually(() => b.scheduleAvailable === online, 'probe did not observe link change', 8000)

async function claim(store, workerId = 'worker') {
  const rows = await store.claim({ workerId })
  assert.equal(rows.length, 1)
  return rows[0]
}

test('Redis rejects unsafe config before any connection and never echoes an endpoint', async () => {
  const url = 'redis://example.invalid'
  for (const invalid of [
    { url: 'invalid-endpoint' }, { url: 'https://example.invalid' }, { url: url + '?protocol=3' },
    { url, keyPrefix: 'invalid/path' }, { url, keyPrefix: 'q'.repeat(129) },
    { url, fallback: 'implicit' }, { url, readOnly: true, fallback }, { url, historyLimit: 0 },
    { url, attemptLimit: 1001 },
  ]) {
    await assert.rejects(RedisBackend.open(invalid), error =>
      error.code === 'invalid_argument' && !String(error).includes(invalid.url))
  }
})

test('Redis config documents and optional text preserve wire errors', () => {
  const base = { scope_type: 'queue', scope_id: 'bulk', namespace: 'crawler', revision: 1, updated_at: 0 }
  for (const [decode, key, textKey, field, text] of [
    [wire.configEntry, 'config_json', 'updated_by', 'config', 'updatedBy'],
    [wire.configSchema, 'schema_json', 'description', 'schema', 'description'],
  ]) {
    const doc = { props: [false, null] }
    for (const value of [doc, JSON.stringify(doc)]) {
      const row = { ...base, [key]: value }
      assert.deepEqual(decode(row)[field], doc)
      assert.equal(decode({ ...row, [textKey]: null })[text], undefined)
      assert.equal(decode({ ...row, [textKey]: 'ok' })[text], 'ok')
      assert.throws(() => decode({ ...row, [textKey]: false }), { code: 'internal_error' })
      assert.throws(() => decode({ ...row, [textKey]: '' }), { code: 'invalid_argument' })
    }
    for (const value of [null, 0, '[]', 'null']) {
      assert.throws(() => decode({ ...base, [key]: value }), { code: 'internal_error' })
    }
    assert.throws(() => decode({ ...base, [key]: '{' }), SyntaxError)
  }
})

test('Redis requires positive attempt ordinals and leader generations', () => {
  const invalid = { code: 'invalid_argument' }
  const row = { id: 'a', job_id: 'j', worker_id: 'w', status: 'running', started_at: 0, attempt_no: '1', fencing_token: '1' }
  assert.throws(() => wire.attempt({ ...row, attempt_no: '0' }), invalid)
  assert.throws(() => wire.attempt({ ...row, fencing_token: '0' }), invalid)
  assert.throws(() => wire.guard({ lock_name: 'lock', holder_id: 'w', generation: '0', expires_at: 100 }), invalid)
})

if (redisEnabled) {
  runConformance('redis', redisFixture)

  test('redis lost cleanup reply reports uncertainty, never replays, and does not clean local fallback', async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg, false)
    const a = await open(t, { ...options, fallback }), b = await open(t, cfg)
    const { job: local } = await a.enqueue(disposable)
    await a.cancelJob(local.id)
    const first = await b.enqueue({ jobType: 'remote' })
    const second = await b.enqueue({ jobType: 'remote' })
    await b.cancelJob(first.job.id)
    await b.cancelJob(second.job.id)
    link.setOnline(true)
    await connected(a, true)
    link.dropCleanup = true
    await assert.rejects(a.cleanup({ jobsMs: 1, limit: 1 }), { code: 'outcome_unknown' })
    await connected(a, true)
    assert.equal(link.cleanups, 1)
    assert.equal((await b.listJobs()).length, 1)
    assert.equal((await a.getJob(local.id)).status, 'cancelled')
    assert.deepEqual(await a.cleanup({ jobsMs: 1 }), { jobs: 1, runs: 0, scheduleRuns: 0, workers: 0 })
    assert.deepEqual(await b.queueStats(), [])
    assert.equal((await a.getJob(local.id)).status, 'cancelled')
  })

  test('redis C16 explicit disposable fallback; default fail-closed and safe health', async t => {
    const { options } = await proxy(t, config(), false)
    await assert.rejects(RedisBackend.open(options), unavailable)
    const local = await open(t, { ...options, fallback })
    const app = new JobLoom({ backend: local })
    const handler = createFetchHandler(app, { mount: '/ops' })
    const response = await handler(new Request('https://example.test/ops/api/v1/health'))
    assert.equal(response.status, 200)
    const body = await response.json()
    assert.equal(body.backend_mode, 'redis_memory_fallback')
    assert.equal(body.degraded, true)
    assert.equal(local.scheduleAvailable, false)
    assert.doesNotMatch(JSON.stringify(body), /:\/\/|ECONN|socket|password/i)
    await assert.rejects(local.enqueue({ jobType: 'durable' }), unavailable)
    await assert.rejects(local.enqueue({ ...disposable, submissionId: 'receipt' }), unavailable)
    await assert.rejects(local.enqueueBatch([disposable]), unavailable)
    await assert.rejects(local.submitRun({ taskType: 'fetch', items: [{}] }), unavailable)
    await assert.rejects(local.tryAcquire('scheduler', 'a', 1000), unavailable)
    await assert.rejects(local.claimScheduleRun({ scheduleId: 's', triggerSource: 'manual', instanceId: 'a' }), unavailable)
    await assert.rejects(local.cacheGet('v1:key'), unavailable)
    await assert.rejects(local.getJob('remote'), unavailable)
    await assert.rejects(local.cancelJob('remote'), unavailable)
    await assert.rejects(local.retryDeadJob('remote'), unavailable)
    assert.equal(local.localBacklog, 0)
    const admitted = await local.enqueue(disposable)
    const c = await claim(local)
    assert.equal(admitted.job.id, c.job.id)
    assert.equal(local.jobCache(c.job.id), null)
    assert.ok(Number.isSafeInteger(await local.jobNow(c.job.id)))
    await local.complete(c.owner)
    await assert.rejects(local.cleanup({ jobsMs: 1 }), unavailable)
    assert.equal(local.localBacklog, 0)
    assert.equal((await local.getJob(c.job.id)).status, 'completed')
    assert.equal((await local.queueStats())[0].completed, 1)
    assert.equal(app.health().degraded, true)
  })

  test('redis C24 disconnected leader cannot renew, release or consume a successor occurrence', { timeout: 13000 }, async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg)
    const a = await open(t, options), b = await open(t, cfg)
    const due = await b.now() + 2000
    const s = await a.upsertSchedule({ id: 's', mode: 'leader', intervalSeconds: 10 }, due)
    const old = await a.tryAcquire('scheduler', 'a', 1000)
    assert.ok(old)
    link.setOnline(false)
    await connected(a, false)
    await eventually(() => old.lost.aborted, 'old leader never reported loss')
    assert.equal(await b.tryAcquire('scheduler', 'b', 5000), undefined)
    await eventually(async () => await b.now() >= old.expiresAt + 100, 'initial term did not expire')
    const current = await b.tryAcquire('scheduler', 'b', 5000)
    assert.ok(BigInt(current.generation) > BigInt(old.generation))
    link.setOnline(true)
    await connected(a, true)
    assert.equal(await a.renew(old, 5000), undefined)
    assert.equal(await a.release(old), false)
    await eventually(async () => await b.now() >= due, 'tick not due')
    const req = { scheduleId: s.id, expectedRevision: s.revision, scheduledFor: due, nextRunAt: due + 10000, triggerSource: 'schedule' }
    await assert.rejects(a.claimScheduleRun({ ...req, instanceId: 'a', leader: old }), { code: 'fencing_mismatch' })
    const stale = { ...old, lost: new AbortController().signal }
    await assert.rejects(a.claimScheduleRun({ ...req, instanceId: 'a', leader: stale }), { code: 'fencing_mismatch' })
    const accepted = await b.claimScheduleRun({ ...req, instanceId: 'b', leader: current })
    const rows = await a.listScheduleRuns('s')
    assert.deepEqual(rows.map(r => [r.id, r.instanceId, r.scheduledFor]), [[accepted.id, 'b', due]])
    assert.equal(current.lost.aborted, false)
    assert.equal(await b.release(current), true)
  })

  test('redis C25 lost admission reply is ambiguous, never a transport or Memory replay', async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg)
    const a = await open(t, { ...options, fallback }), b = await open(t, cfg)
    const request = { ...disposable, submissionId: 'receipt' }
    link.dropAdmission = true
    await assert.rejects(a.enqueue(request), { code: 'outcome_unknown' })
    assert.equal(link.admissions, 1)
    assert.equal(a.localBacklog, 0)
    const first = await claim(b)
    await b.complete(first.owner)
    await connected(a, true)
    assert.equal(link.admissions, 1)
    assert.equal((await a.listJobs()).length, 1)
    const receipt = await a.enqueue(request)
    assert.equal(receipt.deduplicated, true)
    assert.equal(receipt.job.id, first.job.id)
    assert.equal(receipt.job.status, 'completed')
    assert.equal(receipt.job.attempts, 1)
    assert.deepEqual((await b.listAttempts(first.job.id)).map(row => row.id), [first.attempt.id])
    assert.equal(link.admissions, 2)
    // Absence of a receipt never authorizes a local retry of a sent command.
    link.dropAdmission = true
    await assert.rejects(a.enqueue(disposable), { code: 'outcome_unknown' })
    await connected(a, true)
    assert.equal(a.localBacklog, 0)
    assert.equal(link.admissions, 3)
    assert.equal((await b.listJobs({ status: 'pending' })).length, 1)
  })

  test('redis C26 cutback drains delayed, waiting, running and retry jobs without migration', { timeout: 14000 }, async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg, false)
    const a = await open(t, { ...options, fallback }), b = await open(t, cfg)
    const retry = (await a.enqueue({ ...disposable, priority: 100 })).job
    const live = (await a.enqueue({ ...disposable, priority: 10 })).job
    const waiting = (await a.enqueue(disposable)).job
    const retryAt = Date.now() + 2000
    const delayed = (await a.enqueue({ ...disposable, runAt: retryAt + 400 })).job
    const one = await claim(a)
    assert.equal(one.job.id, retry.id)
    await a.failOrRetry(one.owner, { message: 'defer', retryAt })
    const two = await claim(a)
    assert.equal(two.job.id, live.id)
    assert.equal(a.localBacklog, 4)
    link.setOnline(true)
    await connected(a, true)
    const fresh = await a.enqueue({ ...disposable, priority: 100 })
    const remote = await claim(b)
    assert.equal(remote.job.id, fresh.job.id)
    assert.deepEqual(await b.claim({ workerId: 'other', limit: 10 }), [])
    assert.equal(a.localBacklog, 4)
    assert.equal(a.mode, 'redis_memory_fallback')
    assert.equal(a.degraded, true)
    assert.equal(a.jobCache(live.id), null)
    assert.ok(a.jobCache(fresh.job.id))
    await a.heartbeat(two.owner, 30000, 'local')
    await a.complete(two.owner)
    const queued = await claim(a)
    assert.equal(queued.job.id, waiting.id)
    await a.complete(queued.owner)

    // Flapping connectivity must not drop the two remaining local jobs, or
    // route a remote lease into a process-local delegate.
    link.setOnline(false)
    await connected(a, false)
    await assert.rejects(a.complete(remote.owner), unavailable)
    await assert.rejects(a.getJob(remote.job.id), unavailable)
    assert.equal((await a.getJob(delayed.id)).id, delayed.id)
    assert.ok(Number.isSafeInteger(await a.jobNow(retry.id)))
    assert.equal(a.localBacklog, 2)
    link.setOnline(true)
    await connected(a, true)
    assert.equal(a.mode, 'redis_memory_fallback')
    assert.equal((await b.getJob(remote.job.id)).status, 'running')
    await b.complete(remote.owner)
    for (const expected of [retry, delayed]) {
      await eventually(async () => {
        const claims = await a.claim({ workerId: 'local' })
        if (!claims.length) return false
        assert.equal(claims[0].job.id, expected.id)
        await a.complete(claims[0].owner)
        return true
      }, 'local lease stranded after cutback')
    }
    assert.equal(a.localBacklog, 0)
    assert.equal(a.degraded, false)
    assert.equal(a.mode, 'redis')
    assert.equal((await a.queueStats())[0].completed, 5)
    assert.equal((await b.queueStats())[0].completed, 1)
    assert.equal((await a.listAttempts(live.id))[0].phase, 'local')
    const ids = new Set()
    let before
    for (;;) {
      const page = await a.listJobs({ limit: 2, before })
      if (!page.length) break
      assert.ok(page.length <= 2)
      for (const job of page) {
        assert.equal(ids.has(job.id), false)
        ids.add(job.id)
        if (before) assert.ok(job.createdAt < before.ms || (job.createdAt === before.ms && job.id < before.id))
        before = { ms: job.createdAt, id: job.id }
      }
    }
    assert.equal(ids.size, 5)
    assert.deepEqual((await b.listJobs()).map(j => j.id), [remote.job.id])
  })

  test('redis reconnected scheduling and lease rescue do not wait for a delayed local job', async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg)
    const a = await open(t, { ...options, fallback }), b = await open(t, cfg)
    const app = new JobLoom({ backend: a, schedulerOnly: true, schedulerIntervalMs: 25, rescueIntervalMs: 25 })
    const due = await b.now()
    const def = { id: 'refresh', intervalSeconds: 3600 }
    await b.upsertSchedule(def, due)
    await app.registerSchedule(def, () => 'ok')
    link.setOnline(false)
    await connected(a, false)
    await assert.rejects(app.triggerScheduleNow(def.id), unavailable)
    const local = await a.enqueue({ ...disposable, runAt: due + 86400000 })
    const stale = await b.claimScheduleRun({
      scheduleId: def.id, instanceId: 'crashed', triggerSource: 'manual', leaseMs: 100,
    })
    link.setOnline(true)
    await connected(a, true)
    assert.equal(app.health().degraded, true)
    const loop = app.start()
    try {
      await eventually(async () => {
        const rows = await b.listScheduleRuns(def.id)
        return rows.length === 2 && rows.some(r => r.id === stale.id && r.status === 'failed') &&
          rows.some(r => r.scheduledFor === due && r.status === 'completed')
      }, 'automatic tick blocked behind unrelated local work')
    } finally {
      await app.stop()
      await loop
    }
    assert.equal((await app.triggerScheduleNow(def.id)).status, 'completed')
    assert.equal((await b.listScheduleRuns(def.id)).length, 3)
    const remote = await b.enqueue({ jobType: 'fetch' })
    const c = await claim(a)
    assert.equal(c.job.id, remote.job.id)
    await a.complete(c.owner)
    assert.equal(a.localBacklog, 1)
    assert.equal(app.health().degraded, true)
    await assert.rejects(b.getJob(local.job.id), { code: 'not_found' })
    await a.cancelJob(local.job.id)
    assert.equal(app.health().degraded, false)
  })

  test('redis offline retry, cache isolation, DLQ replay, local rescue and retained history', async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg, false)
    const a = await open(t, { ...options, fallback }), b = await open(t, cfg)
    await b.cacheSet('v1:item', { source: 'remote' })
    const app = new JobLoom({ backend: a })
    let calls = 0
    app.registerJob('fetch', () => {
      calls++
      if (calls === 1) throw new RetryAfter(0)
      if (calls === 2) throw new PermanentFailure()
      return { source: 'local' }
    }, { cache: { ttlMs: 60000, coalesce: true } })
    const enqueue = () => app.enqueue('fetch', {}, { disposable: true, cacheKey: 'v1:item', dedupKey: 'one' })
    const [one, two] = await Promise.all([enqueue(), enqueue()])
    const id = one.job.id
    assert.equal(two.job.id, id)
    assert.equal(a.localBacklog, 1)
    assert.equal(await app.runOnce({ limit: 2 }), 2)
    assert.equal((await a.getJob(id)).status, 'dead')
    assert.equal(a.localBacklog, 0)
    link.setOnline(true)
    await connected(a, true)
    assert.equal(a.mode, 'redis')
    await a.retryDeadJob(id)
    assert.equal(a.mode, 'redis_memory_fallback')
    const [crash] = await a.claim({ workerId: 'old', leaseMs: 25 })
    assert.equal(crash.job.id, id)
    await eventually(async () => (await a.rescueExpiredLeases())[0] === id, 'local replay stranded after cutback')
    assert.equal(a.localBacklog, 1)
    await assert.rejects(a.complete(crash.owner), { code: 'fencing_mismatch' })
    assert.equal(await app.runOnce(), 1)
    assert.equal(calls, 3)
    assert.deepEqual((await a.getJob(id)).result, { source: 'local' })
    assert.equal((await a.listAttempts(id)).length, 4)
    assert.equal(a.localBacklog, 0)
    assert.equal(a.mode, 'redis')
    assert.deepEqual(await b.cacheGet('v1:item'), { source: 'remote' })
    assert.deepEqual(await b.listJobs(), [])
  })

  test('redis read-only reader uses EVAL_RO, no version initialization, and treats cached null as data', async t => {
    const cfg = config(), { link, options } = await proxy(t, cfg)
    const raw = await inspect(t, cfg)
    const reader = await open(t, { ...options, readOnly: true })
    assert.equal(reader.scheduleAvailable, false)
    assert.deepEqual(await reader.listJobs(), [])
    const forbidden = { code: 'forbidden' }
    await assert.rejects(reader.enqueue(disposable), forbidden)
    await assert.rejects(reader.tryAcquire('scheduler', 'reader', 1000), forbidden)
    await assert.rejects(reader.cacheSet('blocked', 1), forbidden)
    await assert.rejects(reader.rescueExpiredLeases(), forbidden)
    await assert.rejects(reader.rescueScheduleLeases(), forbidden)
    await assert.rejects(reader.cleanup({ jobsMs: 1 }), forbidden)
    assert.equal(await raw('EXISTS', 'version'), 0)
    const writer = await open(t, cfg)
    const out = await writer.enqueue({ jobType: 'fetch' })
    await assert.rejects(reader.cancelJob(out.job.id), forbidden)
    assert.equal((await reader.getJob(out.job.id)).status, 'pending')
    await writer.cacheSet('stable', null)
    assert.equal(await reader.cacheGet('stable'), null)
    assert.equal(await reader.cacheGet('missing'), undefined)
    const expiry = await writer.now() + 200
    await writer.cacheSet('short', { cached: true }, expiry)
    assert.deepEqual(await reader.cacheGet('short'), { cached: true })
    await eventually(async () => await writer.now() >= expiry, 'deadline not reached')
    assert.equal(await reader.cacheGet('short'), undefined)
    assert.equal(link.readScript, true)
    assert.equal(link.writeScript, false)
  })

  test('redis rejects a future layout even with explicit opt-in fallback', async t => {
    const cfg = config()
    const raw = await inspect(t, cfg)
    assert.equal(await raw('SET', 'version', 'future', 'NX', 'EX', '30'), 'OK')
    await assert.rejects(RedisBackend.open({ ...cfg, fallback }), { code: 'invalid_state_transition' })
    await assert.rejects(RedisBackend.open({ ...cfg, readOnly: true }), { code: 'invalid_state_transition' })
    assert.equal(await raw('GET', 'version'), 'future')
  })

  test('redis precise large ordinals, business JSON, live leader expiry and HTTP projection', async t => {
    const cfg = config()
    const a = await open(t, cfg), b = await open(t, cfg)
    const raw = await inspect(t, cfg)
    const payload = { title: '音楽', items: [null, true, 2], id: '9007199254740993', created_at: 'private', empty: [] }
    const first = await a.enqueue({ jobType: 'fetch', payload, traceParent: 'trace' })
    const id = first.job.id
    const fixture = JSON.parse(await raw('HGET', 'jobs', id))
    await raw('HSET', 'jobs', id, JSON.stringify({ ...fixture, fencing_token: '01' }))
    await assert.rejects(a.getJob(id), { code: 'internal_error' })
    fixture.fencing_token = '9007199254740992'
    await raw('HSET', 'jobs', id, JSON.stringify(fixture))
    const c = await claim(b)
    assert.deepEqual(c.job.payload, payload)
    assert.equal(c.job.traceParent, 'trace')
    assert.equal(c.job.fencingToken, '9007199254740993')
    assert.equal(c.attempt.attemptNo, '9007199254740993')
    await assert.rejects(a.complete({ ...c.owner, fencingToken: '01' }), { code: 'invalid_argument' })
    await assert.rejects(a.complete({ ...c.owner, fencingToken: '9007199254740992' }), { code: 'fencing_mismatch' })
    await b.complete(c.owner, payload)
    assert.deepEqual((await a.getJob(id)).result, payload)
    const api = createFetchHandler(new JobLoom({ backend: a }))
    const response = await api(new Request('https://example.test/api/v1/jobs/' + id + '/attempts'))
    const [row] = (await response.json()).attempts
    assert.equal(row.fencing_token, '9007199254740993')
    assert.equal(row.attempt_no, row.fencing_token)
    assert.equal(row.result_json, undefined)
    await raw('HSET', 'generations', 'scheduler', '9007199254740992')
    const old = await a.tryAcquire('scheduler', 'same', 500)
    assert.equal(old.generation, '9007199254740993')
    const renewed = await a.renew(old, 250)
    assert.equal(renewed.lost, old.lost)
    assert.equal(renewed.generation, old.generation)
    await eventually(() => renewed.lost.aborted, 'leader loss timer did not fire')
    await eventually(async () => await b.now() > renewed.expiresAt, 'Redis deadline not reached')
    const current = await b.tryAcquire('scheduler', 'same', 1000)
    assert.equal(current.generation, '9007199254740994')
    assert.equal(await a.release(old), false)
    assert.equal(await b.release(current), true)
  })

  test('redis bounded promotion, strict admission, receipt collision and live history cap', async t => {
    const a = await open(t, { ...config(), historyLimit: 1 })
    const original = { jobType: 'other', dedupKey: 'one', submissionId: 'first' }
    const [one, two] = await Promise.all([a.enqueue(original), a.enqueue(original)])
    assert.equal(one.job.id, two.job.id)
    assert.notEqual(one.deduplicated, two.deduplicated)
    await assert.rejects(a.enqueue({ ...original, submissionId: 'another' }), { code: 'already_exists' })
    await assert.rejects(a.enqueueBatch([{ jobType: 'fetch' }, original]), { code: 'already_exists' })
    await assert.rejects(a.enqueueBatch(Array(1025).fill(original)), { code: 'invalid_argument' })
    assert.equal((await a.listJobs()).length, 1)
    const due = await a.now() + 500
    const items = Array.from({ length: 512 }, () => ({ jobType: 'fetch', runAt: due }))
    items.push({ jobType: 'fetch', priority: 100, runAt: due + 1 })
    const jobs = await a.enqueueBatch(items)
    await eventually(async () => await a.now() > due, 'promotion deadline not reached')
    const [urgent] = await a.claim({ workerId: 'worker', acceptedJobTypes: ['fetch'] })
    assert.equal(urgent.job.id, jobs[512].id)
    assert.equal((await a.queueStats())[0].pending, 513)
    await a.upsertSchedule({ id: 's', intervalSeconds: 60, allowConcurrent: true })
    const manual = () => a.claimScheduleRun({ scheduleId: 's', instanceId: 'a', triggerSource: 'manual' })
    const live = await manual()
    for (let n = 0; n < 3; n++) {
      const run = await manual()
      await a.finishScheduleRun(scheduleOwner(run), { status: 'completed' })
    }
    const history = await a.listScheduleRuns('s')
    assert.equal(history.length, 2)
    assert.equal(history.find(r => r.status === 'running').id, live.id)
    await a.heartbeatScheduleRun(scheduleOwner(live), 30000)
    await a.finishScheduleRun(scheduleOwner(live), { status: 'completed' })
    assert.equal((await a.listScheduleRuns('s')).length, 1)
  })
}
