import assert from 'node:assert/strict'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import {
  JobLoom, JobLoomError, MemoryBackend, nextAfter, PermanentError, PermanentFailure,
  RetryAfter, RetryAfterError, scheduleOwner, setPhase,
} from 'jobloom/worker'
import { eventually } from './conformance.mjs'

function deferred() {
  let resolve
  const promise = new Promise(done => { resolve = done })
  return { promise, resolve }
}

test('private snapshots, atomic receipts, active keys and input validation', async () => {
  const b = new MemoryBackend()
  const payload = { nested: [1, null, { a: 'original' }] }
  const input = { jobType: 'fetch', payload, submissionId: 's', dedupKey: 'v', traceParent: 'trace' }
  const [a, duplicate] = await Promise.all([b.enqueue(input), b.enqueue(input)])
  assert.equal(a.job.id, duplicate.job.id)
  assert.equal(a.deduplicated, false)
  assert.equal(duplicate.deduplicated, true)
  payload.nested[2].a = 'changed'
  duplicate.job.payload.nested.length = 0
  assert.equal((await b.getJob(a.job.id)).payload.nested[2].a, 'original')
  await assert.rejects(b.enqueue({ ...input, submissionId: 'other' }), { code: 'already_exists' })
  await assert.rejects(b.enqueueBatch([{ jobType: 'fine' }, input]), { code: 'already_exists' })
  const cycle = {}
  cycle.loop = cycle
  let executed = false
  for (const invalid of [cycle, { get private() { executed = true } }, { toJSON() { executed = true } },
    Infinity, NaN, 1n, new Map(), new Date(), [undefined], Array(2), { c: Symbol() }]) {
    await assert.rejects(b.enqueueBatch([{ jobType: 'fine' }, { jobType: 'no', payload: invalid }]), { code: 'invalid_argument' })
  }
  assert.equal(executed, false)
  assert.equal((await b.listJobs()).length, 1)
  const [first] = await b.claim({ workerId: 'a' })
  assert.equal(first.job.traceParent, 'trace')
  first.job.payload.nested.length = 0
  const result = { count: 1 }
  const done = await b.complete(first.owner, result)
  result.count = 2
  done.result.count = 3
  const replay = await b.enqueue(input)
  assert.equal(replay.job.status, 'completed')
  assert.equal(replay.job.id, first.job.id)
  assert.deepEqual(replay.job.result, { count: 1 })
  assert.equal(replay.job.payload.nested.length, 3)
  assert.notEqual((await b.enqueue({ ...input, submissionId: 'other' })).job.id, first.job.id)
  await assert.rejects(b.enqueueBatch([
    { jobType: 'x', submissionId: 'dup' }, { jobType: 'y', submissionId: 'dup' },
  ]), { code: 'already_exists' })
  assert.equal((await b.listJobs()).length, 2)
})

test('indexed queue order survives cancellations, priority bumps, type filtering and backward clock steps', async () => {
  let now = 10000
  const b = new MemoryBackend({ clock: () => now })
  const jobs = await b.enqueueBatch(Array.from({ length: 1200 }, (_, i) => ({
    jobType: i % 11 ? 'fetch' : 'unrelated', priority: (i * 17) % 29 - 14,
    runAt: now - 20 + (i * 13) % 50, dedupKey: String(i),
  })))
  for (let i = 0; i < jobs.length; i += 7) await b.cancelJob(jobs[i].id)
  for (let i = 1; i < jobs.length; i += 9) {
    if (i % 7 === 0) continue
    const out = await b.enqueue({ jobType: 'fetch', priority: 100, dedupKey: String(i) })
    assert.equal(out.priorityBumped, true)
  }
  const all = []
  let before
  for (;;) {
    const rows = await b.listJobs({ status: 'pending', jobType: 'fetch', limit: 200, before })
    all.push(...rows)
    if (rows.length < 200) break
    before = { ms: rows.at(-1).createdAt, id: rows.at(-1).id }
  }
  assert.ok(all.length > 900)
  assert.equal(new Set(all.map(j => j.id)).size, all.length)
  now -= 10
  for (const upper of [now, now + 50]) {
    now = upper
    const expected = all.filter(j => j.runAt <= now).sort((a, b) =>
      b.priority - a.priority || a.runAt - b.runAt || (a.id < b.id ? -1 : 1))
    assert.deepEqual(await b.claim({ workerId: 'ignored', acceptedJobTypes: [] }), [])
    const actual = await b.claim({ workerId: 'worker', acceptedJobTypes: ['fetch'], limit: 2000 })
    assert.deepEqual(actual.map(c => c.job.id), expected.map(j => j.id))
    for (const job of expected) all.splice(all.indexOf(job), 1)
  }
  assert.equal(all.length, 0)
})

test('a saturated Run cannot block other streams; cancellation wins against a late completion', async () => {
  const b = new MemoryBackend()
  const r = await b.submitRun({
    taskType: 'fetch', runConcurrency: 2, maxAttempts: 7, metadata: { scope: 1 },
    items: Array.from({ length: 100 }, (_, i) => ({ priority: 100, itemKey: String(i), traceParent: 'parent', cacheKey: 'v:1' })),
  })
  const standalone = await b.enqueue({ jobType: 'fetch' })
  const batch = await b.claim({ workerId: 'w', limit: 100 })
  assert.equal(batch.length, 3)
  assert.equal(batch[2].job.id, standalone.job.id)
  assert.equal((await b.getRun(r.id)).runningItems, 2)
  const [cancel, complete] = await Promise.allSettled([b.cancelRun(r.id), b.complete(batch[0].owner)])
  assert.equal(cancel.value.cancelledItems, 100)
  assert.equal(complete.reason.code, 'fencing_mismatch')
  assert.equal((await b.listAttempts(batch[0].job.id))[0].status, 'lost')
  const copy = await b.cloneRun(r.id)
  assert.equal(copy.runConcurrency, 2)
  const [child] = await b.listJobs({ runId: copy.id })
  assert.equal(child.maxAttempts, 7)
  assert.equal(child.traceParent, 'parent')
  assert.equal(child.cacheKey, 'v:1')
  assert.equal(child.fencingToken, '0')
  assert.deepEqual(copy.metadata, { scope: 1 })
})

test('worker automatically renews an independent lease and aborts a blocked handler on cancellation', { timeout: 4000 }, async () => {
  const b = new MemoryBackend(), app = new JobLoom({ backend: b, leaseMs: 360 })
  const started = deferred(), lost = deferred()
  app.registerJob('fetch', async (job, ctx) => {
    await ctx.heartbeat('reading')
    started.resolve(job.lockedUntil)
    await new Promise(resolve => ctx.signal.addEventListener('abort', resolve, { once: true }))
    lost.resolve(ctx.signal.reason)
    return { stale: true }
  })
  const { job } = await app.enqueue('fetch')
  const run = app.runOnce()
  const original = await started.promise
  await eventually(async () => (await b.getJob(job.id)).lockedUntil > original, 'automatic heartbeat not observed')
  await b.cancelJob(job.id)
  await assert.rejects(run, { code: 'fencing_mismatch' })
  assert.equal((await lost.promise).code, 'fencing_mismatch')
  const row = await b.getJob(job.id)
  assert.equal(row.status, 'cancelled')
  assert.equal(row.result, undefined)
  const history = await b.listAttempts(job.id)
  assert.equal(history[0].phase, 'reading')
  assert.equal(history[0].status, 'lost')
})

test('ambiguous acknowledgement never reinvokes the handler, fails the job or publishes a cache result', async () => {
  let calls = 0, failures = 0
  class LostReply extends MemoryBackend {
    async complete(owner, result) {
      await super.complete(owner, result)
      throw new JobLoomError('outcome_unknown')
    }
    async failOrRetry(...args) { failures++; return super.failOrRetry(...args) }
  }
  const b = new LostReply(), events = []
  const app = new JobLoom({ backend: b, observe: event => events.push(event) })
  app.registerJob('fetch', j => {
    calls++
    j.id = j.activeAttemptId = j.fencingToken = 'mutated'
    j.cacheKey = 'mutated'
    return { ok: true }
  }, { cache: { ttlMs: 1000 } })
  const { job } = await app.enqueue('fetch', null, { cacheKey: 'v1:key' })
  await assert.rejects(app.runOnce(), { code: 'outcome_unknown' })
  assert.equal(await app.runOnce(), 0)
  assert.equal(calls, 1)
  assert.equal(failures, 0)
  assert.deepEqual((await b.getJob(job.id)).result, { ok: true })
  assert.equal(await b.cacheGet('v1:key'), undefined)
  assert.deepEqual(events, [{ kind: 'error', code: 'outcome_unknown' }])
})

for (const method of ['claim', 'heartbeat', 'complete']) {
  test(`managed ${method} failure is observed but not settled; recovery respects the lease`, { timeout: 4000 }, async t => {
    let now = 1000
    const backend = new MemoryBackend({ clock: () => now }), ctrl = new AbortController(), events = []
    const app = new JobLoom({ backend, leaseMs: 90, observe(event) { events.push(event); ctrl.abort() } })
    const monitor = app.monitor()
    t.mock.method(backend, method, async () => { throw new JobLoomError('backend_unavailable') }, { times: 1 })
    app.registerJob('fetch', async (job, { signal }) => {
      if (method === 'heartbeat' && job.attempts === 1) await new Promise(resolve => {
        signal.addEventListener('abort', resolve, { once: true })
      })
      return 'done'
    })
    const { job } = await app.enqueue('fetch', null, { maxAttempts: 2 })
    await app.start(ctrl.signal)
    assert.deepEqual(events, [{ kind: 'error', code: 'backend_unavailable' }])
    assert.match(await monitor.metrics(), /jobloom_job_duration_seconds_count 0\n/)
    const row = await backend.getJob(job.id)
    assert.equal(row.status, method === 'claim' ? 'pending' : 'running')
    assert.equal(row.attempts, method === 'claim' ? 0 : 1)
    if (method !== 'claim') {
      assert.equal(await app.runOnce(), 0)
      now = row.lockedUntil
      assert.deepEqual(await backend.rescueExpiredLeases(), [job.id])
    }
    assert.equal(await app.runOnce(), 1)
    assert.equal((await backend.getJob(job.id)).result, 'done')
  })
}

test('drain distinguishes a cancelled claim from a failed settlement', { timeout: 4000 }, async t => {
  for (const method of ['claim', 'complete']) {
    const backend = new MemoryBackend(), ctrl = new AbortController(), events = []
    const app = new JobLoom({ backend, observe: event => events.push(event) })
    t.mock.method(backend, method, async () => {
      ctrl.abort()
      throw new JobLoomError('backend_unavailable')
    })
    app.registerJob('fetch', () => 'done')
    const { job } = await app.enqueue('fetch')
    await app.start(ctrl.signal)
    assert.deepEqual(events, method === 'claim' ? [] : [{ kind: 'error', code: 'backend_unavailable' }])
    assert.equal((await backend.getJob(job.id)).status, method === 'claim' ? 'pending' : 'running')
  }
})

for (const code of ['outcome_unknown', 'fencing_mismatch']) {
  test(`drain reports ${code} without confirming or replaying the job`, { timeout: 4000 }, async t => {
    const backend = new MemoryBackend(), ctrl = new AbortController(), events = []
    const app = new JobLoom({ backend, observe: event => events.push(event) })
    const monitor = app.monitor(), handler = t.mock.fn(() => 'done')
    const complete = backend.complete.bind(backend)
    t.mock.method(backend, 'complete', async (owner, result) => {
      if (code === 'fencing_mismatch') await backend.cancelJob(owner.jobId)
      ctrl.abort() // Stop admission before the in-flight write responds.
      await complete(owner, result)
      throw new JobLoomError('outcome_unknown')
    })
    app.registerJob('fetch', handler)
    const { job } = await app.enqueue('fetch')
    await app.start(ctrl.signal)
    assert.deepEqual(events, [{ kind: 'error', code }])
    const metrics = await monitor.metrics()
    assert.match(metrics, /jobloom_job_duration_seconds_count 0\n/)
    if (code === 'fencing_mismatch') assert.match(metrics, /jobloom_fencing_mismatch_total 1\n/)
    const row = await backend.getJob(job.id)
    assert.equal(row.status, code === 'outcome_unknown' ? 'completed' : 'cancelled')
    assert.equal(row.result, code === 'outcome_unknown' ? 'done' : undefined)
    assert.equal(await app.runOnce(), 0)
    assert.equal(handler.mock.callCount(), 1)
  })
}

test('retry precedence, zero delay, terminal override, null cache and observer isolation', async () => {
  let now = 10000, calls = 0
  const b = new MemoryBackend({ clock: () => now })
  const app = new JobLoom({ backend: b, observe: async () => { throw new Error('observer failure') } })
  app.registerJob('retry', j => {
    if (j.attempts === 1) throw new RetryAfter(0)
    if (j.attempts <= 3) throw new Error('PRIVATE_FAILURE')
    throw new PermanentFailure()
  }, { retry: { maxAttempts: 3, baseDelayMs: 10, maxDelayMs: 35, jitterMs: 0 } })
  assert.throws(() => app.registerJob('retry', () => {}), { code: 'already_exists' })
  const { job } = await app.enqueue('retry', {}, { maxAttempts: 5 })
  assert.equal(job.maxAttempts, 5)
  assert.equal(await app.runOnce({ limit: 10 }), 2)
  assert.equal((await b.getJob(job.id)).runAt, now + 20)
  now += 20
  assert.equal(await app.runOnce(), 1)
  assert.equal((await b.getJob(job.id)).runAt, now + 35)
  now += 35
  assert.equal(await app.runOnce(), 1)
  const row = await b.getJob(job.id)
  assert.equal(row.status, 'dead')
  assert.equal(row.attempts, 4)
  assert.doesNotMatch(JSON.stringify(row), /PRIVATE_FAILURE/)
  app.registerJob('cached', () => { calls++; return null }, { cache: { ttlMs: 50 } })
  const add = async () => {
    const { job } = await app.enqueue('cached', null, { cacheKey: 'v1:null' })
    assert.equal(await app.runOnce(), 1)
    assert.equal((await b.getJob(job.id)).result, null)
  }
  await add()
  assert.equal(await b.cacheGet('v1:null'), null)
  now += 49
  await add()
  assert.equal(calls, 1)
  now++
  await add()
  assert.equal(calls, 2)
})

test('scheduler-only startup needs no bindings or waiting receiver', { timeout: 4000 }, async t => {
  const events = [], app = new JobLoom({ schedulerOnly: true, observe: event => events.push(event) })
  const cancelled = t.mock.fn()
  await app.start(AbortSignal.abort(), cancelled)
  assert.equal(cancelled.mock.callCount(), 0)

  const started = deferred(), pending = deferred()
  const notify = t.mock.fn(() => { started.resolve(); return pending.promise })
  const running = app.start(undefined, notify)
  await started.promise
  await assert.rejects(app.start(), { code: 'already_exists' })
  await app.stop()
  await running
  assert.equal(notify.mock.callCount(), 1)
  pending.resolve()

  const retry = app.start(undefined, () => { throw new Error('receiver unavailable') })
  try {
    await eventually(() => events.some(e => e.kind === 'error' && e.code === 'internal_error'),
      'notification failure was not observed')
  } finally { await app.stop(); await retry }
})

test('C37 stop during startup config discards the read and skips later scopes until restart', { timeout: 4000 }, async t => {
  const app = new JobLoom(), entered = deferred(), release = deferred(), ctrl = new AbortController()
  const read = t.mock.method(app.backend, 'getConfig', async () => {
    entered.resolve()
    await release.promise
    return { config: { draining: true }, revision: 1 }
  })
  const presence = t.mock.method(app.backend, 'upsertWorker'), notify = t.mock.fn()
  const running = app.start(ctrl.signal, notify)
  await entered.promise
  ctrl.abort()
  release.resolve()
  await running
  assert.equal(read.mock.callCount(), 1)
  assert.equal(presence.mock.callCount(), 0)
  assert.equal(notify.mock.callCount(), 0)
  read.mock.restore()
  const ready = deferred(), retry = app.start(undefined, ready.resolve)
  await ready.promise
  await app.stop()
  await retry
  assert.equal(presence.mock.callCount(), 1)
})

test('stop joins in-flight recovery without starting another cleanup write', { timeout: 4000 }, async t => {
  const app = new JobLoom(), entered = deferred(), release = deferred()
  t.mock.method(app.backend, 'rescueExpiredLeases', async () => { entered.resolve(); await release.promise; return [] })
  const expire = t.mock.method(app.backend, 'expireJobs'), rescue = t.mock.method(app.backend, 'rescueScheduleLeases')
  const running = app.start()
  await entered.promise
  const stopping = app.stop()
  release.resolve()
  await Promise.all([running, stopping])
  assert.equal(expire.mock.callCount(), 0)
  assert.equal(rescue.mock.callCount(), 0)
})

test('C31 a missing heartbeat during shutdown cannot register the worker again', { timeout: 4000 }, async t => {
  const app = new JobLoom({ leaseMs: 90 }), entered = deferred(), release = deferred()
  const presence = t.mock.method(app.backend, 'upsertWorker')
  t.mock.method(app.backend, 'heartbeatWorker', async () => {
    entered.resolve()
    await release.promise
    throw new JobLoomError('not_found')
  })
  const running = app.start()
  await entered.promise
  const stopping = app.stop()
  release.resolve()
  await Promise.all([running, stopping])
  assert.equal(presence.mock.callCount(), 1)
})

test('C31 blocked draining heartbeat cannot delay handler cancellation or race deregistration', { timeout: 4000 }, async t => {
  const app = new JobLoom({ shutdownTimeoutMs: 40 }), started = deferred(), draining = deferred(), release = deferred()
  const heartbeat = app.backend.heartbeatWorker.bind(app.backend)
  t.mock.method(app.backend, 'heartbeatWorker', async input => {
    if (input.status === 'draining') { draining.resolve(); await release.promise }
    return heartbeat(input)
  })
  const deregister = t.mock.method(app.backend, 'deregisterWorker')
  app.registerJob('fetch', async (_, { signal }) => {
    started.resolve(signal)
    await new Promise(resolve => signal.addEventListener('abort', resolve, { once: true }))
    return 1
  })
  const { job } = await app.enqueue('fetch')
  const running = app.start()
  const signal = await started.promise
  const done = Promise.allSettled([running, app.stop()])
  try {
    await draining.promise
    await eventually(() => signal.aborted, 'handler did not receive shutdown cancellation', 1000)
    assert.equal(deregister.mock.callCount(), 0)
    await assert.rejects(app.start(), { code: 'already_exists' })
  } finally { release.resolve(); await done }
  assert.deepEqual((await done).map(r => r.reason?.code), ['backend_unavailable', 'backend_unavailable'])
  assert.equal(deregister.mock.callCount(), 1)
  assert.equal((await app.backend.getJob(job.id)).status, 'running')
  assert.equal((await app.backend.listWorkers({}))[0].status, 'offline')
})

test('shutdown stops admission, drains an acknowledged callback and can restart cleanly', { timeout: 4000 }, async () => {
  const started = deferred(), finish = deferred(), ctrl = new AbortController()
  const events = [], app = new JobLoom({ pollIntervalMs: 10, observe: event => events.push(event) })
  app.registerJob('fetch', async () => { started.resolve(); await finish.promise })
  const first = (await app.enqueue('fetch', {}, { priority: 1 })).job
  const next = (await app.enqueue('fetch')).job
  const loop = app.start(ctrl.signal)
  await started.promise
  await assert.rejects(app.start(), { code: 'already_exists' })
  ctrl.abort()
  finish.resolve()
  await loop
  assert.deepEqual(events.map(event => event.kind), ['job_settled'])
  assert.equal((await app.backend.getJob(first.id)).status, 'completed')
  assert.equal((await app.backend.getJob(next.id)).status, 'pending')
  const again = app.start()
  await eventually(async () => (await app.backend.getJob(next.id)).status === 'completed', 'restart failed')
  await app.stop()
  await again
})

test('shutdown timeout signals an uncooperative callback and prohibits a late write', { timeout: 4000 }, async () => {
  const started = deferred(), finish = deferred()
  const app = new JobLoom({ shutdownTimeoutMs: 40, leaseMs: 300 })
  app.registerJob('fetch', async (_, { signal }) => { started.resolve(signal); await finish.promise; return 1 })
  const { job } = await app.enqueue('fetch')
  const loop = app.start()
  const signal = await started.promise
  const results = await Promise.allSettled([loop, app.stop()])
  assert.deepEqual(results.map(r => r.reason?.code), ['backend_unavailable', 'backend_unavailable'])
  assert.ok(signal.aborted)
  finish.resolve()
  await sleep(20)
  const state = await app.backend.getJob(job.id)
  assert.equal(state.status, 'running')
  assert.equal(state.result, undefined)
})

test('schedule leases renew, preserve active history and allow only the live owner to settle', async () => {
  let now = 0
  const b = new MemoryBackend({ clock: () => now, historyLimit: 1 })
  const first = { id: 'every', intervalSeconds: 60, allowConcurrent: true }
  await b.upsertSchedule(first, 60000)
  const manual = () => b.claimScheduleRun({ scheduleId: 'every', instanceId: 'owner', triggerSource: 'manual', leaseMs: 100 })
  const run = await manual()
  for (let i = 0; i < 3; i++) {
    now += 5
    const other = await manual()
    await b.finishScheduleRun(scheduleOwner(other), { status: 'completed' })
  }
  assert.equal((await b.listScheduleRuns(first.id)).length, 2)
  await b.pauseSchedule(first.id)
  const edited = await b.upsertSchedule({ ...first, allowConcurrent: false }, 100000)
  assert.equal(edited.revision, 2)
  assert.equal(edited.paused, true)
  await assert.rejects(manual(), { code: 'schedule_already_running' })
  await b.heartbeatScheduleRun(scheduleOwner(run), 1000)
  await b.heartbeatScheduleRun(scheduleOwner(run), 10)
  now = 1014
  assert.deepEqual(await b.rescueScheduleLeases(), [])
  now++
  assert.deepEqual(await b.rescueScheduleLeases(), [run.id])
  await assert.rejects(b.finishScheduleRun(scheduleOwner(run), { status: 'completed' }), { code: 'fencing_mismatch' })
  assert.equal((await b.getSchedule(first.id)).consecutiveFailures, 1)
  const accepted = await manual()
  assert.equal((await b.getSchedule(first.id)).nextRunAt, 100000)
  assert.equal((await b.getSchedule(first.id)).runningRunId, accepted.id)
  await b.finishScheduleRun(scheduleOwner(accepted), { status: 'completed' })
  assert.equal((await b.listScheduleRuns(first.id)).length, 1)
})

test('leader generations do not reset; stale release and dispatch cannot affect the successor', async () => {
  let now = 10000
  const b = new MemoryBackend({ clock: () => now })
  const s = await b.upsertSchedule({ id: 'leader', intervalSeconds: 10, mode: 'leader' }, now)
  const a = await b.tryAcquire('scheduler', 'same', 50)
  assert.equal(await b.tryAcquire('scheduler', 'same', 50), undefined)
  now += 50
  const current = await b.tryAcquire('scheduler', 'same', 50)
  assert.equal(a.lost.aborted, true)
  assert.equal(current.generation, '2')
  assert.equal(await b.renew(a, 60), undefined)
  assert.equal(await b.release(a), false)
  const claim = {
    instanceId: 'same', triggerSource: 'schedule', expectedRevision: s.revision,
    scheduleId: s.id, scheduledFor: s.nextRunAt, nextRunAt: now + 10000,
  }
  await assert.rejects(b.claimScheduleRun({ ...claim, leader: a }), { code: 'fencing_mismatch' })
  assert.equal((await b.claimScheduleRun({ ...claim, leader: current })).scheduledFor, s.nextRunAt)
  assert.equal(await b.release(current), true)
  assert.equal(current.lost.aborted, true)
  assert.equal((await b.tryAcquire('scheduler', 'same', 50)).generation, '3')
})

test('scheduler loop and reconciler recover a crashed execution before leader dispatch', { timeout: 4000 }, async () => {
  const b = new MemoryBackend()
  const app = new JobLoom({ backend: b, schedulerOnly: true, schedulerIntervalMs: 20, rescueIntervalMs: 20, leaseMs: 240 })
  const def = { id: 'daily', intervalSeconds: 3600, mode: 'leader' }
  const due = await b.now()
  await b.upsertSchedule(def, due)
  const crash = await b.claimScheduleRun({ scheduleId: def.id, instanceId: 'old', triggerSource: 'manual', leaseMs: 40 })
  const entered = deferred(), finish = deferred()
  await app.registerSchedule(def, async ({ run }) => { entered.resolve(run); await finish.promise; return 'done' })
  const loop = app.start()
  try {
    const active = await entered.promise
    assert.equal(active.scheduledFor, due)
    assert.equal(app.health().leadership, 'leader')
    await eventually(async () => (await b.listScheduleRuns(def.id)).find(r => r.id === active.id).lockedUntil > active.lockedUntil,
      'schedule lease was not renewed')
    finish.resolve()
    await eventually(async () => (await b.listScheduleRuns(def.id)).some(r => r.status === 'completed'), 'not completed')
  } finally {
    finish.resolve()
    await app.stop()
    await loop
  }
  const history = await b.listScheduleRuns(def.id)
  assert.equal(history.length, 2)
  assert.equal(history.find(r => r.id === crash.id).errorMessage, 'lease_expired')
  assert.equal((await b.getSchedule(def.id)).consecutiveFailures, 0)
  assert.ok(await b.tryAcquire('scheduler', 'successor', 20))
})

test('numeric cron validation, Sunday, DOM/DOW OR, leap centuries and non-hour DST gaps', () => {
  const next = (cronExpr, after, timezone = 'UTC') =>
    new Date(nextAfter({ id: 's', cronExpr, timezone }, Date.parse(after))).toISOString()
  assert.equal(next('0 0 1 * 0', '2026-01-01T00:00:00Z'), '2026-01-04T00:00:00.000Z')
  assert.equal(next('5,20-40/5 12 * * 1-5', '2026-01-02T12:20:30Z'), '2026-01-02T12:25:00.000Z')
  assert.equal(next('0 0 29 2 *', '2096-02-29T00:00:00Z'), '2104-02-29T00:00:00.000Z')
  assert.equal(next('15 2 * * *', '2026-10-03T14:00:00Z', 'Australia/Lord_Howe'), '2026-10-04T15:15:00.000Z')
  for (const invalid of ['@daily', '* * *', '0 0 * * 7', '0 0 * * MON', '*/0 * * * *', '0 0 30 2 *',
    '0 99 * * *', '0 0 20-1 * *', '* * * * ?', '0,,1 * * * *']) {
    assert.throws(() => next(invalid, '2026-01-01T00:00:00Z'), { code: 'invalid_argument' })
  }
  assert.throws(() => next('* * * * *', '2026-01-01T00:00:00Z', 'Invalid/Place'), { code: 'invalid_argument' })
  assert.equal(nextAfter({ id: 's', intervalSeconds: 10 }, 0, 33500), 40000)
})

test('start registers worker with metadata, refreshes heartbeat, and deregisters on stop', { timeout: 4000 }, async () => {
  const b = new MemoryBackend()
  const app = new JobLoom({
    backend: b,
    serviceName: 'crawler',
    instanceId: 'worker_ts_auto',
    fairQueues: ['fast', 'bulk'],
    concurrency: 3,
    leaseMs: 180,
    pollIntervalMs: 20,
    workerMetadata: { region: 'ap-east', version: '1.0' },
  })
  app.registerJob('crawl.a', async () => 'ok')
  app.registerJob('crawl.b', async () => 'ok')
  const loop = app.start()
  try {
    await eventually(async () => (await app.listWorkers({ status: 'online' })).length === 1, 'worker not registered')
    const [initial] = await app.listWorkers({ status: 'online' })
    assert.equal(initial.workerId, 'worker_ts_auto')
    assert.equal(initial.serviceName, 'crawler')
    assert.deepEqual(initial.queues, ['fast', 'bulk'])
    assert.deepEqual(initial.jobTypes, ['crawl.a', 'crawl.b'])
    assert.equal(initial.concurrency, 3)
    assert.deepEqual(initial.metadata, { region: 'ap-east', version: '1.0' })
    await eventually(async () => {
      const [refreshed] = await app.listWorkers({ status: 'online' })
      return refreshed && refreshed.lastHeartbeatAt > initial.lastHeartbeatAt
    }, 'worker heartbeat did not refresh')
  } finally {
    await app.stop()
    await loop
  }
  const [after] = await app.listWorkers({ status: 'offline' })
  assert.equal(after.workerId, 'worker_ts_auto')
  assert.equal(after.status, 'offline')
})

test('handler setPhase (context & AsyncLocalStorage) and structured PermanentError/RetryAfterError', async () => {
  const b = new MemoryBackend()
  const app = new JobLoom({ backend: b })
  await assert.rejects(setPhase('outside'), { code: 'invalid_state_transition' })
  for (const badCode of ['', 'UPPER', '1abc', 'a/b', 'a'.repeat(65)]) {
    assert.throws(() => new PermanentError('bad', { code: badCode }), { code: 'invalid_argument' })
  }
  app.registerJob('auth_fail', async (_job, ctx) => {
    await ctx.setPhase('fetch_page_1')
    await setPhase('page_3_of_10')
    await assert.rejects(setPhase('x'.repeat(65)), { code: 'invalid_argument' })
    await assert.rejects(setPhase('\ud800'), { code: 'invalid_argument' })
    throw new PermanentError('credentials expired', { code: 'auth_required' })
  })
  app.registerJob('retry_once', async job => {
    if (job.attempts === 1) throw new RetryAfterError(0, 'rate limited upstream')
    return { recovered: true }
  })
  const { job: j1 } = await app.enqueue('auth_fail', {}, { maxAttempts: 3 })
  assert.equal(await app.runOnce(), 1)
  const settled1 = await b.getJob(j1.id)
  assert.equal(settled1.status, 'dead')
  assert.equal(settled1.attempts, 1)
  assert.equal(settled1.phase, 'page_3_of_10')
  assert.equal(settled1.lastErrorCode, 'auth_required')
  const [att1] = await b.listAttempts(j1.id)
  assert.equal(att1.status, 'failed')
  assert.equal(att1.phase, 'page_3_of_10')
  assert.equal(att1.errorCode, 'auth_required')

  const { job: j2 } = await app.enqueue('retry_once', {}, { maxAttempts: 3 })
  assert.equal(await app.runOnce(), 1)
  assert.equal((await b.getJob(j2.id)).status, 'retry_wait')
  assert.equal(await app.runOnce(), 1)
  assert.equal((await b.getJob(j2.id)).status, 'completed')
})
