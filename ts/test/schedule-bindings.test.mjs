import assert from 'node:assert/strict'
import test from 'node:test'
import { JobLoom, JobLoomError, MemoryBackend } from 'jobloom/worker'
import { eventually } from './conformance.mjs'

const def = { id: 'daily', intervalSeconds: 86400, mode: 'leader', description: 'PRIVATE_DESCRIPTION' }
const changed = { code: 'invalid_state_transition' }
const noop = () => {}

test('guarded registration preserves the previous handler; ambiguous writes are not binding conflicts', async t => {
  const backend = new MemoryBackend(), app = new JobLoom({ backend })
  const read = t.mock.method(backend, 'getSchedule')
  await app.registerSchedule(def, () => 'original', { expectedRevision: 0 })
  assert.equal(read.mock.callCount(), 0)
  await assert.rejects(app.registerSchedule(def, noop, { expectedRevision: 0 }),
    { ...changed, message: /register schedule=daily bound=0 observed=1$/ })
  assert.equal((await app.triggerScheduleNow(def.id)).summary, 'original')
  assert.equal(read.mock.callCount(), 1, 'only the rejected registration needs a diagnostic read')
  const lost = new JobLoomError('outcome_unknown')
  const upsert = backend.upsertSchedule.bind(backend)
  t.mock.method(backend, 'upsertSchedule', async (...args) => { await upsert(...args); throw lost })
  await assert.rejects(app.registerSchedule({ ...def, intervalSeconds: 2 }, noop, { expectedRevision: 1 }),
    error => error === lost)
  assert.equal(read.mock.callCount(), 1, 'an ambiguous write must not trigger a read')
  await assert.rejects(app.triggerScheduleNow(def.id),
    { ...changed, message: /manual schedule=daily bound=1 observed=2$/ })
  assert.equal(read.mock.callCount(), 2)
})

test('manual admission diagnoses a racing replacement only after a definitive rejection', async t => {
  const backend = new MemoryBackend(), app = new JobLoom({ backend })
  await app.registerSchedule(def, noop)
  const read = t.mock.method(backend, 'getSchedule')
  const claim = backend.claimScheduleRun.bind(backend)
  const attempt = t.mock.method(backend, 'claimScheduleRun', async request => {
    await backend.upsertSchedule({ ...def, intervalSeconds: 3 }, 3000)
    return claim(request)
  })
  await assert.rejects(app.triggerScheduleNow(def.id),
    { ...changed, message: /manual schedule=daily bound=1 observed=2$/ })
  assert.equal(attempt.mock.callCount(), 1)
  assert.equal(read.mock.callCount(), 1)
  const rejected = new JobLoomError('not_found')
  attempt.mock.mockImplementation(async () => { throw rejected })
  read.mock.mockImplementation(async () => { throw new Error('read failed') })
  await assert.rejects(app.triggerScheduleNow(def.id), error => error === rejected)
  read.mock.mockImplementation(async () => { throw new JobLoomError('not_found') })
  await assert.rejects(app.triggerScheduleNow(def.id), { ...changed, message: /observed=missing$/ })
  const lost = new JobLoomError('outcome_unknown')
  attempt.mock.mockImplementation(async () => { throw lost })
  await assert.rejects(app.triggerScheduleNow(def.id), error => error === lost)
  assert.equal(read.mock.callCount(), 3)
})

test('missing bounded due paging is diagnosed before the first write', async () => {
  const backend = new MemoryBackend()
  backend.listDueSchedules = undefined
  await assert.rejects(new JobLoom({ backend }).registerSchedule(def, noop),
    { code: 'backend_unavailable', message: /register schedule=daily requires listDueSchedules$/ })
  assert.deepEqual(await backend.listSchedules(), [])
})

test('future and paused bindings fail before startup side effects; corrected binding can restart', async t => {
  const backend = new MemoryBackend(), app = new JobLoom({ backend })
  const peer = new JobLoom({ backend })
  await app.registerSchedule(def, noop)
  app.registerJob('work', noop)
  await app.enqueue('work')
  const newer = { ...def, intervalSeconds: 43200 }
  await peer.registerSchedule(newer, noop)
  await peer.registerSchedule({ id: 'other', intervalSeconds: 10 }, noop)
  const paused = await backend.pauseSchedule(def.id)
  const reads = t.mock.method(backend, 'getSchedule')
  const unused = ['upsertWorker', 'tryAcquire', 'claim', 'claimScheduleRun', 'listSchedules', 'listDueSchedules']
    .map(name => t.mock.method(backend, name))
  const failed = t.mock.fn(), restarted = t.mock.fn()
  await assert.rejects(app.start(AbortSignal.timeout(3000), failed), {
    ...changed, message: 'JobLoom: invalid_state_transition: start schedule=daily bound=1 observed=2',
  })
  assert.deepEqual(reads.mock.calls.map(c => c.arguments), [[def.id]])
  for (const fn of unused) assert.equal(fn.mock.callCount(), 0)
  assert.deepEqual(await backend.getSchedule(def.id), paused)
  assert.deepEqual(await backend.listScheduleRuns(def.id), [])
  await app.registerSchedule(newer, noop, { expectedRevision: 2 })
  const running = app.start(undefined, restarted)
  try {
    await eventually(async () => (await backend.listJobs())[0].status === 'completed', 'restart did not serve work')
    assert.equal(restarted.mock.callCount(), 1)
  } finally { await app.stop(); await running }
  assert.equal(failed.mock.callCount(), 0)
  assert.equal(restarted.mock.callCount(), 1)
})

test('startup distinguishes absent or wrong-kind rows from read errors and supports cancellation', async t => {
  const backend = new MemoryBackend(), app = new JobLoom({ backend })
  const state = await app.registerSchedule(def, noop)
  const failure = new JobLoomError('backend_unavailable')
  const read = t.mock.method(backend, 'getSchedule', async () => { throw failure })
  const presence = t.mock.method(backend, 'upsertWorker')
  const failed = t.mock.fn(), cancelled = t.mock.fn()
  await assert.rejects(app.start(undefined, failed), error => error === failure)
  assert.equal(failed.mock.callCount(), 0)
  read.mock.mockImplementation(async () => { throw new JobLoomError('not_found') })
  await assert.rejects(app.start(), { ...changed, message: /observed=missing$/ })
  read.mock.mockImplementation(async () => ({ ...state, targetKind: 'enqueue' }))
  await assert.rejects(app.start(), changed)
  const entered = Promise.withResolvers(), blocked = Promise.withResolvers()
  read.mock.mockImplementation(() => { entered.resolve(); return blocked.promise })
  const ctrl = new AbortController(), running = app.start(ctrl.signal, cancelled)
  await entered.promise
  assert.equal(cancelled.mock.callCount(), 0)
  ctrl.abort()
  await running
  assert.equal(presence.mock.callCount(), 0)
  read.mock.restore()
  const retry = app.start()
  try {
    blocked.resolve({ ...state, revision: 2 })
    await eventually(() => presence.mock.callCount() === 1, 'aborted start prevented retry')
  } finally { await app.stop(); await retry }
  assert.equal(cancelled.mock.callCount(), 0)
})

test('startup drains pending registration and ignores a concurrently unbound stale read', async t => {
  const backend = new MemoryBackend(), app = new JobLoom({ backend })
  await app.registerSchedule(def, noop)
  const written = Promise.withResolvers(), publish = Promise.withResolvers()
  const upsert = backend.upsertSchedule.bind(backend)
  t.mock.method(backend, 'upsertSchedule', async (...args) => {
    const state = await upsert(...args)
    written.resolve()
    await publish.promise
    return state
  })
  const get = backend.getSchedule.bind(backend)
  const read = t.mock.method(backend, 'getSchedule')
  const presence = t.mock.method(backend, 'upsertWorker')
  const pending = app.registerSchedule({ ...def, intervalSeconds: 3 }, noop)
  await written.promise
  const first = app.start()
  try {
    await assert.rejects(app.registerSchedule(def, noop), changed)
    assert.equal(read.mock.callCount(), 0)
    publish.resolve()
    await pending
    await eventually(() => presence.mock.callCount() === 1, 'replacement was rejected')
  } finally { publish.resolve(); await app.stop(); await first }

  const entered = Promise.withResolvers(), release = Promise.withResolvers()
  read.mock.mockImplementation(async () => {
    entered.resolve()
    await release.promise
    return get(def.id)
  })
  const second = app.start()
  try {
    await entered.promise
    await app.unregisterSchedule(def.id, 2)
    release.resolve()
    await eventually(() => presence.mock.callCount() === 2, 'unbound callback blocked restart')
  } finally { release.resolve(); await app.stop(); await second }
})

test('runtime reports stale A through bounded observation and still schedules B without per-tick reads', async t => {
  let now = 0
  const backend = new MemoryBackend({ clock: () => now }), events = [], calls = []
  const app = new JobLoom({ backend, schedulerIntervalMs: 10, observe: e => events.push(e) })
  for (const id of ['a', 'b', 'paused', 'busy']) {
    await app.registerSchedule({ id, intervalSeconds: 1 }, () => { calls.push(id) })
  }
  await backend.pauseSchedule('paused')
  await backend.claimScheduleRun({ scheduleId: 'busy', instanceId: 'other', triggerSource: 'manual' })
  await backend.upsertSchedule({ id: 'unbound', intervalSeconds: 1 }, 1000)
  const read = t.mock.method(backend, 'getSchedule'), page = t.mock.method(backend, 'listDueSchedules')
  const claim = t.mock.method(backend, 'claimScheduleRun')
  const running = app.start()
  try {
    await eventually(() => page.mock.callCount() > 0, 'scheduler did not start')
    assert.equal(read.mock.callCount(), 4)
    await backend.upsertSchedule({ id: 'a', intervalSeconds: 2 }, 1000)
    now = 1000
    await eventually(() => calls.length > 0, 'stale binding blocked the next row')
    assert.deepEqual(calls, ['b'])
    assert.deepEqual(claim.mock.calls.map(c => c.arguments[0].scheduleId), ['b'])
    assert.equal(read.mock.callCount(), 4)
    assert.deepEqual(events.find(e => e.kind === 'error'), { kind: 'error', ...changed })
    assert.match(await app.monitor().metrics(), /jobloom_scheduler_consecutive_failures 0\n/)
    assert.equal((await backend.getSchedule('a')).nextRunAt, 1000)
    await assert.rejects(app.triggerScheduleNow('a'), { ...changed, message: /manual schedule=a bound=1 observed=2$/ })
  } finally { await app.stop(); await running }
})

test('an old due page, busy slot, cursor advance and ordinary claim races are not binding failures', async t => {
  let now = 0
  const backend = new MemoryBackend({ clock: () => now }), events = []
  const app = new JobLoom({ backend, observe: e => events.push(e) })
  const old = await app.registerSchedule({ id: 'a', intervalSeconds: 1 }, noop)
  await app.registerSchedule({ id: 'a', intervalSeconds: 2 }, noop)
  now = 2000
  const page = t.mock.method(backend, 'listDueSchedules', async () => [old])
  assert.equal(await app.tick(), 0)
  page.mock.restore()
  const claim = t.mock.method(backend, 'claimScheduleRun', async () => { throw new JobLoomError(changed.code) })
  assert.equal(await app.tick(), 0)
  claim.mock.restore()
  assert.equal(await app.tick(), 1)
  now = 4000
  await backend.claimScheduleRun({ scheduleId: 'a', instanceId: 'other', triggerSource: 'manual' })
  assert.equal(await app.tick(), 0)
  assert.deepEqual(events.filter(e => e.kind === 'error'), [])
})
