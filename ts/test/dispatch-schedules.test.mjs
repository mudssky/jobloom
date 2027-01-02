import assert from 'node:assert/strict'
import { Client } from 'pg'
import { JobLoom, JobLoomError, createFetchHandler, scheduleOwner } from 'jobloom/worker'
import { Remote } from '../dist/redis/transport.js'
import { Session } from '../dist/sql/driver.js'
import { PGConnection } from '../dist/sql/pg-driver.js'
import { DueIndex } from '../dist/worker/due-index.js'
import { declare, dispatch, fetchTarget, fire, forbidden, scheduler, seedDue, seedMaxRevision } from './dispatch-fixture.mjs'
import { changed, controls, invalid, stale } from './governance-fixture.mjs'

const manual = { instanceId: 'a', scheduleId: 'cb', triggerSource: 'manual', leaseMs: 60000 }
const bulk = { ...controls, queue: 'bulk' }
const intent = 'a'.repeat(32)

dispatch('C57', async (t, f) => {
  const { store, peer } = f
  const start = await seedDue(t, f, [declare()], 25000)
  await peer.pauseQueue('bulk')
  const ready = Promise.withResolvers()
  let observations = 0
  const authorizeDispatch = async r => {
    if (r.revision !== 1 || r.action !== 'schedule') return false
    if (++observations === 2) ready.resolve()
    await ready.promise
    return true
  }
  const a = scheduler(store, { authorizeDispatch }), b = scheduler(peer, { authorizeDispatch })
  assert.deepEqual((await Promise.all([a.tick(), b.tick()])).sort(), [0, 1])
  assert.equal(observations, 2)
  assert.equal(await a.tick(), 0)
  assert.deepEqual(await peer.claim(bulk), [])
  await peer.resumeQueue('bulk')
  const [work] = await peer.claim(bulk)
  assert.deepEqual(work.job.payload, fetchTarget.payload)
  assert.equal(work.job.maxAttempts, 3)
  await peer.failOrRetry(work.owner, { message: 'unavailable' })
  const row = await store.getSchedule('s')
  assert.equal(row.nextRunAt, start + 30000)
  assert.equal(row.runningRunId, undefined)
  assert.equal(row.consecutiveFailures, 0)
  assert.equal(row.lastStatus, 'completed')
  const [delivery] = await store.listScheduleDeliveries('s')
  assert.deepEqual(delivery, {
    id: delivery.id, scheduleId: 's', revision: 1, startedAt: work.job.runAt, scheduledFor: start,
    jobId: work.job.id, jobStatus: 'dead', triggerSource: 'schedule', outcome: 'enqueued',
  })
  const history = await store.listScheduleRuns('s')
  assert.deepEqual(history.map(r => [r.id, r.status, r.scheduledFor]), [[delivery.id, 'completed', start]])
  assert.equal((await store.listJobs()).length, 1)
})

dispatch('C58', async (t, f) => {
  const { store, peer, at } = f, lock = store.leader
  const interval = f.controlled ? 1000 : 350, ttl = interval * 3
  const due = await store.now() + 4 * interval
  await store.declareSchedule({ ...declare(), mode: 'leader' }, due)
  const app = scheduler(store, {
    instanceId: 'a', dispatchLeader: true, schedulerIntervalMs: interval, leaderTtlMs: ttl,
  })
  const acquire = t.mock.method(lock, 'tryAcquire'), renew = t.mock.method(lock, 'renew')
  const getPage = t.mock.method(store, 'listDueSchedules')
  assert.equal(await app.tick(), 0)
  assert.equal(app.health().leadership, 'leader')
  const old = await acquire.mock.calls[0].result
  await at(old.expiresAt - ttl + interval)
  assert.equal(await app.tick(), 0)
  const renewed = await renew.mock.calls[0].result
  assert.ok(renewed.expiresAt >= old.expiresAt + interval)
  assert.deepEqual(await Promise.all(getPage.mock.calls.map(async c => (await c.result).length)), [0, 0])
  await at(old.expiresAt + 1)
  assert.equal(await peer.leader.tryAcquire('scheduler', 'b', ttl), undefined)
  await at(renewed.expiresAt)
  const current = await peer.leader.tryAcquire('scheduler', 'b', ttl)
  assert.ok(BigInt(current.generation) > BigInt(old.generation))
  // Even a stale local guard without a loss notification cannot bypass storage.
  const leader = { ...old, lost: new AbortController().signal }
  await assert.rejects(store.dispatchSchedule(fire(due, { leader })), stale)
  assert.equal((await peer.dispatchSchedule(fire(due, { instanceId: 'b', leader: current }))).outcome, 'enqueued')
  assert.equal((await store.getSchedule('s')).nextRunAt, due + 10000)
  assert.equal((await store.listJobs()).length, 1)
  await peer.leader.release(current)
  await app.stop()
  const callbacks = new JobLoom({ backend: store })
  await callbacks.registerSchedule({ id: 'temporary', mode: 'leader', intervalSeconds: 60 }, () => {})
  assert.equal(await callbacks.tick(), 0)
  assert.equal(callbacks.health().leadership, 'leader')
  await callbacks.unregisterSchedule('temporary', 1)
  assert.equal(callbacks.health().leadership, 'single')
  const successor = await peer.leader.tryAcquire('scheduler', 'next', ttl)
  assert.ok(successor)
  await peer.leader.release(successor)
})

dispatch('C59', async (_t, { store, peer }) => {
  const a = scheduler(store), b = scheduler(peer)
  const state = await a.declareSchedule({ ...declare(), mode: 'leader' })
  const { revision } = await a.setSchedulePaused('s', 1, true)
  const send = app => app.dispatchScheduleNow('s', revision, intent)
  const [left, right] = await Promise.all([send(a), send(b)])
  assert.equal(left.id, 'srun_' + intent)
  assert.deepEqual(left, right)
  const [first] = await store.claim(bulk)
  assert.deepEqual(await send(a), { ...left, jobId: first.job.id, jobStatus: 'running' })
  await b.dispatchScheduleNow('s', revision, 'b'.repeat(32))
  const [second] = await peer.claim(bulk)
  assert.notEqual(first.job.id, second.job.id)
  const row = await peer.getSchedule('s')
  assert.equal(row.nextRunAt, state.schedule.nextRunAt)
  assert.equal(row.paused, true)
  assert.equal(row.runningRunId, undefined)
  const receipts = await store.listScheduleDeliveries('s')
  assert.equal(receipts.length, 2)
  assert.ok(receipts.every(r => r.triggerSource === 'manual' && r.scheduledFor === undefined && r.jobStatus === 'running'))
  await a.declareSchedule(declare('other'))
  await assert.rejects(b.dispatchScheduleNow('other', 1, intent), { code: 'already_exists' })
  assert.equal((await store.listJobs()).length, 2)
})

dispatch('C60', async (t, f) => {
  const { store, peer } = f
  const target = { ...fetchTarget, dedupKey: 'shared' }
  const { job } = await store.enqueue({
    ...target, priority: -10, payload: { page: 2 }, runAt: await store.now() + 5000,
  })
  const before = await peer.getJob(job.id)
  const start = await seedDue(t, f, [declare('s', target), declare('other', { ...target, jobType: 'convert' })])
  const hit = await peer.dispatchSchedule(fire(start))
  assert.equal(hit.outcome, 'deduplicated')
  assert.equal(hit.jobId, job.id)
  await assert.rejects(store.dispatchSchedule(fire(start, { scheduleId: 'other' })), { code: 'already_exists' })
  assert.deepEqual(await peer.getJob(job.id), before)
  assert.equal((await store.listJobs()).length, 1)
  assert.equal((await store.getSchedule('s')).nextRunAt, start + 10000)
  assert.equal((await store.getSchedule('other')).nextRunAt, start)
  assert.deepEqual(await store.listScheduleRuns('other'), [])
  for (const key of ['member', 'expired']) {
    if (key === 'member') {
      await peer.submitRun({ queue: 'bulk', taskType: 'fetch', items: [{ dedupKey: key }] })
    } else {
      const expiresAt = await store.now() + 150
      await peer.enqueue({ ...fetchTarget, dedupKey: key, expiresAt })
      await f.at(expiresAt)
    }
    const due = await seedDue(t, f, [declare(key, { ...fetchTarget, dedupKey: key })])
    await assert.rejects(store.dispatchSchedule(fire(due, { scheduleId: key })), { code: 'already_exists' })
    assert.equal((await peer.getSchedule(key)).nextRunAt, due)
    assert.deepEqual(await peer.listScheduleDeliveries(key), [])
  }
})

dispatch('C61', async (_t, f) => {
  const { store, peer, at } = f, admin = scheduler(store)
  const initial = { ...declare(), intervalSeconds: 2 }
  assert.equal((await admin.declareSchedule(initial)).revision, 1)
  if (f.controlled) await at(await store.now() + 100)
  const def = { ...initial, intervalSeconds: 1, expectedRevision: 1 }
  const next = await admin.declareSchedule(def)
  assert.equal(next.revision, 2)
  const paused = await admin.setSchedulePaused('s', 2, true)
  assert.equal(paused.revision, 3)
  assert.equal(paused.schedule.nextRunAt, next.schedule.nextRunAt)
  assert.deepEqual(await admin.setSchedulePaused('s', 3, true), paused)
  const tombstone = { id: 's', revision: 4, kind: 'enqueue', deleted: true }
  assert.deepEqual(await admin.unregisterSchedule('s', 3), tombstone)
  const restarted = scheduler(peer)
  await assert.rejects(restarted.declareSchedule(initial), changed)
  const live = await restarted.declareSchedule({ ...def, expectedRevision: 4 })
  assert.equal(live.revision, 5)
  assert.equal(live.schedule.paused, false)
  if (f.controlled) assert.equal(live.schedule.nextRunAt, next.schedule.nextRunAt)
  await assert.rejects(admin.setSchedulePaused('s', 3, true), changed)
  const due = live.schedule.nextRunAt
  await at(due)
  await assert.rejects(store.dispatchSchedule(fire(due, { expectedRevision: 2 })), changed)
  const [fired, retired] = await Promise.allSettled([
    peer.dispatchSchedule(fire(due, { expectedRevision: 5 })), admin.unregisterSchedule('s', 5),
  ])
  assert.deepEqual(retired.value, { ...tombstone, revision: 6 })
  assert.deepEqual(await restarted.listScheduleDefinitions('s'), [retired.value])
  assert.deepEqual(await store.listSchedules(), [])
  const receipts = await store.listScheduleDeliveries('s'), jobs = await store.listJobs()
  if (fired.status === 'fulfilled') {
    assert.deepEqual(receipts, [fired.value])
    assert.deepEqual(jobs.map(j => [j.id, j.status]), [[fired.value.jobId, 'pending']])
  } else {
    assert.equal(fired.reason.code, changed.code)
    assert.deepEqual([receipts, jobs], [[], []])
  }
})

dispatch('C62', async (t, { store, peer, at }) => {
  const old = new JobLoom({ backend: store }), fresh = scheduler(peer)
  const def = { id: 'cb', intervalSeconds: 1 }, calls = []
  const bind = () => old.registerSchedule(def, () => { calls.push('old') })
  const first = await bind()
  assert.equal(first.revision, 1)
  assert.equal((await bind()).nextRunAt, first.nextRunAt)
  const active = await store.claimScheduleRun(manual)
  await assert.rejects(fresh.unregisterSchedule('cb', 1), { code: 'schedule_already_running' })
  await store.finishScheduleRun(scheduleOwner(active), { status: 'completed' })
  assert.equal((await fresh.unregisterSchedule('cb', 1)).revision, 2)
  await assert.rejects(old.start(AbortSignal.timeout(3000)), { ...changed, message: /start schedule=cb bound=1 observed=2$/ })
  await assert.rejects(bind(), changed)
  await assert.rejects(fresh.declareSchedule({ ...declare('cb'), expectedRevision: 2 }), changed)
  const live = await fresh.registerSchedule(def, () => { calls.push('fresh') }, { expectedRevision: 2 })
  assert.equal(live.revision, 3)
  const started = t.mock.fn()
  await assert.rejects(old.start(AbortSignal.timeout(3000), started), { ...changed, message: /start schedule=cb bound=1 observed=3$/ })
  assert.equal(started.mock.callCount(), 0)
  await assert.rejects(old.registerSchedule({ ...def, intervalSeconds: 2 }, () => {}), changed)
  await assert.rejects(old.triggerScheduleNow('cb'), changed)
  await at(live.nextRunAt)
  assert.equal(await old.tick(), 0)
  assert.equal(await fresh.tick(), 1)
  assert.deepEqual(calls, ['fresh'])
  assert.deepEqual((await store.listScheduleRuns('cb')).map(x => x.scheduledFor), [live.nextRunAt, undefined])
  assert.deepEqual(await peer.listJobs(), [])
})

dispatch('C61', async (t, f) => {
  const { store, peer } = f, app = scheduler(store)
  const due = await seedDue(t, f, [declare('first'), declare('last')])
  const fired = await peer.dispatchSchedule(fire(due, { scheduleId: 'first' }))
  await app.unregisterSchedule('first', 1)
  await app.unregisterSchedule('last', 1)
  await assert.rejects(peer.dispatchSchedule(fire(due, { scheduleId: 'last' })), changed)
  assert.deepEqual(await store.listScheduleDeliveries('last'), [])
  assert.deepEqual(await store.listScheduleDeliveries('first'), [fired])
  assert.deepEqual((await peer.listJobs()).map(j => [j.id, j.status]), [[fired.jobId, 'pending']])
  await f.at(fired.startedAt + 2)
  assert.equal((await peer.cleanup({ scheduleRunsMs: 1 })).scheduleRuns, 1)
  assert.deepEqual(await peer.listScheduleDeliveries('first'), [])
  const tombstone = await store.getDispatchState('first')
  assert.equal(tombstone.lastScheduledFor, due)
  assert.equal(tombstone.target, undefined)
  if (f.controlled) await f.at(due - 20000)
  const recreated = await app.declareSchedule({ ...declare('first'), expectedRevision: 2 })
  assert.ok(recreated.schedule.nextRunAt > due)
  if (f.controlled) assert.equal(recreated.schedule.nextRunAt, due + 10000)
  const pair = await Promise.allSettled([
    app.declareSchedule({ ...declare('first'), expectedRevision: 3 }), peer.unregisterSchedule('first', 3),
  ])
  assert.deepEqual(pair.filter(r => r.status === 'rejected').map(r => r.reason.code), [changed.code])
  assert.equal((await peer.getDispatchState('first')).revision, 4)
  const max = await seedMaxRevision(t, f, 'limit')
  const original = await peer.getDispatchState('limit')
  await assert.rejects(app.setSchedulePaused('limit', max, true), changed)
  await assert.rejects(app.declareSchedule({ ...declare('limit'), expectedRevision: max }), changed)
  await assert.rejects(app.unregisterSchedule('limit', max), changed)
  assert.deepEqual(await peer.getDispatchState('limit'), original)
}, 'both retirement orders, cleaned high water and revision exhaustion')

// Explain the actual second-page statement and its bindings, not a separate
// sample query that might omit the active filters or tuple collation.
async function checkSeek(f, rows, redis, memory) {
  if (f.controlled) {
    assert.equal(memory.mock.callCount(), 3)
    assert.deepEqual(memory.mock.calls[1].result, ['s0064', 's0065'])
  } else if (f.name === 'redis') {
    const calls = redis.mock.calls.filter(c => c.arguments[0] === 'list_due_schedules')
    assert.equal(calls.length, 3)
    assert.equal(calls[1].arguments[1].after_id, 's0063')
    assert.equal(calls[1].arguments[1].limit, 64)
  } else {
    const call = rows.mock.calls.find(c => c.arguments[0].includes('AND (next_run_at,'))
    const [sql, values] = call.arguments
    assert.doesNotMatch(sql, /OFFSET/i)
    if (f.name === 'postgres') {
      // A tiny final page may legitimately use Bitmap Index + Sort. Add
      // 17k equal-time predecessors to expose a seek that only filters IDs.
      const db = await f.pool.connect()
      try {
        await db.query('BEGIN')
        const table = f.schema + '.suite_schedules'
        await db.query('INSERT INTO ' + table + ' (id,name,interval_seconds,next_run_at,updated_at)' +
          " SELECT CASE WHEN n<=17000 THEN 'a' ELSE 'z' END||n,'test',10,$1,$1 FROM generate_series(1,17003) n",
        [values[1]])
        await db.query('ANALYZE ' + table)
        const [row] = await new PGConnection(db).query('EXPLAIN (ANALYZE,FORMAT JSON) ' + sql, values)
        const plan = row['QUERY PLAN'][0].Plan
        assert.equal(plan['Actual Rows'], 3)
        const rendered = JSON.stringify(plan)
        assert.match(rendered, /idx_suite_schedules_seek/)
        assert.match(rendered, /Index Cond.*ROW\(next_run_at.*id.*>/)
        assert.doesNotMatch(rendered, /"Node Type":"(?:Incremental )?Sort"/)
      } finally {
        await db.query('ROLLBACK')
        db.release()
      }
    } else {
      const { DatabaseSync } = await import('node:sqlite')
      const db = new DatabaseSync(f.path, { readOnly: true })
      try {
        const plan = db.prepare('EXPLAIN QUERY PLAN ' + sql).all(...values)
        assert.match(JSON.stringify(plan), /SEARCH .*idx_suite_schedules_seek/)
        assert.doesNotMatch(JSON.stringify(plan), /TEMP B-TREE/)
      } finally { db.close() }
    }
  }
}

dispatch('C63', async (t, f, vector) => {
  const { store } = f, state = vector.initial_state
  const id = n => 's' + String(n).padStart(4, '0')
  const calendar = n => ({ id: id(n), intervalSeconds: 10 })
  const future = await store.now() + state.future_at_ms
  for (let i = 0; i < state.future_count; i += 16) {
    await Promise.all(Array.from({ length: 16 }, (_, j) => store.upsertSchedule(calendar(66 + i + j), future)))
  }
  const allowed = id(65), app = scheduler(store, { authorizeDispatch: request => request.id === allowed })
  const start = await seedDue(t, f, [...Array.from({ length: 22 }, (_, n) => declare(id(n + 20))), declare(allowed)])
  let calls = 0
  for (let i = 0; i <= 64; i++) {
    if (i >= 20 && i < 42) continue
    await store.upsertSchedule(calendar(i), start)
    if (i >= 42) {
      await app.registerSchedule(calendar(i), () => { calls++ })
      if (i < 64) await store.claimScheduleRun({ ...manual, scheduleId: id(i) })
    }
  }
  const list = t.mock.method(store, 'listSchedules'), due = t.mock.method(store, 'listDueSchedules')
  const clocks = t.mock.method(store, 'now'), pages = []
  const rows = t.mock.method(Session.prototype, 'rows'), exec = t.mock.method(Session.prototype, 'exec')
  const redis = t.mock.method(Remote.prototype, 'call')
  const memory = t.mock.method(DueIndex.prototype, 'page')
  const pg = t.mock.method(Client.prototype, 'query')
  const count = () => f.name === 'postgres' ? pg.mock.callCount() :
    rows.mock.callCount() + exec.mock.callCount() + redis.mock.callCount()
  for (const step of vector.steps.filter(s => s.op === 'tick')) {
    const before = count(), times = clocks.mock.callCount()
    assert.equal(await app.tick(), step.expect.dispatched)
    assert.equal(list.mock.callCount(), 0)
    assert.equal(due.mock.callCount(), pages.length + 1)
    const call = due.mock.calls.at(-1), records = await call.result, [query] = call.arguments
    assert.equal(query.limit, state.page_size)
    assert.equal(records.length, step.expect.due_rows)
    assert.ok(records.every(row => row.nextRunAt === start))
    if (step.expect.first_id) assert.equal(records[0].id, step.expect.first_id)
    if (step.expect.last_id) assert.equal(records.at(-1).id, step.expect.last_id)
    if (pages.length === 1) {
      assert.equal(query.cutoff, due.mock.calls[0].arguments[0].cutoff)
      assert.deepEqual(query.after, { ms: start, id: id(63) })
    } else assert.equal(query.after, undefined)
    const clockReads = clocks.mock.callCount() - times
    assert.equal(clockReads, pages.length === 1 ? 2 : 1)
    if (!step.expect.dispatched) assert.equal(count() - before, { memory: 0, sqlite: 1, postgres: 2, redis: 2 }[f.name])
    pages.push({ rows: records.length, pages: 1, clocks: clockReads, statements: count() - before })
  }
  t.diagnostic(f.name + ' bounded schedule discovery ' + JSON.stringify(pages))
  await checkSeek(f, rows, redis, memory)
  assert.equal(calls, 1)
  assert.equal((await store.listScheduleDeliveries(allowed)).length, 1)
  const serve = createFetchHandler(app)
  const response = await serve(new Request('https://example.test/api/v1/schedules'))
  assert.equal(response.status, 200)
  const { schedules } = await response.json()
  assert.equal(schedules.length, state.future_count + 66)
  assert.ok(schedules.slice(66).every(r => r.next_run_at === new Date(future).toISOString() && !r.last_run_at))
  assert.equal(list.mock.callCount(), 1)
})

dispatch('C63', async (t, f) => {
  const { store, peer } = f
  const app = scheduler(store, { schedulePageSize: 2, authorizeDispatch: () => false })
  const start = await seedDue(t, f, ['b', 'c', 'd', 'e'].map(id => declare(id)))
  await store.upsertSchedule({ id: 'a', intervalSeconds: 10 }, start)
  await store.pauseSchedule('a')
  const due = t.mock.method(store, 'listDueSchedules')
  const pages = [], expect = async ids => {
    assert.equal(await app.tick(), 0)
    assert.equal(due.mock.callCount(), pages.length + 1)
    const page = await due.mock.calls.at(-1).result
    pages.push(page)
    assert.deepEqual(page.map(r => r.id), ids)
  }
  await expect(['b', 'c'])
  await peer.resumeSchedule('a')
  await expect(['d', 'e'])
  await expect([])
  await expect(['a', 'b'])
  await peer.setSchedulePaused('c', 1, true)
  await peer.unregisterSchedule('d', 1)
  await expect(['e'])
  await peer.setSchedulePaused('c', 2, false)
  await peer.declareSchedule({ ...declare('d'), expectedRevision: 2 })
  await expect(['a', 'b'])
  await expect(['c', 'e'])
  await expect([])
  assert.deepEqual((await peer.listDueSchedules({ cutoff: await peer.now() })).map(s => s.id), ['a', 'b', 'c', 'e'])
}, 'exact page multiples, empty tail and a moved prefix')

dispatch('C64', async (t, f) => {
  const { store, peer } = f, calls = []
  const start = await seedDue(t, f)
  const claim = t.mock.method(store, 'claim'), leader = t.mock.method(store.leader, 'tryAcquire')
  const denied = scheduler(store, { authorizeDispatch: r => r.target.payload.page !== 1 })
  const allowed = scheduler(peer, { authorizeDispatch: r => r.id === 's' && r.target.payload.page === 1 })
  const a = new JobLoom({ backend: store }), b = new JobLoom({ backend: peer })
  for (const [id, app] of [['left', a], ['right', b]]) {
    const def = { id, intervalSeconds: 10 }
    await store.upsertSchedule(def, start)
    await app.registerSchedule(def, () => { calls.push(id) })
  }
  assert.equal(await denied.tick(), 0)
  assert.equal(await a.tick(), 1)
  assert.equal(await b.tick(), 1)
  assert.deepEqual(calls, ['left', 'right'])
  for (const [id, app] of [['west', a], ['east', b]]) {
    const def = { id, intervalSeconds: 10 }
    await store.upsertSchedule(def, start)
    await app.registerSchedule(def, () => { calls.push(id) })
  }
  assert.deepEqual(await Promise.all([a.tick(), b.tick()]), [1, 1])
  assert.deepEqual(calls.slice(2).sort(), ['east', 'west'])
  await assert.rejects(denied.dispatchScheduleNow('s', 1, intent), forbidden)
  assert.equal(await allowed.tick(), 1)
  assert.equal(await allowed.tick(), 0)
  assert.equal((await store.getSchedule('s')).nextRunAt, start + 10000)
  assert.equal((await store.listJobs()).length, 1)
  assert.equal(claim.mock.callCount() + leader.mock.callCount(), 0)

  // Abort and infrastructure errors must not turn an unread suffix into a
  // completed page. The next tick continues *after* the inspected tuple.
  await seedDue(t, f, ['x', 'y', 'z'].map(id => declare(id)))
  const stop = new AbortController()
  const inspected = []
  const restricted = scheduler(store, { authorizeDispatch: ({ id }) => {
    inspected.push(id)
    if (id === 'x') stop.abort()
    return true
  } })
  assert.equal(await restricted.tick(stop.signal), 0)
  assert.deepEqual(inspected, ['x'])
  t.mock.method(store, 'dispatchSchedule', async () => { throw new JobLoomError('backend_unavailable') }, { times: 1 })
  await assert.rejects(restricted.tick(), { code: 'backend_unavailable' })
  assert.deepEqual(inspected, ['x', 'y'])
  assert.equal(await restricted.tick(), 1)
  assert.deepEqual(inspected, ['x', 'y', 'z'])
  assert.deepEqual(await peer.listScheduleDeliveries('y'), [])
  for (const schedulePageSize of [0, 65, 1.5]) assert.throws(() => scheduler(store, { schedulePageSize }), invalid)
})

dispatch('C64', async (t, f) => {
  const { store, peer } = f
  await seedDue(t, f)
  const app = scheduler(store, { authorizeDispatch: async r => {
    assert.equal(r.target.payload.page, 1)
    await peer.declareSchedule({ ...declare('s', { ...fetchTarget, payload: { page: 2 } }), expectedRevision: 1 })
    return true
  } })
  assert.equal(await app.tick(), 0)
  assert.equal((await peer.getDispatchState('s')).revision, 2)
  assert.deepEqual(await peer.listJobs(), [])
  const hidden = new Set(['getDispatchState', 'listDueSchedules', 'declareSchedule', 'dispatchSchedule',
    'unregisterSchedule', 'supportsRunFinish'])
  const legacy = new Proxy(store, { get(target, key) {
    if (hidden.has(key)) return undefined
    const value = target[key]
    return typeof value === 'function' ? value.bind(target) : value
  } })
  const unavailable = { code: 'backend_unavailable' }
  assert.throws(() => scheduler(legacy), unavailable)
  const callbacks = new JobLoom({ backend: legacy, authorizeFinish: () => true })
  assert.equal(typeof legacy.listRunFinishes, 'function')
  const submit = t.mock.method(store, 'submitRun')
  await assert.rejects(callbacks.declareSchedule(declare('unsupported')), unavailable)
  await assert.rejects(callbacks.submitRun({
    taskType: 'work', items: [{}], onFinish: { queue: 'reports', jobType: 'finish' },
  }), unavailable)
  assert.equal(submit.mock.callCount(), 0)
  const upsert = t.mock.method(store, 'upsertSchedule')
  await assert.rejects(callbacks.registerSchedule({ id: 'cb', intervalSeconds: 60 }, () => {}), unavailable)
  assert.equal(upsert.mock.callCount(), 0)
  const entered = Promise.withResolvers(), resume = Promise.withResolvers()
  await seedDue(t, f, [declare('held')])
  const waiting = scheduler(store, { authorizeDispatch: async () => {
    entered.resolve()
    await resume.promise
    return true
  } })
  const tick = waiting.tick()
  await entered.promise
  await waiting.stop()
  resume.resolve()
  assert.equal(await tick, 0)
  assert.deepEqual(await peer.listJobs(), [])
}, 'revision changes during authorization and missing indexed discovery')
