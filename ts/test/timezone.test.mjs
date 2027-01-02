import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import test from 'node:test'
import { JobLoomOpsClient, normalizeTimezone, scheduleTimezones, validCronExpression } from 'jobloom'
import { createFetchHandler, nextAfter } from 'jobloom/worker'
import { DueIndex } from '../dist/worker/due-index.js'
import { declare, fire, forbidden, scheduler, seedDue } from './dispatch-fixture.mjs'
import { changed, invalid, setup } from './governance-fixture.mjs'
import { fixtureClient } from './redis-fixture.mjs'
import { names } from './storage-fixture.mjs'

const vectors = JSON.parse(readFileSync(new URL('../../spec/v1/conformance/timezones.json', import.meta.url)))
const base = 'https://example.test'
const wire = { id: 'wire', expected_revision: 0, interval_seconds: 10, queue: 'bulk', job_type: 'fetch', input: {} }

test('C28 canonical names and calendar rules work without host ICU or a local zone database', t => {
  const rules = JSON.parse(readFileSync(new URL('../contracts/timezone-rules.json', import.meta.url)))
  assert.equal(rules.version, vectors.version)
  assert.deepEqual(scheduleTimezones, Object.keys(rules.zones).sort())
  assert.ok(Object.isFrozen(scheduleTimezones))
  t.mock.method(Intl, 'DateTimeFormat', () => { throw new Error('no ICU') })
  for (const [alias, name] of Object.entries(vectors.names)) assert.equal(normalizeTimezone(alias), name)
  for (const name of scheduleTimezones) assert.equal(normalizeTimezone(name.toUpperCase()), name)
  for (const timezone of [...vectors.invalid, '', 'utc ', 'constructor', null, 0]) {
    assert.equal(normalizeTimezone(timezone), undefined)
    for (const calendar of [{ intervalSeconds: 1 }, { cronExpr: '* * * * *' }]) {
      assert.throws(() => nextAfter({ id: 's', timezone, ...calendar }, 0), invalid)
    }
  }
  assert.equal(nextAfter({ id: 's', intervalSeconds: 1 }, 0), 1000)
  const require = createRequire(import.meta.url)
  const file = require.resolve('../contracts/timezone-rules.json')
  assert.equal(nextAfter({ id: 's', timezone: 'Asia/Shanghai', intervalSeconds: 1 }, 0), 1000)
  assert.equal(nextAfter({ id: 's', timezone: 'UTC', cronExpr: '* * * * *' }, 0), 60000)
  assert.equal(require.cache[file], undefined)
  for (const cronExpr of [...vectors.invalid_cron, ' '.repeat(4096) + '* * * * *']) {
    assert.equal(validCronExpression(cronExpr), false)
    assert.throws(() => nextAfter({ id: 's', cronExpr }, 0), invalid, cronExpr)
  }
  for (const cronExpr of vectors.no_occurrence) {
    assert.equal(validCronExpression(cronExpr), true)
    assert.throws(() => nextAfter({ id: 's', cronExpr }, 0), invalid, cronExpr)
  }
  for (const [timezone, cronExpr, after, expected] of vectors.cron) {
    const cursor = nextAfter({ id: 's', timezone, cronExpr }, Date.parse(after))
    assert.equal(new Date(cursor).toISOString(), expected, timezone)
  }
  // UTC equality at an offset transition, at the cutover, and at a wrapped cycle.
  assert.ok(require.cache[file])
  for (const start of ['2026-03-08T06:59:59.999Z', '2099-12-31T23:59:59.999Z', '2499-12-31T23:59:59.999Z']) {
    const anchor = Date.parse(start)
    assert.equal(nextAfter({ id: 's', timezone: 'America/New_York', cronExpr: '* * * * * *' }, anchor), anchor + 1)
  }
})

test('Ops client sends and compares normalized zones, but never confirms an unrelated calendar', async () => {
  for (const timezone of ['US/Pacific', 'America/Los_Angeles', 'America/New_York', 'CST']) {
    const client = new JobLoomOpsClient(base, { fetch: async (_url, init) => {
      assert.equal(JSON.parse(init.body).timezone, 'America/Los_Angeles')
      return Response.json({
        id: wire.id, kind: 'enqueue', revision: 1, deleted: false, queue: wire.queue, job_type: wire.job_type,
        schedule: { id: wire.id, name: wire.id, timezone, interval_seconds: 10, mode: 'cas',
          allow_concurrent: false, enabled: true, paused: false, consecutive_failures: 0 },
      })
    } })
    const result = client.declareSchedule({ ...wire, timezone: 'us/pacific' })
    if (normalizeTimezone(timezone) === 'America/Los_Angeles') {
      assert.equal((await result).schedule.timezone, 'America/Los_Angeles')
    } else await assert.rejects(result, { code: 'outcome_unknown' })
  }
})

// Simulate pre-catalog rows without exposing a production storage mutation API.
async function legacyRows(t, f) {
  if (f.controlled) {
    const saved = new Map(), update = DueIndex.prototype.update
    t.mock.method(DueIndex.prototype, 'update', function (row) {
      saved.set(row.id, row)
      return update.call(this, row)
    })
    return async (id, zone, cron) => {
      const row = saved.get(id)
      if (zone) row.timezone = zone
      if (cron) row.cronExpr = cron
      return row.timezone
    }
  }
  if (f.name === 'postgres') {
    const table = f.schema + '.suite_schedules'
    return async (id, zone, cron) => {
      if (zone) await f.pool.query('UPDATE ' + table + ' SET timezone=$1,cron_expr=$2 WHERE id=$3', [zone, cron ?? null, id])
      return (await f.pool.query('SELECT timezone FROM ' + table + ' WHERE id=$1', [id])).rows[0].timezone
    }
  }
  if (f.name === 'sqlite') {
    const { DatabaseSync } = await import('node:sqlite')
    const db = new DatabaseSync(f.path)
    t.after(() => db.close())
    return async (id, zone, cron) => {
      if (zone) db.prepare('UPDATE suite_schedules SET timezone=?,cron_expr=? WHERE id=?').run(zone, cron ?? null, id)
      return db.prepare('SELECT timezone FROM suite_schedules WHERE id=?').get(id).timezone
    }
  }
  const client = await fixtureClient(t, f.opts), key = f.opts.keyPrefix + ':v1/schedules'
  return async (id, zone, cron) => {
    const row = JSON.parse(await client.hGet(key, id))
    if (zone) {
      row.timezone = zone
      if (cron) row.cron_expr = cron
      await client.hSet(key, id, JSON.stringify(row))
    }
    return row.timezone
  }
}

for (const name of names) test(name + ' C28 mixed legacy page and canonical policy, storage and Ops', async t => {
  const f = await setup(t, name), { store, peer } = f, raw = await legacyRows(t, f)
  const events = [], approvals = [], calls = []
  const app = scheduler(store, {
    observe: event => { events.push(event) },
    authorizeDispatch: r => { approvals.push([r.subject, r.action, r.id, r.timezone]); return true },
  })
  const serve = createFetchHandler(app, { writes: true, authorize: () => true })
  const client = new JobLoomOpsClient(base, { fetch: (url, init) => serve(new Request(url, init)) })
  for (const timezone of vectors.invalid) {
    await assert.rejects(app.registerSchedule({ id: 'bad', intervalSeconds: 1, timezone }, () => {}), invalid)
    await assert.rejects(app.declareSchedule({ ...declare('bad'), timezone }), invalid)
    assert.throws(() => client.declareSchedule({ ...wire, timezone }), TypeError)
    const response = await serve(new Request(base + '/api/v1/schedules/declare', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ...wire, timezone }),
    }))
    assert.equal(response.status, 400)
  }
  const valid = '15-59/20 9 * * 1-5', legacy = '15/20 9 * * 1-5'
  const bad = { ...wire, interval_seconds: undefined, cron_expr: legacy }
  const rejectCron = async expected_revision => {
    const body = { ...bad, expected_revision }
    assert.throws(() => client.declareSchedule(body), TypeError)
    const response = await serve(new Request(base + '/api/v1/schedules/declare', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
    }))
    assert.equal(response.status, 400)
  }
  await rejectCron(0)
  await assert.rejects(app.registerSchedule({ id: 'bad', cronExpr: legacy }, () => {}), invalid)
  await assert.rejects(app.declareSchedule({ ...declare('bad'), intervalSeconds: undefined, cronExpr: legacy }), invalid)
  assert.deepEqual(approvals, [])
  assert.deepEqual(await peer.listSchedules(), [])
  const cron = { ...declare('d'), intervalSeconds: undefined, cronExpr: valid }
  const due = await seedDue(t, f, [declare('a'), cron, declare('z')])
  const cb = { id: 'b', intervalSeconds: 60, timezone: 'US/Pacific' }
  const alias = { ...cb, id: 'c' }
  for (const def of [cb, alias, { id: 'e', cronExpr: valid, timezone: 'US/Pacific' }]) {
    await store.upsertSchedule(def, due)
    assert.equal(await raw(def.id), 'America/Los_Angeles')
    await app.registerSchedule(def, () => { calls.push(def.id) })
  }
  await raw('a', 'CST')
  await raw('b', 'Legacy/Unknown')
  await raw('c', 'US/Pacific')
  await raw('d', 'UTC', legacy)
  await raw('e', 'UTC', legacy)
  await raw('z', 'aSiA/cALcuTTA')
  const expected = ['CST', 'Legacy/Unknown', 'America/Los_Angeles', 'UTC', 'UTC', 'Asia/Kolkata']
  assert.deepEqual((await peer.listSchedules()).map(r => r.timezone), expected)
  assert.deepEqual((await client.listSchedules()).schedules.map(r => r.timezone), expected)
  assert.deepEqual((await client.listScheduleDefinitions()).definitions.map(r => r.schedule.timezone), expected)
  assert.equal((await store.getDispatchState('z')).timezone, 'Asia/Kolkata')
  assert.equal((await peer.getSchedule('c')).timezone, 'America/Los_Angeles')
  assert.equal(await raw('z'), 'aSiA/cALcuTTA')
  assert.equal(await raw('c'), 'US/Pacific')
  const rebound = await peer.upsertSchedule({ ...alias, timezone: 'America/Los_Angeles' }, due + 60000)
  assert.equal(rebound.revision, 1)
  assert.equal(rebound.nextRunAt, due)
  assert.equal(rebound.timezone, 'America/Los_Angeles')
  await assert.rejects(app.triggerScheduleNow('b'), changed)
  await assert.rejects(scheduler(peer).triggerScheduleNow('b'), changed)
  await assert.rejects(app.dispatchScheduleNow('a', 1, 'a'.repeat(32)), changed)
  await assert.rejects(peer.dispatchSchedule(fire(due, { scheduleId: 'a' })), changed)
  await assert.rejects(app.triggerScheduleNow('e'), changed)
  await assert.rejects(app.dispatchScheduleNow('d', 1, 'd'.repeat(32)), changed)
  await assert.rejects(peer.dispatchSchedule(fire(due, { scheduleId: 'd' })), changed)
  assert.deepEqual(approvals, [])
  events.length = 0 // count only automatic sweep diagnostics
  assert.equal(await app.tick(), 2)
  assert.deepEqual(calls, ['c'])
  assert.deepEqual(approvals, [['current', 'schedule', 'z', 'Asia/Kolkata']])
  assert.deepEqual(events.filter(e => e.kind === 'error'), Array(4).fill({ kind: 'error', code: changed.code }))
  for (const id of ['a', 'b', 'd', 'e']) {
    const row = await peer.getSchedule(id)
    if (id === 'd' || id === 'e') assert.equal(row.cronExpr, legacy)
    assert.equal(row.revision, 1)
    assert.equal(row.nextRunAt, due)
    assert.deepEqual(await peer.listScheduleRuns(id), [])
  }
  assert.equal((await peer.listJobs()).length, 1)
  const definition = await client.declareSchedule({ ...wire, timezone: 'europe/kiev' })
  await rejectCron(1)
  assert.equal((await peer.getSchedule('wire')).revision, 1)
  assert.equal(definition.schedule.timezone, 'Europe/Kyiv')
  assert.equal(await raw('wire'), 'Europe/Kyiv')
  assert.deepEqual(approvals.at(-1), ['proposed', 'declare', 'wire', 'Europe/Kyiv'])
  const replacement = { ...declare('a'), expectedRevision: 1, timezone: 'asia/shanghai' }
  const deny = scheduler(store, { authorizeDispatch: r => r.subject === 'proposed' })
  await assert.rejects(deny.declareSchedule(replacement), forbidden)
  await assert.rejects(deny.setSchedulePaused('a', 1, true), forbidden)
  await assert.rejects(deny.unregisterSchedule('a', 1), forbidden)
  const denyNew = scheduler(store, { authorizeDispatch: r => r.subject === 'current' })
  await assert.rejects(denyNew.declareSchedule(replacement), forbidden)
  assert.equal(await raw('a'), 'CST')
  assert.equal((await app.declareSchedule(replacement)).revision, 2)
  assert.deepEqual(approvals.slice(-2), [
    ['current', 'declare', 'a', 'CST'], ['proposed', 'declare', 'a', 'Asia/Shanghai'],
  ])
  await raw('wire', 'Legacy/Zone')
  const paused = await client.setSchedulePaused({ id: 'wire', expected_revision: 1, paused: true })
  assert.equal(paused.schedule.timezone, 'Legacy/Zone')
  assert.equal(paused.revision, 2)
  await assert.rejects(client.unregisterSchedule({ id: 'wire', expected_revision: 1 }), changed)
  const retired = await client.unregisterSchedule({ id: 'wire', expected_revision: 2 })
  assert.equal(retired.deleted, true)
  assert.deepEqual(approvals.slice(-2), [
    ['current', 'set_paused', 'wire', 'Legacy/Zone'], ['current', 'unregister', 'wire', 'Legacy/Zone'],
  ])
  const repaired = await app.registerSchedule(cb, () => {}, { expectedRevision: 1 })
  assert.equal(repaired.revision, 2)
  assert.equal(repaired.timezone, 'America/Los_Angeles')
  const replaceCron = { ...cron, expectedRevision: 1 }
  const denyLegacy = scheduler(store, { authorizeDispatch: r => r.cronExpr !== legacy })
  await assert.rejects(denyLegacy.declareSchedule(replaceCron), forbidden)
  assert.equal((await app.declareSchedule(replaceCron)).revision, 2)
})
