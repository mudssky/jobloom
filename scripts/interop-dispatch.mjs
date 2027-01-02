// The Python peer owns the other database session. These barriers are
// reached after observation/claim, never while holding a storage lock.
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { JobLoom, JobLoomError, nextAfter } from 'jobloom/worker'

async function ready(phase, info = {}) {
  process.stdout.write(JSON.stringify({ phase, ...info }) + '\n')
  const [message] = await once(process.stdin, 'data')
  process.stdin.pause()
  assert.equal(message.toString(), 'go\n')
}

async function race(store) {
  let stats
  // Only count calls made by a real scheduling pass, including skipped rows.
  for (const [method, key] of Object.entries({
    now: 'clock', listDueSchedules: 'pages', listSchedules: 'inventory',
    getSchedule: 'lookup', getDispatchState: 'lookup', dispatchSchedule: 'writes',
  })) {
    const original = store[method].bind(store)
    store[method] = async (...args) => {
      stats[key]++
      const result = await original(...args)
      if (method === 'listDueSchedules') {
        stats.rows = result.length
        stats.first = result[0].id
        stats.last = result.at(-1).id
        stats.cutoff = args[0].cutoff
      }
      return result
    }
  }
  const app = new JobLoom({
    backend: store, schedulerOnly: true,
    authorizeDispatch: async r => {
      if (r.id !== 's0065' || r.revision !== 1 || r.action !== 'schedule') return false
      await ready('race')
      return true
    },
  })
  const ticks = []
  for (let pass = 0; pass < 2; pass++) {
    stats = { clock: 0, pages: 0, inventory: 0, lookup: 0, writes: 0 }
    const won = await app.tick()
    ticks.push({ won, ...stats })
  }
  return { ticks }
}

async function leader(store) {
  let generation
  const acquire = store.leader.tryAcquire.bind(store.leader)
  store.leader.tryAcquire = async (...args) => {
    const guard = await acquire(...args)
    generation = guard?.generation
    return guard
  }
  const app = new JobLoom({
    backend: store, schedulerOnly: true, dispatchLeader: true,
    instanceId: 'successor', schedulerIntervalMs: 1000, leaderTtlMs: 6000,
    authorizeDispatch: async r => {
      if (r.id !== 'handoff') return false
      await ready('leader', { generation, callback: mirror.revision })
      return true
    },
  })
  let calls = 0
  const mirror = await app.registerSchedule({ id: 'mirror', mode: 'leader', intervalSeconds: 3600 }, () => { calls++ })
  const result = { won: await app.tick() }
  assert.equal(calls, 1)
  await app.stop()
  return result
}

async function callbacks(store) {
  let calls = 0
  const app = new JobLoom({ backend: store, instanceId: 'ts' })
  await app.registerSchedule({ id: 'right', intervalSeconds: 3600 }, () => { calls++ })
  // Replace the Python binding without inheriting its callback. Keep the
  // occurrence tied with 'left' so a stale first row cannot poison the page.
  const due = (await store.getSchedule('left')).nextRunAt
  const changed = await store.upsertSchedule({ id: 'binding', intervalSeconds: 7200 }, due, 1)
  await ready('callbacks', { revision: changed.revision })
  assert.equal(await app.tick(), 1)
  const before = (await store.getSchedule('right')).nextRunAt
  await app.triggerScheduleNow('right')
  assert.equal((await store.getSchedule('right')).nextRunAt, before)
  return { calls }
}

async function seal(store, runs) {
  const claim = async queue => {
    const [row] = await store.claim({ workerId: 'ts', queue, limit: 1, acceptedJobTypes: ['item'] })
    assert.equal(row.job.runId, runs[queue])
    return row
  }
  const other = await claim('pair')
  const cancelled = await claim('cancel')
  const stale = await claim('rescue')
  await ready('seal', { until: stale.attempt.executionDeadline })
  await store.complete(other.owner)
  await store.cancelRun(runs.cancel)
  await store.cancelRun(runs.skip)
  assert.equal(await store.expireJobs(64), 1)
  assert.deepEqual(await store.rescueExpiredLeases(), [stale.job.id])
  for (const row of [other, cancelled, stale]) {
    await assert.rejects(store.complete(row.owner), e => e instanceof JobLoomError && e.code === 'fencing_mismatch')
  }
  return { done: true }
}

// Supply foreign work to every selector. Queue names isolate genuinely
// empty queues from nonempty but ineligible ones.
async function queues(store, { fixture }) {
  const work = []
  for (const { strategy } of fixture.backlog) {
    for (const condition of ['backlog', 'empty', 'saturated', 'unsupported', 'paused']) {
      const prefix = strategy + '-' + condition
      for (const name of fixture.queues) {
        const queue = prefix + '-' + name
        if (name === 'a' && condition !== 'backlog') {
          if (condition === 'unsupported') work.push({ queue, jobType: 'absent' })
          if (condition === 'paused') {
            await store.pauseJobType(queue, 'item')
            work.push({ queue, jobType: 'item' })
          }
          if (condition === 'saturated') {
            await store.setResourceLimit({ resourceKey: queue, maxConcurrency: 1 })
            await store.enqueue({ queue: 'held', jobType: 'item', concurrencyKey: queue })
            const held = await store.claim({ queue: 'held', workerId: 'ts', leaseMs: 120000 })
            assert.equal(held.length, 1)
            work.push({ queue, jobType: 'item', concurrencyKey: queue })
          }
          continue
        }
        const count = condition === 'backlog' ? fixture.turns + 2 : 4
        for (let i = 0; i < count; i++) work.push({ queue, jobType: 'item', priority: i })
      }
    }
  }
  assert.equal((await store.enqueueBatch(work)).length, work.length)
  return { seeded: work.length }
}

export async function probe(store, phase) {
  const options = JSON.parse(process.env.JOBLOOM_M9_CASE)
  switch (phase) {
    case 'm9-race': return race(store)
    case 'm9-leader': return leader(store)
    case 'm9-callbacks': return callbacks(store)
    case 'm9-seal': return seal(store, options)
    case 'm9-queues': return queues(store, options)
    case 'm9-calendar': {
      // Python owns the first registration. Rebinding the instant using
      // another alias must not bump its revision or move its cursor.
      const prior = await store.getSchedule('tz-west')
      assert.equal(prior.timezone, 'America/Vancouver')
      assert.equal(nextAfter(prior, options.anchor), prior.nextRunAt)
      const app = new JobLoom({
        backend: store, authorizeDispatch: r => r.id === 'tz-east' && r.timezone === 'Asia/Shanghai',
      })
      const same = await app.registerSchedule({
        id: prior.id, timezone: 'Canada/Pacific', cronExpr: prior.cronExpr,
      }, () => {})
      assert.equal(same.revision, prior.revision)
      assert.equal(same.nextRunAt, prior.nextRunAt)
      const east = await app.declareSchedule({
        id: 'tz-east', expectedRevision: 0, timezone: 'asia/shanghai', intervalSeconds: 1,
        target: { queue: 'clock', jobType: 'fetch' },
      })
      return { west: same.nextRunAt, east: east.schedule.nextRunAt }
    }
    case 'm9-retire': {
      const app = new JobLoom({ backend: store, authorizeDispatch: r => r.id === 's0065' })
      const retired = await app.unregisterSchedule('s0065', 1)
      assert.equal(retired.deleted, true)
      return { revision: retired.revision }
    }
    // Close the response channel without returning either committed result.
    // The caller reconciles through a different SDK instead of retrying.
    case 'm9-drop-manual': {
      const app = new JobLoom({ backend: store, authorizeDispatch: r => r.id === 's0065' })
      await assert.rejects(app.dispatchScheduleNow('s0065', 1, options.intent),
        e => e instanceof JobLoomError && e.code === 'invalid_state_transition')
      await app.dispatchScheduleNow('s0065', 3, options.intent)
      return
    }
    case 'm9-drop-complete': {
      const [last] = await store.claim({ queue: 'lost', workerId: 'ts' })
      await store.complete(last.owner)
      return
    }
    default: throw new Error('unknown M9 phase')
  }
}
