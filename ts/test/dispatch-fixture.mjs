import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { parse } from 'yaml'
import { JobLoom } from 'jobloom/worker'
import { DueIndex } from '../dist/worker/due-index.js'
import { MemoryFinishes } from '../dist/worker/memory-finishes.js'
import { setup } from './governance-fixture.mjs'
import { fixtureClient } from './redis-fixture.mjs'
import { names } from './storage-fixture.mjs'

const vectors = parse(readFileSync(new URL('../../spec/v1/conformance/scenarios.yaml', import.meta.url), 'utf8'))
export const fetchTarget = { queue: 'bulk', jobType: 'fetch', payload: { page: 1 } }
export const finish = { queue: 'reports', jobType: 'summarize', payload: { format: 'brief' } }
export const declare = (id = 's', target = fetchTarget) => ({ id, expectedRevision: 0, intervalSeconds: 10, target })
export const scheduler = (backend, options) => new JobLoom({ backend, authorizeDispatch: () => true, ...options })
export const fire = (scheduledFor, more) => ({
  scheduleId: 's', expectedRevision: 1, triggerSource: 'schedule', instanceId: 'a',
  scheduledFor, nextRunAt: scheduledFor + 10000, ...more,
})
export const forbidden = { code: 'forbidden' }

export function dispatch(code, run, title) {
  const vector = vectors.scenarios.find(v => v.id.startsWith(code + '_'))
  assert.ok(['dispatch', 'dispatch_durable'].includes(vector.suite))
  for (const name of names) {
    if (!vector.applies_to.includes(name)) continue
    test(name + ' ' + code + ' ' + (title ?? vector.id.slice(4).replaceAll('_', ' ')), { timeout: 90000 }, async t => {
      if (code === 'C76') return run(t, name, vector)
      return run(t, await setup(t, name), vector)
    })
  }
}

async function sqlite(f, action) {
  const { DatabaseSync } = await import('node:sqlite')
  const db = new DatabaseSync(f.path)
  try { action(db) } finally { db.close() }
}

// Definitions are created through the real store (which rejects past first
// ticks). Only initial fixtures may move the due index back for missed ticks.
export async function seedDue(t, f, definitions = [declare()], elapsed = 0) {
  const now = await f.store.now(), due = f.controlled ? now + 1 : now - elapsed
  const initial = f.controlled ? due : now + 60000
  for (const def of definitions) await f.store.declareSchedule(def, initial)
  const ids = definitions.map(d => d.id)
  if (f.controlled) await f.at(due + elapsed)
  if (f.name === 'postgres') await f.pool.query('UPDATE ' + f.schema +
    '.suite_schedules SET next_run_at=$1 WHERE id=ANY($2)', [new Date(due), ids])
  if (f.name === 'sqlite') await sqlite(f, db => {
    const update = db.prepare('UPDATE suite_schedules SET next_run_at=? WHERE id=?')
    for (const id of ids) update.run(due, id)
  })
  if (f.name === 'redis') {
    const raw = await fixtureClient(t, f.opts), prefix = f.opts.keyPrefix + ':v1/'
    const key = prefix + 'schedules', index = key + ':due', tx = raw.multi()
    const member = (ms, id) => String(ms).padStart(14, '0') + id
    for (const id of ids) {
      const row = JSON.parse(await raw.hGet(key, id))
      tx.zRem(index, member(row.next_run_at, id)).zAdd(index, { score: 0, value: member(due, id) })
        .hSet(key, id, JSON.stringify({ ...row, next_run_at: due }))
    }
    await tx.exec()
  }
  return due
}

/** One previously edited definition at the revision ceiling. */
export async function seedMaxRevision(t, f, id) {
  const revision = 2147483647
  if (f.controlled) {
    const original = DueIndex.prototype.update
    t.mock.method(DueIndex.prototype, 'update', function (row) {
      row.revision = revision
      return original.call(this, row)
    }, { times: 1 })
  }
  await f.store.declareSchedule(declare(id))
  if (f.name === 'postgres') await f.pool.query('UPDATE ' + f.schema +
    '.suite_schedules SET revision=$1 WHERE id=$2', [revision, id])
  if (f.name === 'sqlite') await sqlite(f, db => {
    db.prepare('UPDATE suite_schedules SET revision=? WHERE id=?').run(revision, id)
  })
  if (f.name === 'redis') {
    const raw = await fixtureClient(t, f.opts), key = f.opts.keyPrefix + ':v1/schedules'
    const row = JSON.parse(await raw.hGet(key, id))
    await raw.hSet(key, id, JSON.stringify({ ...row, revision }))
  }
  return revision
}

// Arrange a realistic retained window without iterating 2^53 dead retries.
// The next seal and all subsequent reads, trims and cleanup are production code.
export async function seedGeneration(t, f, id, previous = '9007199254740992') {
  // Exercise a genuine reopen so the member budget and parent start time
  // agree with the historical summaries. Old follow-up Jobs are not owned
  // by the reopened source and may already have been cleaned independently.
  const [prior] = await f.store.claim({ workerId: 'prior' })
  assert.equal(prior.job.runId, id)
  await f.store.failOrRetry(prior.owner, { message: 'prior' })
  await f.peer.retryDeadJob(prior.job.id)
  const [summary] = (await f.store.listRunFinishes(id)).finishes
  const removed = await f.store.cancelJob(summary.jobId)
  await f.at(removed.finishedAt + 2)
  await f.store.cleanup({ jobsMs: 1 })
  assert.equal((await f.store.getRun(id)).status, 'running')
  const now = await f.store.now()
  const generations = Array.from({ length: 16 }, (_, i) => (BigInt(previous) - BigInt(i)).toString())
  if (f.controlled) {
    const original = MemoryFinishes.prototype.seal
    t.mock.method(MemoryFinishes.prototype, 'seal', function (run) {
      assert.equal(run.id, id)
      run.terminalGeneration = previous
      this.rows.length = 0
      for (const terminalGeneration of generations) this.rows.push({
        runId: id, terminalGeneration, status: 'failed', totalItems: 1, completedItems: 0,
        failedItems: 1, cancelledItems: 0, finishedAt: now, outcome: 'enqueued', jobId: 'gone_' + terminalGeneration,
      })
      return original.call(this, run)
    }, { times: 1 })
  } else if (f.name === 'redis') {
    const raw = await fixtureClient(t, f.opts), prefix = f.opts.keyPrefix + ':v1/'
    const run = JSON.parse(await raw.hGet(prefix + 'runs', id))
    await raw.multi().hSet(prefix + 'runs', id, JSON.stringify({ ...run, terminal_generation: previous }))
      .del(prefix + 'run:finishes:' + id).rPush(prefix + 'run:finishes:' + id, generations.map(g => JSON.stringify({
        run_id: id, terminal_generation: g, status: 'failed', total_items: 1, completed_items: 0,
        failed_items: 1, cancelled_items: 0, finished_at: now, outcome: 'enqueued', job_id: 'gone_' + g,
      }))).exec()
  } else if (f.name === 'postgres') {
    const table = f.schema + '.suite_'
    await f.pool.query('UPDATE ' + table + 'runs SET terminal_generation=$1 WHERE id=$2', [previous, id])
    await f.pool.query('DELETE FROM ' + table + 'run_finishes WHERE run_id=$1', [id])
    await f.pool.query('INSERT INTO ' + table + "run_finishes SELECT $1,g,'failed',1,0,1,0,$2,'gone_'||g " +
      'FROM unnest($3::bigint[]) g', [id, new Date(now), generations])
  } else await sqlite(f, db => {
    db.prepare('UPDATE suite_runs SET terminal_generation=? WHERE id=?').run(BigInt(previous), id)
    db.prepare('DELETE FROM suite_run_finishes WHERE run_id=?').run(id)
    const insert = db.prepare("INSERT INTO suite_run_finishes VALUES (?,?,'failed',1,0,1,0,?,?)")
    for (const g of generations) insert.run(id, BigInt(g), now, 'gone_' + g)
  })
}
