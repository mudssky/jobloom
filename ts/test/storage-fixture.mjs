import { MemoryBackend } from 'jobloom/worker'
import { ReadyQueues } from '../dist/worker/ready.js'
import { pgFixture, postgresEnabled, sqliteFixture } from './sql-fixture.mjs'
import { config, inspect, open, redisEnabled } from './redis-fixture.mjs'

export async function fixture(t, name, clock) {
  if (name === 'memory') {
    // Capture private fixture references at heap insertion without giving
    // production callers any token-setting or snapshot-mutation capability.
    const rows = new Map(), push = ReadyQueues.prototype.push
    t.mock.method(ReadyQueues.prototype, 'push', function (job, now) {
      rows.set(job.id, job)
      return push.call(this, job, now)
    })
    const store = new MemoryBackend({ clock })
    return { store, peer: store, rows, seed: (id, token) => { rows.get(id).fencingToken = token } }
  }
  if (name === 'redis') {
    const opts = config(), raw = await inspect(t, opts)
    return {
      opts, raw, store: await open(t, opts), peer: await open(t, opts),
      async seed(id, token) {
        const row = JSON.parse(await raw('HGET', 'jobs', id))
        row.fencing_token = token
        await raw('HSET', 'jobs', id, JSON.stringify(row))
      },
    }
  }
  if (name === 'postgres') {
    const f = await pgFixture(t), { pool, schema } = f
    return { ...f, seed: (id, token) =>
      pool.query('UPDATE ' + schema + '.suite_jobs SET fencing_token=$1 WHERE id=$2', [token, id]) }
  }
  const { DatabaseSync } = await import('node:sqlite')
  const f = await sqliteFixture(t), { path } = f
  return { ...f, seed(id, token) {
    const db = new DatabaseSync(path)
    try { db.prepare('UPDATE suite_jobs SET fencing_token=? WHERE id=?').run(BigInt(token), id) }
    finally { db.close() }
  } }
}

export const names = ['memory', 'sqlite']
if (postgresEnabled) names.push('postgres')
if (redisEnabled) names.push('redis')
