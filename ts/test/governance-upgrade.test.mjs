import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { RedisBackend } from 'jobloom/redis'
import { Layout, Session, verifyLedger } from '../dist/sql/driver.js'
import { PGConnection } from '../dist/sql/pg-driver.js'
import { nativeConnection } from '../dist/sql/sqlite-native.js'
import { changed, controls } from './governance-fixture.mjs'
import { config, fixtureClient, open, redisEnabled } from './redis-fixture.mjs'
import { pgFixture, postgresEnabled, sqliteFixture } from './sql-fixture.mjs'

const initial = '9007199254740993'
const receipt = { jobType: 'fetch', submissionId: 'kept' }

async function afterCutover(store, worker, id, legacyClaim) {
  await store.pauseQueue('default')
  await legacyClaim()
  assert.deepEqual(await worker.claim(controls), [])
  await store.resumeQueue('default')
  const original = await worker.enqueue(receipt)
  assert.equal(original.deduplicated, true)
  assert.equal(original.job.id, id)
  assert.equal(original.job.expiresAt, undefined)
  assert.equal(original.job.executionTimeoutMs, undefined)
  assert.equal(original.job.fencingToken, initial)
  const [claimed] = await worker.claim(controls)
  assert.equal(claimed.job.id, id)
  assert.equal(claimed.job.fencingToken, '9007199254740994')
  assert.equal(claimed.attempt.executionDeadline, undefined)
  assert.equal((await store.getJob(id)).attempts, 1)
}

const digest = bytes => createHash('sha256').update(bytes).digest('hex')

for (const name of postgresEnabled ? ['sqlite', 'postgres'] : ['sqlite']) {
  test(name + ' C56 upgrade 0003, fence a fresh legacy writer and preserve a large receipt', async t => {
    const f = name === 'sqlite' ? await sqliteFixture(t) : await pgFixture(t)
    const naming = { schema: f.schema, tablePrefix: 'legacy_' }
    const layout = new Layout(name, { naming })
    const catalog = ['0001', '0002', '0003'].map(version => {
      const suffix = version === '0001' ? '' : '_' + version
      const bytes = readFileSync(new URL('../contracts/' + name + suffix + '.sql', import.meta.url))
      return { version, checksum: digest(bytes), sql: layout.render(bytes.toString()) }
    })
    const withConnection = async run => {
      if (name === 'postgres') {
        const client = await f.pool.connect()
        try { return await run(new Session(layout, new PGConnection(client))) }
        finally { client.release(true) }
      }
      const { DatabaseSync } = await import('node:sqlite')
      const db = new DatabaseSync(f.path)
      try { return await run(new Session(layout, nativeConnection(db))) }
      finally { db.close() }
    }
    const ledger = q => q.rows('SELECT version,checksum FROM ' + q.t.schema_migrations + ' ORDER BY version LIMIT 4')
    // Exercise the real SDK ledger verifier with the pre-governance catalog,
    // on a fresh connection both before admission and after cutover.
    const legacy = fn => withConnection(async q => {
      verifyLedger(await ledger(q), catalog)
      return fn(q)
    })
    await withConnection(async q => {
      for (const revision of catalog) {
        for (const statement of revision.sql.split(';')) if (statement.trim()) await q.exec(statement)
        await q.change('INSERT INTO ' + q.t.schema_migrations + ' (version,checksum,applied_at) VALUES (?,?,?)',
          [revision.version, revision.checksum, q.stamp(await q.now())])
      }
    })
    await legacy(async q => {
      const now = q.stamp(await q.now())
      await q.change('INSERT INTO ' + q.t.jobs +
        ' (id,queue,job_type,submission_id,fencing_token,run_at,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?)',
      ['legacy_j', 'default', receipt.jobType, receipt.submissionId, initial, now, now, now])
      await q.change('INSERT INTO ' + q.t.resource_limits +
        ' (resource_key,max_concurrency,next_allowed_at,updated_at) VALUES (?,?,?,?)',
      ['resource', 1, q.stamp(await q.now() + 60000), now])
    })
    await assert.rejects(f.open({ naming, readOnly: true }), changed)
    await assert.rejects(f.open({ naming }), changed)
    assert.equal((await withConnection(ledger)).at(-1).version, '0003')
    const operator = await f.open({ naming, autoMigrate: true })
    const worker = await f.open({ naming })
    assert.equal((await withConnection(ledger)).at(-1).version, '0004')
    assert.equal((await worker.getResourceLimit('resource')).nextAllowedAt, undefined)
    await afterCutover(operator, worker, 'legacy_j', () =>
      assert.rejects(legacy(q => q.rows('SELECT id FROM ' + q.t.jobs +
        " WHERE status='pending' ORDER BY priority DESC,run_at,id LIMIT 1" + q.lock(true))), changed))
    const reader = await f.open({ naming, readOnly: true })
    assert.deepEqual(await reader.listQueuePauses(), [])
    assert.deepEqual(await reader.previewDeadJobs(), [])
    await assert.rejects(reader.expireJobs(), { code: 'forbidden' })
  })
}

// When a release fixture is available, verify its exact bytes before running
// the real 0001 dispatcher. Source archives need no Git history: the fallback
// fixture below builds the same 0001 pending record and checks its marker.
const oldPath = process.env.JOBLOOM_TEST_REDIS_0001_SCRIPT
const markerProbe = `
local revision = redis.call('GET', KEYS[1] .. ':v1/version')
if revision and revision ~= '0001' then return '{"error":"invalid_state_transition"}' end
return '{"data":[]}'`

async function legacyRedis(t, opts, dispatch) {
  const raw = await fixtureClient(t, opts), namespace = opts.keyPrefix + ':v1/'
  const id = 'legacy_j'
  if (dispatch) {
    const result = JSON.parse(await raw.eval(dispatch, {
      keys: [opts.keyPrefix], arguments: ['enqueue', JSON.stringify({ id, job_type: 'fetch', submission_id: 'kept' })],
    }))
    assert.equal(result.data.job.id, id)
    const job = JSON.parse(await raw.hGet(namespace + 'jobs', id))
    await raw.hSet(namespace + 'jobs', id, JSON.stringify({ ...job, fencing_token: initial }))
  } else {
    const [seconds, micros] = await raw.sendCommand(['TIME'])
    const now = Number(seconds) * 1000 + Math.floor(Number(micros) / 1000)
    const member = String(now).padStart(14, '0') + id
    const job = {
      id, queue: 'default', job_type: 'fetch', priority: 0, payload_json: '{}', max_attempts: 3,
      submission_id: 'kept', status: 'pending', attempts: 0, fencing_token: initial,
      run_at: now, created_at: now, updated_at: now,
    }
    const queue = namespace + 'q:7:default'
    const tx = raw.multi().set(namespace + 'version', '0001').hSet(namespace + 'jobs', id, JSON.stringify(job))
      .zAdd(namespace + 'queues', { score: 0, value: 'default' })
      .hSet(queue + ':receipts', 'kept', id).hSet(queue + ':counts', 'pending', '1')
    for (const type of ['-', '5:fetch']) {
      tx.zAdd(queue + ':ready:' + type, { score: 0, value: member })
      for (const q of ['-', '7:default']) for (const status of ['-', '7:pending']) {
        tx.zAdd(namespace + 'list:' + q + type + status, { score: 0, value: member })
      }
    }
    await tx.exec()
  }
  assert.equal(await raw.get(namespace + 'version'), '0001')
  raw.destroy()
  return id
}

if (redisEnabled) {
  test('redis C56 offline 0001 upgrade, marker last and fresh legacy script rejected', async t => {
    const opts = config()
    const dispatch = oldPath && readFileSync(oldPath, 'utf8')
    if (dispatch) assert.equal(digest(dispatch), '74ac08a7800e011e98a57c6807d4d42887f1b244543d1ef4230fe63e5b0ed8a9')
    const id = await legacyRedis(t, opts, dispatch)
    const raw = await fixtureClient(t, opts)
    const marker = () => raw.get(opts.keyPrefix + ':v1/version')
    await assert.rejects(RedisBackend.open({ ...opts, readOnly: true }), changed)
    await assert.rejects(RedisBackend.open({ ...opts, fallback: 'fallback_memory' }), changed)
    await assert.rejects(RedisBackend.upgradeStorage({ ...opts, readOnly: true }), { code: 'forbidden' })
    assert.equal(await marker(), '0001')
    for (let n = 1; n <= 3; n++) {
      const result = await RedisBackend.upgradeStorage(opts, 1)
      assert.equal(result.done, n === 3)
      assert.equal(result.version, n === 3 ? '0002' : '0001')
      assert.equal(await marker(), result.version)
      if (!result.done) await assert.rejects(RedisBackend.open(opts), changed)
    }
    const store = await open(t, opts), worker = await open(t, opts)
    await afterCutover(store, worker, id, async () => {
      const legacy = await fixtureClient(t, opts)
      const result = JSON.parse(await legacy.eval(dispatch || markerProbe, {
        keys: [opts.keyPrefix], arguments: ['claim', JSON.stringify({ worker_id: 'legacy' })],
      }))
      assert.deepEqual(result, { error: 'invalid_state_transition' })
    })
    const reader = await open(t, { ...opts, readOnly: true })
    assert.deepEqual(await reader.listQueuePauses(), [])
    assert.deepEqual(await reader.previewDeadJobs(), [])
    await assert.rejects(reader.expireJobs(), { code: 'forbidden' })
  })
}
