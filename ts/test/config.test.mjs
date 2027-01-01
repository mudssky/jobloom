import assert from 'node:assert/strict'
import test from 'node:test'
import { JobLoomOpsClient } from '../dist/index.js'
import { createFetchHandler, JobLoom, MemoryBackend } from '../dist/worker.js'
import { sqliteFixture } from './sql-fixture.mjs'

test('C35 dynamic config layered merge and optimistic CAS (memory & sqlite)', async t => {
  const { store: sqliteStore } = await sqliteFixture(t)
  for (const backend of [new MemoryBackend(), sqliteStore]) {
    const app = new JobLoom({ backend, serviceName: 'ingest', instanceId: 'w1' })
    const e1 = await app.upsertConfig({
      scopeType: 'global',
      scopeId: 'default',
      namespace: 'crawler',
      config: { max_pages: 5, timeout_ms: 3000, nested: { a: 1, b: 2 } },
      updatedBy: 'ops',
    })
    assert.equal(e1.revision, 1)
    assert.equal(e1.updatedBy, 'ops')

    await app.upsertConfig({
      scopeType: 'service',
      scopeId: 'ingest',
      namespace: 'crawler',
      config: { max_pages: 10, nested: { b: 3 } },
    })
    await app.upsertConfig({
      scopeType: 'worker',
      scopeId: 'w1',
      namespace: 'crawler',
      config: { timeout_ms: null },
    })
    await assert.rejects(
      app.upsertConfig({
        scopeType: 'global',
        scopeId: 'default',
        namespace: 'crawler',
        config: { max_pages: 6 },
        expectedRevision: 99,
      }),
      { code: 'invalid_state_transition' },
    )
    const eff = await app.getEffectiveConfig('crawler')
    assert.deepEqual(eff.config, { max_pages: 10, nested: { a: 1, b: 3 } })
    assert.equal(await app.deleteConfig('worker', 'w1', 'crawler'), true)
  }
})

test('C36 schema validation and mandatory secret-key rejection', async () => {
  const app = new JobLoom({ backend: new MemoryBackend() })
  await assert.rejects(app.registerConfigSchema('runtime', { type: 'object' }), { code: 'invalid_argument' })
  await app.registerConfigSchema('crawler', {
    type: 'object',
    additionalProperties: false,
    required: ['max_pages'],
    properties: {
      max_pages: { type: 'integer', minimum: 1, maximum: 100 },
      mode: { type: 'string', enum: ['fast', 'polite'] },
    },
  }, 'Crawler settings')

  for (const [namespace, config] of [
    ['crawler', { max_pages: 200 }],
    ['crawler', { max_pages: 10, extra: true }],
    ['crawler', { mode: 'fast' }],
    ['runtime', { local_limit: 0 }],
    ['custom', { api_key: 'plain' }],
    ['custom', { nested: { password: '123' } }],
    ['custom', { cookie: 'sid=abc' }],
    ['custom', { header: 'Bearer tok' }],
    ['custom', { dsn: 'postgres://u:p@localhost/db' }],
  ]) {
    await assert.rejects(
      app.upsertConfig({ scopeType: 'global', scopeId: 'default', namespace, config }),
      { code: 'invalid_argument' },
    )
  }

  await app.upsertConfig({ scopeType: 'global', scopeId: 'default', namespace: 'crawler', config: { max_pages: 20, mode: 'polite' } })
  await app.upsertConfig({ scopeType: 'worker', scopeId: 'w1', namespace: 'crawler', config: { mode: 'fast' } })
  const schemas = await app.listConfigSchemas()
  assert.deepEqual(schemas.map(s => s.namespace), ['crawler', 'runtime'])
})

test('C37 runtime global_limit cap, draining hot reload, and Ops Fetch/Client round-trip', async t => {
  const { store } = await sqliteFixture(t)
  const app = new JobLoom({ backend: store, serviceName: 'svc', concurrency: 2, pollIntervalMs: 20, leaseMs: 300 })

  // 1. Atomic global_limit via Ops client + Fetch handler.
  const handler = createFetchHandler(app, {
    writes: true,
    authorize: () => true,
  })
  const client = new JobLoomOpsClient('http://local.test', { fetch: (url, init) => handler(new Request(url, init)) })
  const written = await client.upsertConfig({
    scope_type: 'queue',
    scope_id: 'default',
    namespace: 'runtime',
    config: { global_limit: 1 },
  })
  assert.equal(written.revision, 1)
  const schemas = await client.listConfigSchemas()
  assert.ok(schemas.schemas.some(s => s.namespace === 'runtime'))

  await store.enqueue({ jobType: 'work' })
  await store.enqueue({ jobType: 'work' })
  const c1 = await store.claim({ workerId: 'w1', queue: 'default', limit: 2 })
  assert.equal(c1.length, 1)
  const c2 = await store.claim({ workerId: 'w2', queue: 'default', limit: 1 })
  assert.equal(c2.length, 0)
  await store.complete(c1[0].owner)
  const c3 = await store.claim({ workerId: 'w2', queue: 'default', limit: 1 })
  assert.equal(c3.length, 1)
  await store.complete(c3[0].owner)

  // 2. Draining hot reload + onConfigChange.
  const seen = []
  app.onConfigChange('crawler', eff => { seen.push(eff.config) })
  let processed = 0
  app.registerJob('work', async () => { processed++ })
  await app.upsertConfig({ scopeType: 'service', scopeId: 'svc', config: { draining: true, local_limit: 1 } })

  const ac = new AbortController()
  const running = app.start(ac.signal)
  try {
    await app.enqueue('work', {})
    await new Promise(r => setTimeout(r, 120))
    assert.equal(processed, 0)
    await app.upsertConfig({ scopeType: 'global', scopeId: 'default', namespace: 'crawler', config: { max_pages: 12 } })
    await app.upsertConfig({ scopeType: 'service', scopeId: 'svc', config: { draining: false, local_limit: 2 } })
    for (let i = 0; i < 40 && (processed < 1 || seen.length < 1); i++) {
      await new Promise(r => setTimeout(r, 50))
    }
    assert.equal(processed, 1)
    assert.deepEqual(seen.at(-1), { max_pages: 12 })
  } finally {
    ac.abort()
    await running
  }
})

test('C38 backend-aware runtime defaults and explicit override', async t => {
  const { store: sqliteStore } = await sqliteFixture(t)
  const mem = new JobLoom({ backend: new MemoryBackend() })
  assert.equal(mem.pollIntervalMs, 250)
  assert.equal(mem.schedulerIntervalMs, 1000)

  const sq = new JobLoom({ backend: sqliteStore })
  assert.equal(sq.pollIntervalMs, 750)
  assert.equal(sq.schedulerIntervalMs, 2000)

  const pgStub = Object.assign(Object.create(MemoryBackend.prototype), new MemoryBackend(), { mode: 'postgres' })
  const pg = new JobLoom({ backend: pgStub })
  assert.equal(pg.pollIntervalMs, 1000)
  assert.equal(pg.schedulerIntervalMs, 2000)

  const redisStub = Object.assign(Object.create(MemoryBackend.prototype), new MemoryBackend(), { mode: 'redis' })
  const rd = new JobLoom({ backend: redisStub })
  assert.equal(rd.pollIntervalMs, 500)
  assert.equal(rd.schedulerIntervalMs, 2000)

  const explicit = new JobLoom({ backend: sqliteStore, pollIntervalMs: 123, schedulerIntervalMs: 456 })
  assert.equal(explicit.pollIntervalMs, 123)
  assert.equal(explicit.schedulerIntervalMs, 456)
})
