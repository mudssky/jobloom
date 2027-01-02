import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { eventually } from './conformance.mjs'
import { JobLoomOpsClient } from '../dist/index.js'
import { createFetchHandler, JobLoom, MemoryBackend } from '../dist/worker.js'
import { redisEnabled, redisFixture } from './redis-fixture.mjs'
import { pgFixture, postgresEnabled, sqliteFixture } from './sql-fixture.mjs'

function configCase(title, run) {
  const fixtures = {
    memory: () => ({ store: new MemoryBackend() }),
    sqlite: sqliteFixture,
    ...(postgresEnabled && { postgres: pgFixture }),
    ...(redisEnabled && { redis: redisFixture }),
  }
  for (const [name, fixture] of Object.entries(fixtures)) {
    test(name + ' ' + title, async t => {
      const { store, peer = store } = await fixture(t)
      assert.equal(store.mode, name)
      await run(store, peer)
    })
  }
}

configCase('C35 dynamic config layered merge and optimistic CAS', async (backend, peer) => {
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

  await app.upsertConfig({ scopeType: 'global', scopeId: 'default', config: { draining: true } })
  for (const [config, expected] of [
    [{}, { draining: true }], [{ draining: null }, {}], [{ draining: false }, { draining: false }],
  ]) {
    await app.upsertConfig({ scopeType: 'queue', scopeId: 'bulk', config })
    assert.deepEqual((await app.getEffectiveConfig('runtime', { queue: 'bulk' })).config, expected)
  }
  await assert.rejects(backend.getConfig('queue', '  ', 'runtime'), { code: 'invalid_argument' })
  await assert.rejects(backend.deleteConfig('global', ' ', 'runtime'), { code: 'invalid_argument' })

  const input = { scopeType: 'queue', scopeId: 'new', config: {}, expectedRevision: 0 }
  const writes = await Promise.allSettled([app.upsertConfig(input), new JobLoom({ backend: peer }).upsertConfig(input)])
  assert.equal(writes.filter(r => r.value?.revision === 1).length, 1)
  assert.equal(writes.filter(r => r.reason?.code === 'invalid_state_transition').length, 1)
})

configCase('C36 schema validation and mandatory secret-key rejection', async backend => {
  const app = new JobLoom({ backend })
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
    ['custom', { dsn: 'postgres://example:***@example.invalid/db' }],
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
  const sample = new URL('../../spec/v1/conformance/runtime-schema.json', import.meta.url)
  assert.deepEqual(schemas[1].schema, JSON.parse(readFileSync(sample, 'utf8')))
  await assert.rejects(backend.upsertConfigSchema('runtime', {}), { code: 'invalid_argument' })
  for (const namespace of ['runtime', 'crawler']) {
    const input = { scopeType: 'global', scopeId: 'default', namespace, config: { max_pages: 101 } }
    await assert.rejects(backend.upsertConfig(input), { code: 'invalid_argument' })
  }
})

configCase('C37 runtime global_limit cap, draining hot reload, and Ops Fetch/Client round-trip', async (store, peer) => {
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
  const c2 = await peer.claim({ workerId: 'w2', queue: 'default', limit: 1 })
  assert.equal(c2.length, 0)
  await store.complete(c1[0].owner)
  const c3 = await peer.claim({ workerId: 'w2', queue: 'default', limit: 1 })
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
    for (let i = 0; i < 40 && (processed < 1 || seen.at(-1)?.max_pages !== 12); i++) {
      await new Promise(r => setTimeout(r, 50))
    }
    assert.equal(processed, 1)
    assert.deepEqual(seen.at(-1), { max_pages: 12 })
  } finally {
    ac.abort()
    await running
  }
})

for (const draining of [null, false]) test('queue releases inherited draining with ' + draining, async () => {
  const backend = new MemoryBackend()
  const app = new JobLoom({ backend, concurrency: 1, pollIntervalMs: 20, leaseMs: 300 })
  await app.upsertConfig({ scopeType: 'global', scopeId: 'default', config: { draining: true } })
  const queue = config => app.upsertConfig({ scopeType: 'queue', scopeId: 'default', config })
  await queue({})
  let processed = 0
  app.registerJob('work', async () => { processed++ })
  const ac = new AbortController()
  const running = app.start(ac.signal)
  try {
    const { job } = await app.enqueue('work', {})
    await eventually(async () => (await app.listWorkers({ status: 'draining' })).length === 1, 'not draining')
    assert.equal((await backend.getJob(job.id)).status, 'pending')
    assert.equal(processed, 0)
    await queue({ draining })
    await eventually(async () => (await backend.getJob(job.id)).status === 'completed', 'queue did not release inherited draining')
    assert.equal(processed, 1)
  } finally {
    ac.abort()
    await running
  }
})

configCase('C38 backend-aware runtime defaults and explicit override', async backend => {
  const app = new JobLoom({ backend })
  const expected = { memory: 250, sqlite: 750, postgres: 1000, redis: 500 }
  assert.equal(app.pollIntervalMs, expected[backend.mode])
  assert.equal(app.schedulerIntervalMs, backend.mode === 'memory' ? 1000 : 2000)
  const explicit = new JobLoom({ backend, pollIntervalMs: 123, schedulerIntervalMs: 456 })
  assert.equal(explicit.pollIntervalMs, 123)
  assert.equal(explicit.schedulerIntervalMs, 456)
  const minimum = app.schedulerIntervalMs * 3
  assert.equal(new JobLoom({ backend, leaderTtlMs: minimum }).schedulerIntervalMs, app.schedulerIntervalMs)
  assert.throws(() => new JobLoom({ backend, leaderTtlMs: minimum - 1 }),
    { code: 'invalid_argument', message: new RegExp('leaderTtlMs.*' + minimum + '.*schedulerIntervalMs') })
  assert.equal(new JobLoom({ backend, leaderTtlMs: 3000, schedulerIntervalMs: 1000 }).schedulerIntervalMs, 1000)
})

test('sqlite local commit interrupts an idle worker without waiting for its poll interval', async t => {
  const { store } = await sqliteFixture(t)
  const app = new JobLoom({ backend: store, pollIntervalMs: 60000 })
  let processed = false
  app.registerJob('wake', async () => { processed = true })
  const claim = t.mock.method(store, 'claim')
  const ac = new AbortController()
  const running = app.start(ac.signal)
  try {
    await eventually(() => claim.mock.callCount() > 0, 'worker did not start')
    assert.deepEqual(await claim.mock.calls[0].result, [])
    await store.enqueue({ jobType: 'wake' })
    await eventually(() => processed, 'committed local enqueue did not wake the worker')
  } finally {
    ac.abort()
    await running
  }
})

test('runtime reloads a replaced layer even at the same revision and interrupts the old poll', async () => {
  const app = new JobLoom({ leaseMs: 450, pollIntervalMs: 60000 })
  const initial = Promise.withResolvers(), processed = Promise.withResolvers()
  app.onConfigChange('runtime', eff => initial.resolve(eff))
  app.registerJob('work', async () => { processed.resolve() })
  const target = { scopeType: 'global', scopeId: 'default' }
  await app.upsertConfig({ ...target, config: { draining: true } })
  await app.enqueue('work', {})
  const ac = new AbortController()
  const running = app.start(ac.signal)
  try {
    assert.equal((await initial.promise).revision, 1)
    await app.deleteConfig('global', 'default')
    const next = await app.upsertConfig({ ...target, config: { draining: false } })
    assert.equal(next.revision, 1)
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('worker remained asleep')), 2000)
      processed.promise.then(() => { clearTimeout(timeout); resolve() })
    })
  } finally {
    ac.abort()
    await running
  }
})

test('nested config validation, sparse patches, and JSON value preservation', async () => {
  const app = new JobLoom()
  for (const schema of [
    { properties: { page: { type: 'integer', minimum: '1' } } },
    { required: [1] },
    { properties: { nested: { properties: { cookie: { type: 'string' } } } } },
    { properties: { proxy: { type: 'string', default: 'redis://:***@example.invalid' } } },
    { properties: { mode: { enum: [] } } },
  ]) {
    await assert.rejects(app.registerConfigSchema('app', schema), { code: 'invalid_argument' })
  }
  const nested = { type: 'object', required: ['count'], properties: { count: { type: 'integer' } } }
  await app.registerConfigSchema('app', { properties: { nested } })
  const target = { scopeType: 'global', scopeId: 'default', namespace: 'app' }
  await assert.rejects(app.upsertConfig({ ...target, config: { nested: {} } }), { code: 'invalid_argument' })
  await app.upsertConfig({ ...target, scopeType: 'worker', scopeId: 'w', config: { nested: {} } })
  for (const n of [NaN, Infinity, undefined]) {
    await assert.rejects(app.upsertConfig({ ...target, config: { n } }), { code: 'invalid_argument' })
  }
  const original = JSON.parse('{"__proto__":{"keep":1},"value":2}')
  await app.upsertConfig({ ...target, config: original })
  const { config } = await app.getEffectiveConfig('app')
  assert.deepEqual(config, original)
  assert.equal(config.keep, undefined)
})

test('config HTTP rejects ambiguous scope, CAS and unbounded input before mutation', async () => {
  const app = new JobLoom()
  const send = createFetchHandler(app, { writes: true, authorize: () => true })
  const post = (body, suffix = '') => send(new Request('http://local.test/api/v1/configs' + suffix, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body,
  }))
  const target = { scope_type: 'global', scope_id: 'default', config: {} }
  for (const fields of [
    { expected_revision: '2' }, { expected_revision: null }, { namespace: '' },
    { namespace: 0 }, { namespace: null }, { config: '{}' }, { config: null }, { updated_by: null },
    { scope_id: '' }, { updated_by: 'x'.repeat(256) }, { updated_by: 0 },
  ]) {
    assert.equal((await post(JSON.stringify({ ...target, ...fields }))).status, 400)
  }
  assert.equal((await post('{"scope_type":"global","scope_id":"default","config":{},"config":{}}')).status, 400)
  assert.equal((await post(JSON.stringify({ ...target, namespace: 'app', config: { text: 'a'.repeat(65536) } }))).status, 400)
  const bytes = new TextEncoder().encode(JSON.stringify({ ...target, namespace: 'app', config: { x: 'v' } }))
  bytes[bytes.lastIndexOf('v'.charCodeAt(0))] = 255
  assert.equal((await post(bytes)).status, 400)
  assert.equal((await send(new Request('http://local.test/api/v1/configs?&'))).status, 400)
  assert.deepEqual(await app.listConfigs(), [])
  const valid = JSON.stringify({ ...target, expected_revision: 0 })
  assert.equal((await post(valid)).status, 200)
  assert.equal((await post(valid)).status, 409)
  assert.equal((await post('{"scope_type":"global","scope_id":"default","namespace":false}', '/delete')).status, 400)
  assert.equal((await app.listConfigs()).length, 1)
})
