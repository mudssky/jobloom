import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { JobLoomOpsClient, validDispatchInputShape } from 'jobloom'
import { createFetchHandler, createReadOnlyHandler, JobLoom } from 'jobloom/worker'
import { declare, dispatch, fetchTarget, finish, forbidden, scheduler, seedDue, seedGeneration } from './dispatch-fixture.mjs'
import { changed, controls } from './governance-fixture.mjs'

const base = 'https://example.test'
const inputs = JSON.parse(readFileSync(new URL('../../spec/v1/conformance/dispatch-inputs.json', import.meta.url), 'utf8'))
const writable = { writes: true, authorize: () => true }
const declaration = { id: 's', expected_revision: 0, queue: 'bulk', job_type: 'fetch', interval_seconds: 5, input: { page: 1 } }
const intent = { id: 's', expected_revision: 1, request_id: 'a'.repeat(32) }
const client = handler => new JobLoomOpsClient(base, { fetch: (url, init) => handler(new Request(url, init)) })

function request(path, method = 'GET', body) {
  return new Request(base + '/api/v1/' + path, {
    method, headers: { 'Content-Type': 'application/json' },
    body: typeof body === 'string' ? body : JSON.stringify(body),
  })
}

function sanitized(raw) {
  assert.doesNotMatch(raw, /"(?:input|payload_json|result_json|metadata_json|dedup_key|concurrency_key|target_json)"\s*:|PRIVATE_/)
}

dispatch('C73', async (t, { store, peer }, vector) => {
  const observations = []
  const app = scheduler(store, {
    authorizeDispatch: r => {
      observations.push([r.subject, r.action, r.target.payload.page])
      return r.target.queue === 'bulk' && r.target.jobType === 'fetch' && r.target.payload.page === 1
    },
  })
  const spies = ['getDispatchState', 'listScheduleDefinitions', 'declareSchedule', 'setSchedulePaused',
    'unregisterSchedule', 'dispatchSchedule'].map(method => t.mock.method(store, method))
  for (const [n, step] of vector.steps.entries()) {
    const handler = createFetchHandler(app, {
      writes: true, authorize: (_, permission) => vector.initial_state.ops.grants[step.actor] === permission,
    })
    const path = step.path.replace('/api/v1/', '').replace('{s}', 's')
    const response = await handler(request(path, step.method, step.body))
    assert.equal(response.status, step.expect.status, step.actor + ' ' + path)
    const raw = await response.text()
    sanitized(raw)
    const data = JSON.parse(raw), row = data.definitions?.[0] ?? data
    for (const key of ['revision', 'deleted', 'outcome', 'kind']) {
      if (key in step.expect) assert.equal(row[key], step.expect[key])
    }
    if (step.expect.error) assert.equal(data.code, step.expect.error)
    if (step.expect.count !== undefined) assert.equal(data.definitions.length, step.expect.count)
    if (n < 5) assert.ok(spies.every(spy => !spy.mock.callCount()))
  }
  assert.equal((await peer.listJobs()).length, 1)
  assert.equal(observations[0][2], 2)
  const readOnly = client(createReadOnlyHandler(peer, () => app.health(), { authorize: () => true }))
  await assert.rejects(readOnly.declareSchedule(declaration), forbidden)
  await assert.rejects(readOnly.setSchedulePaused({ id: 's', expected_revision: 1, paused: true }), forbidden)
  await assert.rejects(readOnly.unregisterSchedule({ id: 's', expected_revision: 1 }), forbidden)
  await assert.rejects(readOnly.dispatchScheduleNow(intent), forbidden)
  assert.deepEqual((await readOnly.listScheduleDefinitions({ id: 's' })).definitions,
    [{ id: 's', kind: 'enqueue', revision: 3, deleted: true }])
  assert.equal((await readOnly.listScheduleDeliveries('s')).deliveries.length, 1)
  const noPolicy = client(createFetchHandler(new JobLoom({ backend: store }), writable))
  await assert.rejects(noPolicy.declareSchedule(declaration), forbidden)
  const serve = createFetchHandler(app, writable), ops = client(serve)
  const create = body => serve(request('schedules/declare', 'POST', body))
  const fresh = { ...declaration, id: 'new' }
  for (const wrong of [{ queue: 'other' }, { job_type: 'other' }, { input: { page: 2 } }]) {
    assert.equal((await create({ ...fresh, ...wrong })).status, 403)
  }
  for (const request_id of ['A'.repeat(32), 'short', 'a'.repeat(33), null]) {
    assert.equal((await serve(request('schedules/dispatch', 'POST', { ...intent, request_id }))).status, 400)
  }
  for (const malformed of [
    { ...fresh, mode: null }, { ...fresh, dedup_key: 'PRIVATE_KEY' }, { ...fresh, input: [] },
    { ...fresh, input: { page: 1, nested: [{ concurrencyKey: 'not-for-ops' }] } },
    JSON.stringify(fresh).replace('"page":1', '"page":2,"page":1'),
    JSON.stringify(fresh).replace('"page":1', ' '.repeat(16384) + '"page":1'),
  ]) assert.equal((await create(malformed)).status, 400)
  assert.deepEqual(await store.listScheduleDefinitions('new'), [])
  assert.equal((await ops.declareSchedule(fresh)).revision, 1)
  await assert.rejects(ops.declareSchedule({ ...fresh, expected_revision: 1, input: { page: 2 } }), forbidden)
  assert.deepEqual(observations.slice(-2), [['current', 'declare', 1], ['proposed', 'declare', 2]])
  assert.equal((await ops.setSchedulePaused({ id: 'new', expected_revision: 1, paused: true })).revision, 2)
  const receipt = await ops.dispatchScheduleNow({ id: 'new', expected_revision: 2, request_id: 'b'.repeat(32) })
  assert.equal(receipt.outcome, 'enqueued')
  assert.equal(receipt.job_status, 'pending')
  assert.equal((await ops.unregisterSchedule({ id: 'new', expected_revision: 2 })).deleted, true)
  await app.declareSchedule(declare('keyed', { ...fetchTarget, concurrencyKey: 'PRIVATE_KEY' }))
  await assert.rejects(ops.declareSchedule({ ...fresh, id: 'keyed', expected_revision: 1 }), changed)
  for (const verb of ['pause', 'resume', 'run']) {
    const res = await serve(request('schedules/keyed/' + verb, 'POST'))
    assert.equal(res.status, 409)
  }
  const original = { id: 'callback', intervalSeconds: 60 }
  await app.registerSchedule(original, async () => 'ok')
  const accepted = await serve(request('schedules/callback/run', 'POST'))
  assert.equal(accepted.status, 202)
  await assert.rejects(ops.dispatchScheduleNow({ ...intent, id: original.id }), changed)
  await assert.rejects(ops.unregisterSchedule({ id: original.id, expected_revision: 1 }), changed)
  await assert.rejects(ops.declareSchedule({ ...fresh, id: original.id, expected_revision: 1 }), changed)
  const raw = '{"page":1, "ids":[9007199254740993,{"note":"}"}]}'
  const body = JSON.stringify({ ...fresh, id: 'precise' }).replace('{"page":1}', raw)
  assert.equal((await create(body)).status, 200)
  assert.equal((await peer.getDispatchState('precise')).target.payload_json, raw)
  sanitized(JSON.stringify(await readOnly.listScheduleDefinitions()))
})

dispatch('C73', async (t, { store, peer }) => {
  // Grant both authorization layers so a policy denial cannot mask a
  // malformed request. The storage boundary must never see a rejected input.
  const authorizeDispatch = t.mock.fn(() => true)
  const serve = createFetchHandler(scheduler(store, { authorizeDispatch }), writable)
  const create = (id, input) => serve(request('schedules/declare', 'POST', { ...declaration, id, input }))
  const writes = t.mock.method(store, 'declareSchedule')
  assert.ok(inputs.invalid.length && inputs.valid.length)
  const { max_depth: depth, max_object_members: width } = inputs.limits
  const wide = n => Object.fromEntries(Array.from({ length: n }, (_, i) => ['k' + i, i]))
  const deep = (n, leaf) => {
    for (let level = n; level > 1; level--) leaf = level % 2 ? [leaf] : { value: leaf }
    return leaf
  }
  const rejected = [wide(width + 1), { nested: [wide(width + 1)] }, deep(depth + 1, null), deep(depth + 1, 1)]
  for (const input of rejected) {
    assert.equal(validDispatchInputShape(input), false)
    assert.throws(() => client(serve).declareSchedule({ ...declaration, input }), TypeError)
  }
  for (const [i, input] of [...inputs.invalid, ...rejected].entries()) {
    const response = await create('invalid-' + i, input)
    assert.equal(response.status, 400, 'dispatch input ' + i)
    assert.equal((await response.json()).code, 'invalid_argument')
  }
  assert.equal(authorizeDispatch.mock.callCount(), 0)
  assert.equal(writes.mock.callCount(), 0)
  assert.deepEqual(await peer.listScheduleDefinitions(), [])
  assert.deepEqual(await peer.listJobs(), [])
  const accepted = [...inputs.valid, wide(width), { nested: [wide(width), wide(width)] },
    { many: Array(width + 1).fill(null) }, deep(depth, null), deep(depth, 1)]
  for (const [i, input] of accepted.entries()) {
    assert.equal(validDispatchInputShape(input), true)
    const response = await create('valid-' + i, input)
    assert.equal(response.status, 200)
    sanitized(await response.text())
  }
  assert.equal(authorizeDispatch.mock.callCount(), accepted.length)
  assert.equal(writes.mock.callCount(), accepted.length)
}, 'shared dispatch input guard runs before declaration')

dispatch('C74', async (t, f) => {
  const { store, peer, at } = f, app = scheduler(store)
  await seedDue(t, f)
  const run = await peer.submitRun({ taskType: 'work', items: [{}], onFinish: finish })
  await seedGeneration(t, f, run.id)
  assert.equal(await app.tick(), 1)
  const [delivery] = await peer.claim({ ...controls, queue: 'bulk' })
  const dead = await store.failOrRetry(delivery.owner, { message: 'PRIVATE_DETAIL' })
  const [member] = await peer.claim(controls)
  await peer.complete(member.owner, { body: 'PRIVATE_RESULT' })
  const controller = client(createFetchHandler(app, { writes: true, authorize: (_, scope) => scope === 'ops:control' }))
  await assert.rejects(controller.listScheduleDeliveries('s'), forbidden)
  await assert.rejects(controller.listRunFinishes(run.id), forbidden)
  const read = createReadOnlyHandler(store, () => app.health(), { authorize: (_, scope) => scope === 'ops:read' })
  const reader = client(async req => {
    const response = await read(req)
    sanitized(await response.clone().text())
    return response
  })
  const [receipt] = (await reader.listScheduleDeliveries('s', { limit: 1 })).deliveries
  assert.equal(receipt.outcome, 'enqueued')
  assert.equal(receipt.job_id, delivery.job.id)
  assert.equal(receipt.job_status, 'dead')
  assert.equal(receipt.trigger_source, 'schedule')
  const history = await reader.listRunFinishes(run.id)
  assert.equal(history.truncated, true)
  assert.equal(history.finishes.length, 16)
  assert.equal(history.finishes[0].terminal_generation, '9007199254740993')
  assert.equal(history.finishes[0].job_status, 'pending')
  assert.equal(history.finishes[1].job_status, null)
  await at(dead.finishedAt + 2)
  assert.equal((await peer.cleanup({ deadMs: 1 })).jobs, 1)
  assert.deepEqual((await reader.listScheduleDeliveries('s')).deliveries, [{ ...receipt, job_status: null }])
  assert.equal((await read(request('runs/' + run.id + '/finishes?limit=1'))).status, 400)
  assert.equal((await peer.getSchedule('s')).consecutiveFailures, 0)

  const target = { ...fetchTarget, dedupKey: 'PRIVATE_DEDUP' }
  await app.declareSchedule(declare('keyed', target))
  const first = await app.dispatchScheduleNow('keyed', 1, 'a'.repeat(32))
  const second = await app.dispatchScheduleNow('keyed', 1, 'b'.repeat(32))
  assert.equal(first.jobId, second.jobId)
  const page = await reader.listScheduleDeliveries('keyed', { limit: 1 })
  assert.ok(page.next_cursor)
  const next = await reader.listScheduleDeliveries('keyed', { limit: 1, cursor: page.next_cursor })
  const rows = [...page.deliveries, ...next.deliveries]
  assert.deepEqual(rows.map(row => row.outcome).sort(), ['deduplicated', 'enqueued'])
  assert.ok(rows.every(row => row.job_id === first.jobId && row.job_status === 'pending'))
  assert.equal(next.next_cursor, undefined)
})

test('Ops client reads original schedules on an old service and rejects malformed dispatch-only projections', async () => {
  const old = new JobLoomOpsClient(base, { fetch: async url => url.endsWith('/schedules') ?
    Response.json({ schedules: [{ id: 'legacy', interval_seconds: 5 }] }) :
    Response.json({ code: 'not_found', message: 'unsupported' }, { status: 404 }) })
  assert.equal((await old.listSchedules()).schedules[0].id, 'legacy')
  await assert.rejects(old.listScheduleDefinitions(), { code: 'not_found' })
  const fake = value => new JobLoomOpsClient(base, { fetch: async () => Response.json(value) })
  const invalid = { code: 'invalid_response' }
  await assert.rejects(fake({ definitions: [{ id: 's', kind: 'enqueue', deleted: true, revision: 1, input: {} }] })
    .listScheduleDefinitions({ id: 's' }), invalid)
  for (const terminal_generation of [1, '01', '9223372036854775808']) {
    const history = { truncated: false, finishes: [{
      run_id: 'r', terminal_generation, status: 'completed', completed_items: 1, total_items: 1,
      failed_items: 0, cancelled_items: 0, finished_at: new Date(0).toISOString(), outcome: 'skipped',
    }] }
    await assert.rejects(fake(history).listRunFinishes('r'), invalid)
  }
  const wrong = { id: 'srun_' + 'b'.repeat(32), schedule_id: 's', revision: 1, job_id: 'j', job_status: null,
    scheduled_for: null, started_at: new Date(0).toISOString(), trigger_source: 'manual', outcome: 'enqueued' }
  await assert.rejects(fake(wrong).dispatchScheduleNow(intent), { code: 'outcome_unknown' })
  await assert.rejects(fake({ deliveries: [wrong] }).listScheduleDeliveries('other'), invalid)
  assert.throws(() => old.declareSchedule({ ...declaration, input: { page: NaN } }), TypeError)
  assert.throws(() => old.dispatchScheduleNow({ ...intent, request_id: 'short' }), TypeError)
})
