import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { parse } from 'yaml'
import { JobLoomOpsClient } from 'jobloom'
import { createFetchHandler, createReadOnlyHandler, JobLoom, JobLoomError, MemoryBackend } from 'jobloom/worker'
import { eventually } from './conformance.mjs'

const base = 'https://example.test/library/_jobloom'
const mount = '/library/_jobloom'
const api = base + '/api/v1/'
const options = { mount, writes: true, authorize: () => true }
const spec = parse(readFileSync(new URL('../../spec/v1/openapi.yaml', import.meta.url), 'utf8'))
const { paths } = spec
const post = (path, body, contentType = 'application/json') =>
  new Request(api + path, { method: 'POST', body, headers: { 'content-type': contentType } })

async function dead(b, queue) {
  const { job } = await b.enqueue({
    queue, jobType: 'fetch', payload: { text: 'PRIVATE_INPUT' }, traceParent: 'PRIVATE_TRACE',
    itemKey: 'PRIVATE_ITEM', dedupKey: 'PRIVATE_KEY', submissionId: 'PRIVATE_RECEIPT', cacheKey: 'PRIVATE_CACHE',
  })
  const [c] = await b.claim({ workerId: 'PRIVATE_WORKER', queue })
  await b.heartbeat(c.owner, 30000, 'PRIVATE_PHASE')
  await b.failOrRetry(c.owner, { code: 'PRIVATE_LABEL', message: 'PRIVATE_MESSAGE' })
  return job.id
}

test('Fetch: real Ops client covers every OpenAPI route, grant, success status and projection', async () => {
  const app = new JobLoom({ serviceName: 'demo' }), b = app.backend
  let settle
  const blocked = new Promise(resolve => { settle = resolve })
  const id = 'scan:房间 #1'
  const initial = await app.registerSchedule({ id, description: 'PRIVATE_DESC', intervalSeconds: 60 },
    async () => { await blocked; return 'PRIVATE_SUMMARY' })
  const single = await dead(b, 'single')
  const batch = await dead(b, 'batch')
  const parent = await app.submitRun({
    taskType: 'fetch', metadata: { private: 'PRIVATE_META' },
    items: [{ itemKey: 'PRIVATE_ITEM', priority: 10 }, {}],
  })
  const [c] = await b.claim({ workerId: 'PRIVATE_WORKER' })
  await b.failOrRetry(c.owner, { message: 'PRIVATE_FAILURE' })
  await b.upsertWorker({
    workerId: 'worker_a', serviceName: 'demo', queues: ['single'], jobTypes: ['fetch'],
    concurrency: 2, metadata: { secret: 'PRIVATE_WORKER_META' }, ttlMs: 30000,
  })

  const grants = []
  const serve = createFetchHandler(app, {
    ...options, authorize: async (request, permission) => { grants.push(permission); return true },
  })
  const success = new Set()
  const client = new JobLoomOpsClient(base, { fetch: async (url, init) => {
    const response = await serve(new Request(url, init))
    assert.equal(response.headers.get('cache-control'), 'no-store')
    assert.equal(response.headers.get('x-content-type-options'), 'nosniff')
    const actual = new URL(url).pathname.slice(mount.length)
    const template = Object.keys(paths).find(pattern =>
      new RegExp('^' + pattern.replace('{id}', '[^/]+') + '$').test(actual))
    const operation = paths[template][init.method.toLowerCase()]
    assert.equal(grants.pop(), operation['x-permission'])
    assert.ok(operation.responses[response.status])
    const raw = await response.clone().text()
    assert.doesNotMatch(raw, /PRIVATE_|payload_json|result_json|last_error_message|error_message|summary|locked_by|active_attempt_id/)
    if (response.ok) success.add(operation.operationId)
    return response
  } })
  assert.equal((await client.health()).service_name, 'demo')
  assert.equal((await client.listSchedules()).schedules[0].id, id)
  assert.equal((await client.pauseSchedule(id)).paused, true)
  const accepted = await client.triggerScheduleNow(id)
  assert.equal(accepted.status, 'running')
  assert.equal(accepted.trigger_source, 'manual')
  assert.equal(accepted.scheduled_for, undefined)
  assert.equal((await client.listScheduleRuns(id)).runs[0].id, accepted.id)
  await assert.rejects(client.triggerScheduleNow(id), { status: 409, code: 'schedule_already_running' })
  settle()
  await eventually(async () => (await b.listScheduleRuns(id))[0].status === 'completed', 'manual callback blocked')
  assert.equal((await client.listScheduleRuns(id)).runs[0].status, 'completed')
  assert.equal((await client.resumeSchedule(id)).next_run_at, new Date(initial.nextRunAt).toISOString())

  assert.equal((await client.listRuns()).runs[0].id, parent.id)
  assert.equal((await client.pauseRun(parent.id)).control_status, 'paused')
  assert.equal((await client.resumeRun(parent.id)).control_status, 'active')
  assert.equal((await client.cancelRun(parent.id)).cancelled_items, 1)
  assert.equal((await client.rerunFailed(parent.id)).total_items, 1)
  assert.equal((await client.cloneRun(parent.id)).total_items, 2)

  const inventory = await client.listJobs({ queue: 'single', status: 'dead', job_type: 'fetch' })
  assert.equal(inventory.jobs[0].id, single)
  assert.equal(inventory.jobs[0].last_error_code, undefined)
  assert.equal((await client.listAttempts(single)).attempts[0].attempt_no, '1')
  assert.deepEqual(await client.listJobSteps(single), { job_id: single, present: true, steps: [] })
  assert.equal((await client.retryJob(single)).attempts, 0)
  assert.equal((await client.cancelJob(single)).status, 'cancelled')
  const results = (await client.retryJobs(['absent', batch, c.job.id])).results
  assert.deepEqual(results.map(v => [v.id, v.ok, v.error?.code]), [
    ['absent', false, 'not_found'], [batch, true, undefined], [c.job.id, false, 'invalid_state_transition'],
  ])
  assert.equal((await client.queueStats()).queues.find(row => row.queue === 'batch').pending, 1)
  const workers = await client.listWorkers({ status: 'online', queue: 'single', job_type: 'fetch' })
  assert.equal(workers.workers.length, 1)
  assert.equal(workers.workers[0].worker_id, 'worker_a')
  const target = { queue: 'batch', job_type: 'fetch' }
  assert.equal((await client.pauseClaims(target)).paused, true)
  assert.equal((await client.listQueuePauses({ queue: target.queue })).pauses.length, 1)
  assert.equal((await client.resumeClaims(target)).paused, false)
  const candidate = await dead(b, 'review')
  const { jobs: [item] } = await client.previewDeadJobs({ queue: 'review', limit: 1 })
  assert.equal(item.id, candidate)
  assert.deepEqual(await client.replayDeadJobs({ targets: [{ id: item.id, fencing_token: item.fencing_token }] }),
    { results: [{ id: candidate, ok: true }] })
  assert.deepEqual(await client.expireJobs(), { expired: 0 })
  assert.equal(success.size, 26)
})

test('Fetch: explicit independent grants precede storage, lookup, and body parsing', async () => {
  const app = new JobLoom()
  const id = await dead(app.backend, 'guarded')
  const denied = createFetchHandler(app, { ...options, authorize: () => 'unauthorized' })
  for (const request of [
    new Request(api + 'health'), post('jobs/retry-batch', 'not JSON'), post('jobs/%2F/retry'),
  ]) {
    const response = await denied(request)
    assert.equal(response.status, 401)
    assert.equal(response.headers.get('www-authenticate'), 'Bearer')
  }
  const controller = createFetchHandler(app, {
    ...options, authorize: (_request, permission) => permission === 'ops:control',
  })
  assert.equal((await controller(new Request(api + 'jobs'))).status, 403)
  assert.equal((await controller(post('jobs/' + id + '/retry'))).status, 403)
  assert.equal((await controller(post('schedules/absent/run'))).status, 503)
  const replay = createFetchHandler(app, { ...options, authorize: (_, grant) => grant === 'ops:replay' })
  assert.equal((await replay(post('jobs/' + id + '/cancel'))).status, 403)
  assert.equal((await replay(post('jobs/' + id + '/retry'))).status, 200)
  for (const config of [
    { mount, writes: true }, { mount, authorize: () => true },
    { ...options, authorize: () => { throw new Error('PRIVATE_POLICY') } },
    { ...options, authorize: () => 'merely truthy' },
  ]) {
    const response = await createFetchHandler(app, config)(post('jobs/' + id + '/cancel'))
    assert.equal(response.status, 403)
    assert.doesNotMatch(await response.text(), /PRIVATE_POLICY/)
  }
  const noControl = createReadOnlyHandler(app.backend, () => app.health(), options)
  assert.equal((await noControl(post('jobs/' + id + '/cancel'))).status, 403)
  assert.equal((await app.backend.getJob(id)).status, 'pending')
})

test('Fetch: selection is bounded, unique and validated in full before mutation', async () => {
  const app = new JobLoom(), serve = createFetchHandler(app, options)
  const id = await dead(app.backend, 'batch')
  const single = JSON.stringify([id])
  for (const body of [
    '', 'null', '[]', '{"job_ids":[]}', '{"job_ids":[1]}', '{"job_ids":null}',
    JSON.stringify({ job_ids: [id, ''] }), JSON.stringify({ job_ids: [id, id] }),
    JSON.stringify({ job_ids: [id, 'bad/path'] }), JSON.stringify({ job_ids: [id, '..'] }),
    JSON.stringify({ job_ids: [id, 'a'.repeat(256)] }),
    JSON.stringify({ job_ids: [id, ...Array.from({ length: 100 }, (_, i) => String(i))] }),
    JSON.stringify({ job_ids: [id], extra: true }),
    '{"job_ids":' + single + ',"job\\u005fids":' + single + '}',
    JSON.stringify({ job_ids: [id] }) + ' '.repeat(65536),
    Uint8Array.from([0xff]),
  ]) {
    const response = await serve(post('jobs/retry-batch', body))
    assert.equal(response.status, 400)
    assert.equal((await app.backend.getJob(id)).status, 'dead')
  }
  assert.equal((await serve(post('jobs/retry-batch', '{"job_ids":' + single + '}', 'text/plain'))).status, 400)
  assert.equal((await serve(post('jobs/' + id + '/retry', '{}'))).status, 400)
  assert.equal((await app.backend.getJob(id)).status, 'dead')
  const ok = await serve(post('jobs/retry-batch', JSON.stringify({ job_ids: ['id:"test', id] })))
  assert.deepEqual((await ok.json()).results.map(item => item.ok), [false, true])
})

test('Fetch: unpaged reads reject nonempty queries after authorization and before the reader', async () => {
  const app = new JobLoom()
  const serve = createFetchHandler(app, options)
  const get = (handler, path) => handler(new Request(api + path))
  assert.deepEqual(await (await get(serve, 'schedules')).json(), { schedules: [] })
  for (const id of 'cfadbe') await app.backend.upsertSchedule({ id, intervalSeconds: 60 })
  const inventory = await (await get(serve, 'schedules?')).json()
  assert.deepEqual(inventory.schedules.map(s => s.id), [...'abcdef'])
  assert.ok(!('next_cursor' in inventory))
  assert.equal((await get(serve, 'schedules/a/runs?limit=5')).status, 200)

  let reads = 0
  const unexpected = () => { reads++; throw new Error('unexpected read') }
  const guarded = createReadOnlyHandler({
    queueStats: unexpected, listSchedules: unexpected, listJobSteps: unexpected,
  }, unexpected, { mount })
  const unauthorized = createFetchHandler(app, { mount, authorize: () => 'unauthorized' })
  const forbidden = createFetchHandler(app, { mount, authorize: () => false })
  for (const route of ['health', 'queues/stats', 'schedules', 'jobs/any/steps']) {
    assert.equal((await get(serve, route + '?')).status, 200)
    assert.equal((await get(unauthorized, route + '?limit=5')).status, 401)
    assert.equal((await get(forbidden, route + '?limit=5')).status, 403)
    for (const query of ['limit=5', 'limit=', 'cursor=x', 'limit=1&limit=2', 'other=PRIVATE', '&']) {
      const response = await get(guarded, route + '?' + query)
      assert.equal(response.status, 400)
      const problem = await response.json()
      assert.equal(problem.code, 'invalid_argument')
      assert.doesNotMatch(problem.message, /PRIVATE/)
    }
  }
  assert.equal(reads, 0)
})

test('Fetch: preserve the mount, decode each ID once and reject malformed filters and cursors', async () => {
  const b = new MemoryBackend({ clock: () => 1767225600000 }), app = new JobLoom({ backend: b })
  await b.upsertSchedule({ id: '%2F', intervalSeconds: 60 })
  await b.enqueueBatch(Array.from({ length: 12 }, (_, i) => ({
    jobType: 'crawl', queue: i % 2 ? 'web' : 'archive', payload: { i },
  })))
  const serve = createFetchHandler(app, options)
  const get = path => serve(new Request(api + path))
  for (const path of [
    'jobs?limit=0', 'jobs?limit=201', 'jobs?limit=01', 'jobs?limit=1&limit=2', 'jobs?status=paused',
    'runs?status=paused', 'runs?run_id=abc', 'jobs?queue=%FF', 'jobs?queue=', 'jobs?cursor=bad',
    'jobs?cursor=' + btoa('0001:abc').replaceAll('=', ''), 'jobs?cursor=' + btoa('1:..').replaceAll('=', ''),
    'jobs/%2F/attempts', 'jobs/%5C/attempts', 'jobs/%00/attempts', 'jobs/%FF/attempts',
  ]) assert.equal((await get(path)).status, 400, path)
  assert.equal((await get('schedules/%252F/runs')).status, 200)
  for (const path of ['/api/v1/jobs', mount + mount + '/api/v1/jobs', mount + 'x/api/v1/jobs']) {
    assert.equal((await serve(new Request('https://example.test' + path))).status, 404)
  }
  const ids = []
  let cursor
  for (let i = 0; i < 3; i++) {
    const page = await (await get('jobs?queue=web&limit=2' + (cursor ? '&cursor=' + cursor : ''))).json()
    assert.equal(page.jobs.length, 2)
    ids.push(...page.jobs.map(j => j.id))
    cursor = page.next_cursor
    if (i < 2) {
      assert.match(cursor, /^[\w-]+$/)
      assert.equal(Buffer.from(cursor, 'base64url').toString(), '1767225600000:' + ids.at(-1))
    }
  }
  assert.equal(cursor, undefined)
  assert.equal(new Set(ids).size, 6)
  assert.deepEqual(ids, [...ids].sort().reverse())
})

test('Fetch: a malformed stored ordinal is an internal error, not a bad request', async () => {
  const app = new JobLoom()
  const { job } = await app.backend.enqueue({ jobType: 'fetch' })
  for (const fencingToken of [1, '-1', '01', '9223372036854775808']) {
    const reader = { listJobs: async () => [{ ...job, fencingToken }] }
    const serve = createReadOnlyHandler(reader, () => app.health(), { mount })
    const response = await serve(new Request(api + 'jobs'))
    assert.equal(response.status, 500)
    assert.equal((await response.json()).code, 'internal_error')
  }
})

test('Fetch: explicit public labels, wide tokens and safe errors even for an inspection-only reader', async () => {
  const b = new MemoryBackend(), app = new JobLoom({ backend: b })
  const id = await dead(b, 'reader')
  const [attempt] = await b.listAttempts(id)
  const large = '9007199254740993'
  const phase = '📚'.repeat(64)
  const reader = {
    listAttempts: async () => [{ ...attempt, attemptNo: large, fencingToken: large, phase }],
    queueStats: async () => { throw new Error('PRIVATE_DRIVER') },
    listJobs: async () => { throw new JobLoomError('backend_unavailable') },
  }
  const serve = createReadOnlyHandler(reader, () => ({
    ...app.health(), backend_mode: 'redis_memory_fallback', degraded: false,
    degraded_reason: 'PRIVATE_REASON', extra: 'PRIVATE_EXTRA',
  }), { mount, publicLabels: [phase] })
  for (const [path, code] of [['health', 200], ['jobs/' + id + '/attempts', 200], ['queues/stats', 500], ['jobs', 503]]) {
    const response = await serve(new Request(api + path))
    assert.equal(response.status, code)
    const raw = await response.text()
    assert.doesNotMatch(raw, /PRIVATE_/)
    if (path === 'health') assert.equal(JSON.parse(raw).degraded, true)
    if (path.endsWith('/attempts')) {
      const [row] = JSON.parse(raw).attempts
      assert.equal(row.attempt_no, large)
      assert.equal(row.fencing_token, large)
      assert.equal(row.phase, phase)
    }
  }
})

test('Fetch: GET /api/v1/workers validates filters strictly, projects expiry and strips metadata_json', async () => {
  let now = 1767225600000
  const b = new MemoryBackend({ clock: () => now }), app = new JobLoom({ backend: b })
  await b.upsertWorker({
    workerId: 'w_b', serviceName: 'svc', queues: ['bulk'], jobTypes: ['crawl.a'],
    concurrency: 2, metadata: { host: 'PRIVATE_HOST' }, ttlMs: 1000,
  })
  await b.upsertWorker({
    workerId: 'w_a', serviceName: 'svc', queues: ['fast'], jobTypes: ['crawl.b'],
    concurrency: 1, ttlMs: 500,
  })
  now += 600
  const serve = createFetchHandler(app, { mount, authorize: (_req, perm) => perm === 'ops:read' })
  const get = path => serve(new Request(api + path))

  const all = await get('workers')
  assert.equal(all.status, 200)
  const rawAll = await all.text()
  assert.doesNotMatch(rawAll, /PRIVATE_HOST|metadata_json|updated_at/)
  const parsed = JSON.parse(rawAll)
  assert.deepEqual(parsed.workers.map(w => [w.worker_id, w.status]), [['w_a', 'offline'], ['w_b', 'online']])

  const filtered = await (await get('workers?status=online&queue=bulk&job_type=crawl.a')).json()
  assert.deepEqual(filtered.workers.map(w => w.worker_id), ['w_b'])
  assert.equal((await get('workers?')).status, 200)

  for (const bad of [
    'workers?limit=5', 'workers?cursor=abc', 'workers?status=unknown', 'workers?status=online&status=offline',
    'workers?queue=', 'workers?job_type=', 'workers?extra=1', 'workers?queue=%FF',
  ]) {
    const res = await get(bad)
    assert.equal(res.status, 400, bad)
    assert.equal((await res.json()).code, 'invalid_argument')
  }
  const denied = createFetchHandler(app, { mount, authorize: () => false })
  assert.equal((await denied(new Request(api + 'workers?limit=5'))).status, 403)
})
