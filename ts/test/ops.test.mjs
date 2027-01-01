import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { parse } from 'yaml'
import { errorCodes, JobLoomApiError, JobLoomOpsClient } from '../dist/index.js'

const spec = parse(readFileSync(new URL('../../spec/v1/openapi.yaml', import.meta.url), 'utf8'))
const { paths } = spec
const client = (send) => new JobLoomOpsClient('/mount/', {fetch: send})

test('every operationId reaches the declared method + path, preserving mount and IDs', async () => {
  const id = 's #房间'
  const target = { id, expected_revision: 1 }
  const intent = { ...target, request_id: 'a'.repeat(32) }
  const calendar = { interval_seconds: 60, timezone: 'UTC', mode: 'cas' }
  const destination = { queue: 'bulk', job_type: 'fetch' }
  const commands = {
    declareSchedule: { id, expected_revision: 0, ...calendar, ...destination, input: { page: 1 } },
    setSchedulePaused: { ...target, paused: true },
    unregisterSchedule: target,
    dispatchScheduleNow: intent,
  }
  // Supply closed, request-bound responses independently of path order.
  // A generic {} would test rejection before reaching the remaining routes.
  const schedule = { id, name: id, ...calendar, enabled: true, paused: false,
    allow_concurrent: false, consecutive_failures: 0 }
  const live = { id, revision: 1, kind: 'enqueue', deleted: false, ...destination, schedule }
  const receipt = { id: 'srun_' + intent.request_id, schedule_id: id, revision: 1,
    started_at: '2026-01-01T00:00:00.000Z', scheduled_for: null, trigger_source: 'manual',
    job_id: 'job-1', job_status: 'pending', outcome: 'enqueued' }
  const calls = []
  const c = client(async (url, init) => {
    calls.push({url, ...init})
    if (url.endsWith('/schedules/definitions')) return Response.json({ definitions: [live] })
    if (url.endsWith('/schedules/declare')) return Response.json(live)
    if (url.endsWith('/schedules/set-paused')) {
      return Response.json({ ...live, revision: 2, schedule: { ...schedule, paused: true } })
    }
    if (url.endsWith('/schedules/unregister')) return Response.json({ id, kind: 'enqueue', deleted: true, revision: 2 })
    if (url.endsWith('/schedules/dispatch')) return Response.json(receipt)
    if (url.endsWith('/deliveries')) return Response.json({ deliveries: [receipt] })
    if (url.endsWith('/finishes')) return Response.json({ finishes: [], truncated: false })
    if (url.endsWith('/steps')) return Response.json({ job_id: id, present: true, steps: [] })
    if (url.endsWith('/queues/pauses')) return Response.json({ pauses: [] })
    if (url.endsWith('/queues/pause') || url.endsWith('/queues/resume')) {
      return Response.json({ ...JSON.parse(init.body), paused: url.endsWith('/pause') })
    }
    if (url.endsWith('/jobs/dead')) return Response.json({ jobs: [] })
    if (url.endsWith('/jobs/replay')) return Response.json({ results: [{ id: 'j', ok: true }] })
    if (url.endsWith('/maintenance/expire')) return Response.json({ expired: 0 })
    return Response.json({})
  })
  let n = 0
  for (const [path, methods] of Object.entries(paths)) {
    for (const [method, op] of Object.entries(methods)) {
      let args = []
      let expectedBody
      if (path.includes('{id}')) {
        args = [id]
      } else if (Object.hasOwn(commands, op.operationId)) {
        expectedBody = commands[op.operationId]
        args = [expectedBody]
      } else if (op.operationId === 'retryJobs') {
        args = [['j1', 'j2']]
        expectedBody = { job_ids: ['j1', 'j2'] }
      } else if (op.operationId === 'upsertConfig') {
        expectedBody = { scope_type: 'global', scope_id: 'default', namespace: 'runtime', config: { global_limit: 2 } }
        args = [expectedBody]
      } else if (op.operationId === 'deleteConfig') {
        expectedBody = { scope_type: 'global', scope_id: 'default', namespace: 'runtime' }
        args = [expectedBody]
      } else if (['pauseClaims', 'resumeClaims'].includes(op.operationId)) {
        expectedBody = { queue: 'bulk', job_type: 'fetch' }
        args = [expectedBody]
      } else if (op.operationId === 'replayDeadJobs') {
        expectedBody = { targets: [{ id: 'j', fencing_token: '9007199254740993' }], max_per_second: 1 }
        args = [expectedBody]
      } else if (op.operationId === 'expireJobs') {
        expectedBody = {}
      }
      await c[op.operationId](...args)
      const call = calls[n++]
      assert.equal(call.url, '/mount' + path.replace('{id}', encodeURIComponent(id)))
      assert.equal(call.method, method.toUpperCase())
      assert.equal(call.redirect, 'error')
      assert.equal(call.headers['Content-Type'], op.requestBody ? 'application/json' : undefined)
      if (op.requestBody) assert.deepEqual(JSON.parse(call.body), expectedBody)
    }
  }
  assert.equal(n, 37)
  assert.deepEqual(errorCodes, spec.components.schemas.ErrorResponse.properties.code.enum)
})

test('listWorkers round-trips filters and rejects metadata_json in worker views', async () => {
  const send = async (url, init) => {
    assert.equal(init.method, 'GET')
    const u = new URL(url)
    assert.equal(u.pathname, '/custom/api/v1/workers')
    assert.deepEqual(Object.fromEntries(u.searchParams), {
      status: 'online', queue: 'bulk', job_type: 'crawl.a',
    })
    return Response.json({
      workers: [{
        worker_id: 'worker_py', service_name: 'ingest', queues: ['bulk'], job_types: ['crawl.a'],
        concurrency: 2, status: 'online',
        started_at: '2026-01-01T00:00:00.000Z', last_heartbeat_at: '2026-01-01T00:00:00.500Z',
        expires_at: '2026-01-01T00:00:01.500Z',
      }],
    })
  }
  const c = new JobLoomOpsClient('https://example.org/custom/', { fetch: send })
  const data = await c.listWorkers({ status: 'online', queue: 'bulk', job_type: 'crawl.a' })
  assert.equal(data.workers.length, 1)
  assert.equal(data.workers[0].worker_id, 'worker_py')
  await assert.rejects(
    client(async () => Response.json({ workers: [{ worker_id: 'w', metadata_json: '{}' }] })).listWorkers(),
    { code: 'invalid_response' },
  )
})

test('scopes token to one client and round-trips filters, cursor and precise token', async () => {
  const send = async (url, init) => {
    assert.equal(init.headers.Authorization, 'Bearer demo')
    const u = new URL(url)
    assert.equal(u.pathname, '/custom/api/v1/jobs')
    assert.deepEqual(Object.fromEntries(u.searchParams), {
      queue: '日本語', job_type: 'album/art', status: 'dead', run_id: 'r&1', limit: '1', cursor: 'ab-_',
    })
    return Response.json({jobs:[{fencing_token:'9007199254740993'}],next_cursor:'n'})
  }
  const c = new JobLoomOpsClient('https://example.org/custom/', {token:'demo', fetch:send})
  const data = await c.listJobs({
    queue: '日本語', job_type: 'album/art', status: 'dead', run_id: 'r&1', limit: 1, cursor: 'ab-_',
  })
  assert.equal(data.jobs[0].fencing_token, '9007199254740993')
  assert.equal(data.next_cursor,'n')
  await client(async (_, init) => {
    assert.equal(init.headers.Authorization, undefined)
    return Response.json({jobs: []})
  }).listJobs()
})

test('invalid selections, cursor and paths never reach a service', () => {
  const c = client(() => {throw Error('unreachable')})
  for (const path of ['//elsewhere', '/path?q=1', 'file:///tmp', '/path#fragment']) {
    assert.throws(() => new JobLoomOpsClient(path), TypeError)
  }
  for (const id of ['.', '..', '/x', 'x\\y', '', 'x\n']) {
    assert.throws(() => c.triggerScheduleNow(id), TypeError)
  }
  for (const ids of [[], ['x','x'], [''], ['x'.repeat(256)], Array.from({length:101},(_,i)=>String(i))]) {
    assert.throws(() => c.retryJobs(ids), TypeError)
  }
  assert.throws(() => c.listScheduleRuns('s', {limit:0}), RangeError)
  assert.throws(() => c.listRuns({limit:201}), RangeError)
  assert.throws(() => c.listAttempts('j',{cursor:'xx?'}), TypeError)
})

test('exact decimal ordinals reject malformed reads and leave writes unconfirmed', async () => {
  const jobs = ['0', '9007199254740993', '9223372036854775807'].map(fencing_token => ({ fencing_token }))
  assert.deepEqual((await client(async () => Response.json({ jobs })).listJobs()).jobs, jobs)
  for (const value of [0, 1, null, '', '-1', '01', '+1', '1e3', ' 1', '9223372036854775808']) {
    const c = client(async (_, { method }) => Response.json(
      method === 'GET' ? { attempts: [{ attempt_no: value }] } : { fencing_token: value },
    ))
    await assert.rejects(c.listAttempts('j'), { code: 'invalid_response' })
    await assert.rejects(c.retryJob('j'), { code: 'outcome_unknown' })
  }
})

test('typed failures do not include response bodies, and writes are never retried', async () => {
  const c = client(async () => Response.json({code:'schedule_already_running', message:'SECRET'}, {status:409}))
  await assert.rejects(c.triggerScheduleNow('s'), error =>
    error instanceof JobLoomApiError && error.code === 'schedule_already_running' &&
    error.status === 409 && !String(error).includes('SECRET'))
  let calls = 0
  const broken = client(async () => { calls++; throw Error('SECRET') })
  await assert.rejects(broken.retryJob('j'), {code:'outcome_unknown'})
  assert.equal(calls,1)
  await assert.rejects(broken.health(), {code:'backend_unavailable'})
  const proxy = client(async () => new Response('SECRET',{status:502}))
  await assert.rejects(proxy.pauseRun('r'), {code:'outcome_unknown'})
  for (const row of [{fencing_token:1}, {attempt_no:'9223372036854775808'}, {payload_json:{}}]) {
    await assert.rejects(client(async () => Response.json({jobs:[row]})).listJobs(), {code:'invalid_response'})
  }
})

test('config writes reject lossy JSON, and inventory reads reject raw storage rows', async () => {
  const target = { scope_type: 'global', scope_id: 'default' }
  let calls = 0
  const c = client(async () => { calls++; return Response.json({}) })
  for (const value of [NaN, Infinity, -Infinity, [undefined]]) {
    assert.throws(() => c.upsertConfig({ ...target, config: { value } }), TypeError)
  }
  assert.throws(() => c.deleteConfig({ ...target, scope_id: 'x'.repeat(65536) }), RangeError)
  assert.equal(calls, 0)
  const privateRows = client(async () => Response.json({ configs: [{ config_json: '{}' }] }))
  await assert.rejects(privateRows.listConfigs(), { code: 'invalid_response' })
  const privateSchemas = client(async () => Response.json({ schemas: [{ schema_json: '{}' }] }))
  await assert.rejects(privateSchemas.listConfigSchemas(), { code: 'invalid_response' })
  // Arbitrary business fields inside a public config are not storage columns.
  const data = { configs: [{ config: { config_json: 'public' } }] }
  assert.deepEqual(await client(async () => Response.json(data)).listConfigs(), data)
})
