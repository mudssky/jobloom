import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdir, readdir, writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import { join } from 'node:path'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import {
  createFetchHandler, JobLoom, JobLoomError, MemoryBackend, PermanentFailure, RetryAfter, scheduleOwner,
} from 'jobloom/worker'
import { eventually } from './conformance.mjs'

const prefix = 'https://example.test/internal/api/v1/'
const secret = 'PRIVATE_TEST_MARKER'
const trace = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
const authorize = (req, grant) => grant === 'ops:read' && req.headers.has('authorization') || 'unauthorized'
const get = (path, signal) => new Request(prefix + path, { headers: { authorization: 'Bearer ' + secret }, signal })
const read = async reader => new TextDecoder().decode((await reader.read()).value)

function safe(text) {
  assert.ok(!text.includes(secret) && !text.includes(trace) && !text.includes('://'), 'unsafe telemetry')
}

async function scan(app) {
  const text = await app.monitor().metrics()
  safe(text)
  return {
    seconds: Number(text.match(/^jobloom_scheduler_scan_in_progress_seconds (\S+)$/m)[1]),
    failures: Number(text.match(/^jobloom_scheduler_consecutive_failures (\d+)$/m)[1]),
  }
}

// Hold one real due-page read at a time so a later pass cannot hide a reset.
function holdPages(t, backend) {
  const read = backend.listDueSchedules.bind(backend), pages = []
  t.mock.method(backend, 'listDueSchedules', async query => {
    const gate = Promise.withResolvers()
    pages.push({ ...gate, after: query.after })
    await gate.promise
    return read(query)
  })
  return {
    async at(index) {
      await eventually(() => pages.length > index, 'missing due page ' + index)
      return pages[index]
    },
    release() { for (const page of pages) page.resolve() },
  }
}

async function receiver(t, reply = (_request, response) => { response.writeHead(204).end() }) {
  const calls = []
  const server = createServer((request, response) => {
    let raw = ''
    request.setEncoding('utf8')
    request.on('data', chunk => { raw += chunk })
    request.on('end', () => {
      calls.push({
        raw, method: request.method, contentType: request.headers['content-type'],
        credentials: !!(request.headers.authorization || request.headers.cookie || request.headers.referer),
        redirected: request.url !== '/alert',
      })
      reply(request, response, calls.length)
    })
  })
  server.listen({ host: 'localhost', port: 0 })
  await once(server, 'listening')
  t.after(async () => {
    server.closeAllConnections()
    await new Promise(resolve => server.close(resolve))
  })
  const address = server.address()
  const host = address.family === 'IPv6' ? '[' + address.address + ']' : address.address
  return { target: 'http://' + host + ':' + address.port + '/alert', calls }
}

test('extensions are independent GETs: explicit ops:read before sampling or subscriber allocation', async () => {
  const b = new MemoryBackend(), app = new JobLoom({ backend: b }), monitor = app.monitor()
  const options = { mount: '/internal', authorize }
  const core = createFetchHandler(app, options)
  const serve = monitor.createFetchHandler(options)
  let samples = 0
  b.queueStats = async () => { samples++; throw new Error(secret) }
  for (const name of ['metrics', 'events']) {
    assert.equal((await core(get(name))).status, 404)
    assert.equal((await serve(new Request(prefix + name, { method: 'POST' }))).status, 404)
    assert.equal((await serve(get(name + '?auth=' + secret))).status, 400)
    assert.equal((await serve(get(name + '?'))).status, 400)
    const denied = [
      [undefined, 403], [() => false, 403], [() => { throw new Error(secret) }, 403],
      [authorize, 401], [() => { throw new JobLoomError('unauthorized') }, 401],
    ]
    for (const [authorize, expected] of denied) {
      const response = await monitor.createFetchHandler({ mount: '/internal', authorize })(new Request(prefix + name))
      assert.equal(response.status, expected)
      assert.equal(response.headers.get('cache-control'), 'no-store')
      assert.equal(response.headers.get('access-control-allow-origin'), null)
      if (expected === 401) assert.equal(response.headers.get('www-authenticate'), 'Bearer')
      const problem = await response.json()
      assert.equal(problem.code, expected === 401 ? 'unauthorized' : 'forbidden')
      safe(JSON.stringify(problem))
    }
  }
  assert.equal((await serve(get('jobs'))).status, 404)
  assert.equal(samples, 0)
  const failed = await serve(get('metrics'))
  assert.equal(samples, 1)
  assert.equal(failed.status, 503)
  assert.deepEqual(await failed.json(), { code: 'backend_unavailable', message: 'backend unavailable' })
  b.queueStats = async () => [{ pending: NaN, retry_wait: 1 }]
  assert.equal((await serve(get('metrics'))).status, 503)
  b.queueStats = async () => new Promise(() => {})
  const ctrl = new AbortController()
  const request = serve(get('metrics', ctrl.signal))
  ctrl.abort()
  assert.equal((await request).status, 503)
})

test('live gauges and fixed buckets count waits at claim and durations only on confirmed settlement', async () => {
  let now = 10000, calls = 0
  const store = new MemoryBackend({ clock: () => now })
  const app = new JobLoom({ backend: store, instanceId: secret, serviceName: secret })
  const monitor = app.monitor()
  assert.equal(app.monitor(), monitor)
  const zero = await monitor.metrics()
  assert.equal(zero.match(/^# TYPE /gm).length, 9)
  assert.ok(zero.trimEnd().split('\n').every(line => line.startsWith('# TYPE ') || line.endsWith(' 0')))
  app.registerJob(secret, job => {
    calls++
    if (job.attempts === 1) { now += 100; throw new RetryAfter(500) }
    now += 500
    return { secret }
  }, { cache: { ttlMs: 1000 } })
  const options = { cacheKey: 'v1:' + secret, traceParent: trace }
  await app.enqueue(secret, { secret }, { ...options, runAt: 9000 })
  await app.runOnce()
  await app.enqueue('later', null, { queue: secret, runAt: 50000 })
  assert.match(await monitor.metrics(), /jobloom_queue_depth 2\n/)
  now = 10610
  await app.runOnce()
  await app.enqueue(secret, null, options)
  await app.runOnce()
  assert.equal(calls, 2)
  app.registerJob('stale', async job => { await store.cancelJob(job.id) })
  await app.enqueue('stale')
  await assert.rejects(app.runOnce(), { code: 'fencing_mismatch' })
  await store.upsertSchedule({ id: 'late', intervalSeconds: 60 }, now - 2345)
  await store.upsertSchedule({ id: 'ignored', intervalSeconds: 60 }, 0)
  await store.pauseSchedule('ignored')
  store.degraded = true
  const text = await monitor.metrics()
  safe(text)
  assert.match(text, /jobloom_queue_depth 1\n/)
  assert.match(text, /jobloom_schedule_lag_seconds 2\.345\n/)
  assert.match(text, /jobloom_backend_degraded 1\n/)
  assert.match(text, /jobloom_fencing_mismatch_total 1\n/)
  assert.match(text, /jobloom_queue_wait_seconds_sum 1\.01\n/)
  assert.match(text, /jobloom_queue_wait_seconds_count 4\n/)
  assert.match(text, /jobloom_queue_wait_seconds_bucket\{le="0\.01"\} 3\n/)
  assert.match(text, /jobloom_job_duration_seconds_count 3\n/)
  assert.match(text, /jobloom_job_duration_seconds_sum 0\.6\n/)
  assert.match(text, /jobloom_job_duration_seconds_bucket\{le="0\.1"\} 2\n/)
  assert.equal((await new JobLoom({ backend: store }).monitor().metrics()).includes('jobloom_job_duration_seconds_count 0\n'), true)
})

test('managed scan time grows at zero lag; read failures recover on the first empty sweep and reset on stop', async t => {
  const backend = new MemoryBackend(), pages = holdPages(t, backend)
  const app = new JobLoom({ backend, schedulerIntervalMs: 10, authorizeDispatch: () => false })
  const clock = t.mock.method(backend, 'now'), inventory = t.mock.method(backend, 'listSchedules')
  let running = app.start()
  try {
    const first = await pages.at(0)
    const initial = await scan(app)
    assert.ok(initial.seconds > 0)
    assert.equal(initial.failures, 0)
    await sleep(5)
    assert.ok((await scan(app)).seconds > initial.seconds)
    assert.equal(clock.mock.callCount(), 3, 'one cutoff and two scrapes')
    assert.equal(inventory.mock.callCount(), 2)
    assert.match(await app.monitor().metrics(), /jobloom_schedule_lag_seconds 0\n/)
    first.reject(new Error(secret))
    const second = await pages.at(1)
    assert.equal((await scan(app)).failures, 1)
    second.reject(new Error(secret))
    const empty = await pages.at(2)
    assert.equal((await scan(app)).failures, 2)
    empty.resolve()
    const recovered = await pages.at(3)
    assert.equal((await scan(app)).failures, 0)
    recovered.reject(new Error(secret))
    const late = await pages.at(4)
    assert.equal((await scan(app)).failures, 1)
    const stopping = app.stop()
    assert.deepEqual(await scan(app), { seconds: 0, failures: 0 })
    late.reject(new Error(secret))
    await stopping
    await running
    running = app.start()
    await pages.at(5)
    assert.equal((await scan(app)).failures, 0)
  } finally { pages.release(); await app.stop(); await running }
})

test('removing the last callback hides a pending retry until a fresh start with a new binding', async t => {
  const backend = new MemoryBackend(), pages = holdPages(t, backend)
  const app = new JobLoom({ backend, schedulerIntervalMs: 10 })
  const def = { id: 'temporary', intervalSeconds: 60 }
  const binding = await app.registerSchedule(def, () => {})
  let running = app.start()
  try {
    const first = await pages.at(0)
    first.reject(new Error(secret))
    const retry = await pages.at(1)
    assert.equal((await scan(app)).failures, 1)
    const retired = await app.unregisterSchedule(def.id, binding.revision)
    assert.deepEqual(await scan(app), { seconds: 0, failures: 0 })
    retry.reject(new Error(secret))
    await app.stop()
    await running
    await app.registerSchedule(def, () => {}, { expectedRevision: retired.revision })
    running = app.start()
    await pages.at(2)
    assert.equal((await scan(app)).failures, 0)
  } finally { pages.release(); await app.stop(); await running }
})

test('a failed admission survives its empty tail and the full retry page; handler failure is not a scan failure', async t => {
  let now = 0
  const backend = new MemoryBackend({ clock: () => now }), pages = holdPages(t, backend)
  const app = new JobLoom({ backend, schedulerIntervalMs: 10, schedulePageSize: 1 })
  const handler = Promise.withResolvers(), admission = Promise.withResolvers()
  await app.registerSchedule({ id: secret, intervalSeconds: 1 }, () => handler.promise)
  const claim = t.mock.method(backend, 'claimScheduleRun')
  claim.mock.mockImplementationOnce(() => admission.promise)
  now = 1000
  const running = app.start()
  try {
    const first = await pages.at(0)
    first.resolve()
    await eventually(() => claim.mock.callCount() === 1, 'missing admission')
    assert.ok((await scan(app)).seconds > 0)
    admission.reject(new Error(secret))
    const tail = await pages.at(1)
    assert.deepEqual(tail.after, { ms: now, id: secret })
    assert.equal((await scan(app)).failures, 1)
    tail.resolve()
    const retry = await pages.at(2)
    assert.equal(retry.after, undefined)
    assert.equal((await scan(app)).failures, 1)
    retry.resolve()
    const end = await pages.at(3)
    assert.equal(claim.mock.callCount(), 2)
    assert.equal((await scan(app)).failures, 1)
    end.resolve()
    await pages.at(4)
    assert.equal((await scan(app)).failures, 0)
    handler.reject(new Error(secret))
    await eventually(async () => (await backend.getSchedule(secret)).consecutiveFailures === 1, 'handler not settled')
    assert.equal((await scan(app)).failures, 0)
  } finally { admission.resolve(); handler.resolve(); pages.release(); await app.stop(); await running }
})

test('only managed scans include cutoff waits, never election, detached callbacks or explicit ticks', async t => {
  let now = 0
  const backend = new MemoryBackend({ clock: () => now })
  const app = new JobLoom({ backend, schedulerIntervalMs: 1000 })
  const election = Promise.withResolvers(), cutoff = Promise.withResolvers(), handler = Promise.withResolvers()
  const callback = t.mock.fn(() => handler.promise)
  await app.registerSchedule({ id: 'leader', intervalSeconds: 1, mode: 'leader' }, callback)
  now = 1000
  const acquire = backend.tryAcquire.bind(backend)
  const elect = t.mock.method(backend, 'tryAcquire', async (...args) => { await election.promise; return acquire(...args) })
  const clock = t.mock.method(backend, 'now')
  const running = app.start()
  try {
    await eventually(() => elect.mock.callCount() === 1, 'no election')
    assert.deepEqual(await scan(app), { seconds: 0, failures: 0 })
    clock.mock.mockImplementationOnce(() => cutoff.promise)
    election.resolve()
    await eventually(() => clock.mock.callCount() === 2, 'no cutoff')
    assert.ok((await scan(app)).seconds > 0)
    cutoff.resolve(now)
    await eventually(() => callback.mock.callCount() === 1, 'handler did not start')
    assert.deepEqual(await scan(app), { seconds: 0, failures: 0 })
  } finally { election.resolve(); cutoff.resolve(now); handler.resolve(); await app.stop(); await running }
  const pages = holdPages(t, backend), tick = app.tick()
  try {
    const page = await pages.at(0)
    assert.deepEqual(await scan(app), { seconds: 0, failures: 0 })
    page.reject(new Error(secret))
    await assert.rejects(tick, { message: secret })
    assert.deepEqual(await scan(app), { seconds: 0, failures: 0 })
  } finally { pages.release(); await tick.catch(() => {}); await app.stop() }
})

test('authenticated scrape, invalidation and real outbound dead alert share no private data', { timeout: 8000 }, async t => {
  const { target, calls } = await receiver(t)
  const app = new JobLoom({ serviceName: secret, instanceId: secret, observe: () => { throw new Error(secret) } })
  const monitor = app.monitor(), ctrl = new AbortController()
  const running = monitor.runWebhook({ target }, ctrl.signal)
  const serve = monitor.createFetchHandler({ mount: '/internal', authorize })
  const response = await serve(get('events'))
  assert.equal(response.status, 200)
  assert.equal(response.headers.get('content-type'), 'text/event-stream; charset=utf-8')
  const reader = response.body.getReader()
  try {
    await assert.rejects(monitor.runWebhook({ target }, ctrl.signal), { code: 'already_exists' })
    const ready = await read(reader)
    assert.equal(ready, ': ready\n\n')
    let observed
    app.registerJob(secret, async (job, ctx) => {
      observed = job.traceParent
      await ctx.heartbeat(secret)
      throw new PermanentFailure(secret)
    })
    const { job } = await app.enqueue(secret, { nested: [secret] }, { traceParent: trace, dedupKey: secret })
    assert.equal(await monitor.privatePayload(job), undefined)
    assert.equal(await monitor.privatePayload(job, async () => { throw new Error(secret) }), undefined)
    assert.equal(await monitor.privatePayload(job, () => new Map()), undefined)
    const detached = await monitor.privatePayload(job, payload => { payload.nested[0] = 'filtered'; return payload })
    assert.deepEqual(detached, { nested: ['filtered'] })
    assert.equal(job.payload.nested[0], secret)
    assert.equal(await app.runOnce(), 1)
    assert.equal(observed, trace)
    assert.equal((await app.backend.getJob(job.id)).status, 'dead')
    const frame = await read(reader)
    assert.equal(frame, 'event: jobloom\ndata: {"spec_version":"v1","kind":"job_settled"}\n\n')
    const result = await serve(get('metrics'))
    assert.equal(result.headers.get('content-type'), 'text/plain; version=0.0.4; charset=utf-8')
    const metrics = await result.text()
    assert.match(metrics, /jobloom_job_duration_seconds_count 1\n/)
    await eventually(() => monitor.webhookStatus().delivered === 1, 'no confirmed delivery')
    assert.equal(calls.length, 1)
    const [call] = calls
    assert.equal(call.credentials, false)
    assert.equal(call.method, 'POST')
    assert.equal(call.contentType, 'application/json')
    assert.deepEqual(JSON.parse(call.raw), { spec_version: 'v1', kind: 'job_dead', count: 1 })
    const samples = { 'metrics.txt': metrics, 'events.sse': ready + frame, 'alert.json': call.raw }
    for (const text of Object.values(samples)) {
      safe(text)
      assert.ok(!text.includes(job.id))
    }
    const dir = process.env.JOBLOOM_MONITOR_EVIDENCE
    if (dir) {
      await mkdir(dir, { recursive: true })
      assert.equal((await readdir(dir)).length, 0, 'use an empty evidence directory')
      for (const [file, text] of Object.entries(samples)) await writeFile(join(dir, file), text, { flag: 'wx' })
    }
  } finally {
    await reader.cancel()
    ctrl.abort()
    await running
  }
  assert.deepEqual(monitor.webhookStatus(), { active: false, delivered: 1, failed: 0, dropped: 0, sampleErrors: 0 })
})

test('bounded SSE broadcasts isolate slow readers; abort and cancellation release shared mount capacity',
  { timeout: 8000 }, async () => {
    const app = new JobLoom(), monitor = app.monitor()
    const serve = monitor.createFetchHandler({ mount: '/internal', authorize })
    const another = monitor.createFetchHandler({ mount: '/internal', authorize })
    const ctrl = new AbortController()
    const slow = (await serve(get('events', ctrl.signal))).body.getReader()
    const fast = (await another(get('events'))).body.getReader()
    const idle = await Promise.all(Array.from({ length: 30 }, () => serve(get('events'))))
    assert.ok(idle.every(r => r.status === 200))
    const excess = await another(get('events'))
    assert.equal(excess.status, 429)
    assert.equal((await excess.json()).code, 'rate_limited')
    await idle[0].body.cancel()
    const replacement = await serve(get('events'))
    assert.equal(replacement.status, 200)
    assert.equal(await read(fast), ': ready\n\n')
    assert.equal(await read(slow), ': ready\n\n')
    app.registerJob('task', () => secret)
    await app.enqueueBatch(Array.from({ length: 80 }, () => ({ jobType: 'task' })))
    for (let i = 0; i < 80; i++) {
      assert.equal(await app.runOnce(), 1)
      assert.equal(await read(fast), 'event: jobloom\ndata: {"spec_version":"v1","kind":"job_settled"}\n\n')
    }
    ctrl.abort()
    const available = await another(get('events'))
    assert.equal(available.status, 200)
    let count = 0
    while (!(await slow.read()).done) count++
    assert.equal(count, 64)
    await app.registerSchedule({ id: 'test', intervalSeconds: 10 }, () => secret)
    await app.triggerScheduleNow('test')
    assert.equal(await read(fast), 'event: jobloom\ndata: {"spec_version":"v1","kind":"schedule_settled"}\n\n')
    await fast.cancel()
    await Promise.all([...idle.slice(1), replacement, available].map(r => r.body.cancel()))
  })

test('webhook samples are edge-triggered, failed reads do not rearm, and a rescue combines both lease classes',
  { timeout: 10000 }, async t => {
    const { target, calls } = await receiver(t)
    let now = 10000, broken = false, reads = 0
    const store = new MemoryBackend({ clock: () => now })
    const app = new JobLoom({ backend: store, schedulerOnly: true, rescueIntervalMs: 10 })
    const monitor = app.monitor(), ctrl = new AbortController()
    const schedule = await store.upsertSchedule({ id: 'sample', intervalSeconds: 10 }, now + 10_000)
    const settle = async status => {
      const run = await store.claimScheduleRun({ scheduleId: schedule.id, instanceId: secret, triggerSource: 'manual' })
      await store.finishScheduleRun(scheduleOwner(run), { status, summary: secret })
    }
    await settle('failed')
    await settle('failed')
    await settle('failed')
    const inventory = store.listSchedules.bind(store)
    store.listSchedules = async () => {
      reads++
      if (broken) throw new Error(secret)
      return inventory()
    }
    store.degraded = true
    const running = monitor.runWebhook({ target, sampleIntervalMs: 10, scheduleFailures: 2, rescueSpike: 2 }, ctrl.signal)
    const waitSamples = async () => {
      const start = reads
      await eventually(() => reads >= start + 3, 'missing polls')
    }
    try {
      await eventually(() => monitor.webhookStatus().delivered === 2, 'missing initial alerts')
      broken = true
      store.degraded = false
      await waitSamples()
      assert.ok(monitor.webhookStatus().sampleErrors > 0)
      store.degraded = true
      broken = false
      await waitSamples()
      assert.equal(calls.length, 2)
      store.degraded = false
      await settle('completed')
      await waitSamples()
      await settle('failed')
      await settle('failed')
      store.degraded = true
      await eventually(() => monitor.webhookStatus().delivered === 4, 'conditions not rearmed')
      await store.enqueue({ jobType: 'crashed' })
      await store.claim({ workerId: secret, leaseMs: 5 })
      await store.claimScheduleRun({ scheduleId: schedule.id, triggerSource: 'manual', instanceId: secret, leaseMs: 5 })
      now += 5
      const loop = app.start()
      try { await eventually(() => monitor.webhookStatus().delivered === 5, 'no rescue spike') }
      finally { await app.stop(); await loop }
      assert.match(await monitor.metrics(), /jobloom_lease_rescued_total 2\n/)
      const alerts = calls.map(({ raw }) => { safe(raw); return JSON.parse(raw) })
      assert.ok(alerts.every(a => a.spec_version === 'v1' && Object.keys(a).length === 3))
      assert.deepEqual(alerts.filter(a => a.kind === 'schedule_consecutive_failures').map(a => a.count), [3, 2])
      assert.deepEqual(alerts.filter(a => a.kind === 'backend_degraded').map(a => a.count), [1, 1])
      assert.deepEqual(alerts.filter(a => a.kind === 'lease_rescued_spike').map(a => a.count), [2])
    } finally {
      ctrl.abort()
      await running
    }
  })

test('webhook rejects noncanonical or credential-bearing origins, invalid budgets and non-loopback HTTP', async () => {
  const monitor = new JobLoom().monitor()
  const signal = AbortSignal.abort()
  for (const target of ['', 'https://', 'https:///bad', 'ftp://example.test', 'http://example.test',
    'http://localhost', 'http://127.1', 'http://2130706433', 'http://[::ffff:7f00:1]',
    'https://user@example.test', 'https://@example.test', 'https://example.test?', 'https://example.test#',
    'https://example.test?key=1', 'https://example.test:0', 'https://example.test:', 'https://bad\\path']) {
    await assert.rejects(monitor.runWebhook({ target }, signal), { code: 'invalid_argument' })
  }
  const target = 'https://example.test/alert'
  for (const values of [{ capacity: 0 }, { capacity: 4097 }, { timeoutMs: -1 }, { timeoutMs: 60001 },
    { sampleIntervalMs: 0 }, { scheduleFailures: 0 }, { rescueSpike: 0 }]) {
    await assert.rejects(monitor.runWebhook({ target, ...values }, signal), { code: 'invalid_argument' })
  }
  await monitor.runWebhook({ target }, signal)
  assert.equal(monitor.webhookStatus().active, false)
})

test('webhook redirects, failures, timeout, overload and cancellation are isolated from worker settlement',
  { timeout: 9000 }, async t => {
    const { target, calls } = await receiver(t, (_req, res, n) => {
      if (n === 1) res.writeHead(302, { Location: '/must-not-follow' }).end(secret)
      else if (n === 2) res.writeHead(503).end(secret)
      // Hold later requests open until timeout or explicit cancellation.
    })
    const app = new JobLoom(), monitor = app.monitor(), ctrl = new AbortController()
    let reads = 0
    app.backend.listSchedules = async () => { reads++; return new Promise(() => {}) }
    app.registerJob('dead', () => { throw new PermanentFailure(secret) })
    const dead = async () => {
      const { job } = await app.enqueue('dead')
      assert.equal(await app.runOnce(), 1)
      assert.equal((await app.backend.getJob(job.id)).status, 'dead')
    }
    const loop = monitor.runWebhook({ target, capacity: 1, sampleIntervalMs: 10, timeoutMs: 400 }, ctrl.signal)
    try {
      for (let i = 1; i <= 2; i++) {
        await dead()
        await eventually(() => monitor.webhookStatus().failed === i, 'missing failure')
        assert.equal(calls.length, i)
      }
      await dead()
      await eventually(() => calls.length === 3, 'missing blocked POST')
      await dead()
      await dead()
      assert.equal(monitor.webhookStatus().dropped, 1)
      await eventually(() => calls.length === 4, 'timed-out POST blocked the next alert')
      assert.equal(monitor.webhookStatus().failed, 3)
      assert.ok(calls.every(row => !row.redirected && !row.credentials))
      assert.equal(reads, 1)
    } finally {
      ctrl.abort()
      await loop
    }
    const status = monitor.webhookStatus()
    assert.equal(status.active, false)
    assert.equal(status.failed, 4)
    assert.ok(status.sampleErrors > 0)
    safe(JSON.stringify(status))
  })
