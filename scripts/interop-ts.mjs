// C30 and M8 run this file inside an isolated build of the TS package, so every
// import goes through its published subpath instead of repository internals.
import assert from 'node:assert/strict'
import { basename, isAbsolute } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

const token = '9007199254740993'
const trace = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
const payload = { label: '音楽', key: token, tags: [null, true, 2] }
const result = { accepted: true }
const mount = '/_jobloom'
const privateFields = [
  'payload_json', 'result_json', 'trace_parent', 'submission_id', 'dedup_key', 'cache_key',
  'item_key', 'worker_id', 'active_attempt_id', 'locked_by', 'locked_until', 'last_error_message',
  'error_message', 'phase',
]

async function open(namespace, autoMigrate) {
  const naming = { schema: namespace, tablePrefix: 'wire_' }
  switch (process.env.JOBLOOM_C30_BACKEND) {
    case 'sqlite': {
      const { SQLiteBackend } = await import('jobloom/sqlite')
      const path = process.env.JOBLOOM_C30_FILE
      assert.ok(isAbsolute(path) && basename(path) === namespace + '.db')
      return SQLiteBackend.open({ path, naming, autoMigrate })
    }
    case 'postgres': {
      const { PostgresBackend } = await import('jobloom/postgres')
      return PostgresBackend.open({ dsn: process.env.JOBLOOM_TEST_PG_DSN, naming, autoMigrate })
    }
    case 'redis': {
      const { RedisBackend } = await import('jobloom/redis')
      return RedisBackend.open({ url: process.env.JOBLOOM_TEST_REDIS_URL, keyPrefix: namespace })
    }
    default: throw new Error('unknown fixture backend')
  }
}

function request(runAt) {
  return { jobType: 'collect', payload, dedupKey: '', submissionId: 'wire-1', traceParent: trace, runAt }
}

function verify(job, id, at, status) {
  assert.equal(job.id, id)
  assert.equal(job.status, status)
  assert.equal(job.jobType, 'collect')
  assert.equal(job.queue, 'default')
  assert.equal(job.runId, undefined)
  assert.equal(job.dedupKey, undefined)
  assert.equal(job.submissionId, 'wire-1')
  assert.equal(job.traceParent, trace)
  assert.equal(job.runAt, at)
  assert.deepEqual(job.payload, payload)
  assert.equal(job.attempts, status === 'pending' ? 0 : 1)
  assert.equal(job.fencingToken, status === 'pending' ? '0' : token)
  if (status === 'completed') {
    assert.equal(job.phase, process.env.JOBLOOM_C30_LABEL)
    assert.deepEqual(job.result, result)
    assert.equal(job.activeAttemptId, undefined)
    assert.equal(job.lockedBy, undefined)
    assert.equal(job.lockedUntil, undefined)
  }
}

async function consume(store, id, at) {
  const claim = () => store.claim({ workerId: 'interop-worker', acceptedJobTypes: ['collect'] })
  assert.ok(await store.now() < at)
  assert.deepEqual(await claim(), [])
  while (await store.now() < at) await sleep(25)
  const rows = await claim()
  assert.equal(rows.length, 1)
  const item = rows[0]
  verify(item.job, id, at, 'running')
  assert.equal(item.attempt.jobId, id)
  assert.equal(item.attempt.id, item.job.activeAttemptId)
  assert.equal(item.attempt.attemptNo, token)
  assert.equal(item.attempt.fencingToken, token)
  await store.heartbeat(item.owner, 30000, process.env.JOBLOOM_C30_LABEL)
  verify(await store.complete(item.owner, result), id, at, 'completed')
}

async function publicRow(handler, suffix, collection) {
  // The Fetch handler runs in this process: no external HTTP request is made.
  const request = new Request('https://example.test' + mount + '/api/v1/' + suffix)
  const response = await handler(request)
  assert.equal(response.status, 200)
  assert.match(response.headers.get('content-type'), /^application\/json/)
  assert.equal(response.headers.get('cache-control'), 'no-store')
  const page = await response.json()
  assert.equal(page[collection].length, 1)
  assert.equal(page.next_cursor, undefined)
  const row = page[collection][0]
  for (const field of privateFields) assert.ok(!Object.hasOwn(row, field))
  assert.equal(row.status, 'completed')
  assert.equal(row.fencing_token, token)
  return row
}

async function inspect(store, id, at) {
  const { JobLoom, createFetchHandler } = await import('jobloom/worker')
  verify(await store.getJob(id), id, at, 'completed')
  const receipt = await store.enqueue(request(at))
  assert.equal(receipt.deduplicated, true)
  assert.equal(receipt.priorityBumped, false)
  verify(receipt.job, id, at, 'completed')
  const history = await store.listAttempts(id)
  assert.equal(history.length, 1)
  const attempt = history[0]
  assert.equal(attempt.jobId, id)
  assert.equal(attempt.workerId, 'interop-worker')
  assert.equal(attempt.status, 'completed')
  assert.equal(attempt.attemptNo, token)
  assert.equal(attempt.fencingToken, token)
  assert.equal(attempt.phase, process.env.JOBLOOM_C30_LABEL)
  assert.deepEqual(attempt.result, result)

  const handler = createFetchHandler(new JobLoom({ backend: store }), { mount })
  const job = await publicRow(handler, 'jobs', 'jobs')
  const record = await publicRow(handler, 'jobs/' + encodeURIComponent(id) + '/attempts', 'attempts')
  assert.equal(job.id, id)
  assert.equal(job.attempts, 1)
  assert.equal(job.run_at, new Date(at).toISOString())
  assert.equal(record.id, attempt.id)
  assert.equal(record.job_id, id)
  assert.equal(record.attempt_no, token)
}

// Fixed phases only: the coordinator passes observed proofs, never storage
// queries or executable code. A replay request is issued exactly once.
async function governance(store, phase) {
  const q = process.env.JOBLOOM_M8_LANE
  assert.ok(['east', 'west'].includes(q))
  const key = q + '-A'
  const gates = ['omit', 'zero', 'drop'].map(s => q + '-' + s)
  const claim = queue => store.claim({ queue, workerId: 'ts', limit: 1, acceptedJobTypes: ['fetch'] })
  if (phase === 'm8-race') {
    const rows = await store.claim({ queue: q + '-race', workerId: 'ts', limit: 2, leaseMs: 60000 })
    return { keys: rows.map(row => row.job.concurrencyKey) }
  }
  if (phase === 'm8-register') {
    await store.upsertWorker({ workerId: q, queues: [q], concurrency: 2, ttlMs: 60000 })
    return { ok: true }
  }
  if (phase === 'm8-clean') {
    const guard = await store.tryAcquire('maintenance', 'ts', 30000)
    assert.ok(guard)
    const { workers } = await store.cleanup({ workersMs: 1 }, guard)
    assert.ok(await store.release(guard))
    return { generation: guard.generation, removed: workers }
  }
  if (phase === 'm8-set') {
    await store.pauseQueue(q)
    await store.pauseJobType(q, 'fetch')
    await store.pauseQueue(q + '-idle')
    for (const resourceKey of gates) await store.setResourceLimit({ resourceKey, minIntervalMs: 60000 })
    await store.setResourceLimit({ resourceKey: key, maxConcurrency: 1 })
    const [pressure] = await claim(q + '-429')
    const until = await store.cooldownResource(key, 60000)
    await store.failOrRetry(pressure.owner, { code: 'upstream_429', message: '429', retryAt: until + 60000 })
    return { until }
  }
  if (phase === 'm8-reset') {
    assert.equal((await store.rescueExpiredLeases()).length, 1)
    assert.equal(await store.expireJobs(2), 2)
    await store.setResourceLimit({ resourceKey: key, maxConcurrency: 2 })
    await store.setResourceLimit({ resourceKey: gates[0], maxConcurrency: 2 })
    await store.setResourceLimit({ resourceKey: gates[1], minIntervalMs: 0 })
    assert.ok(await store.deleteResourceLimit(gates[2]))
    await store.setResourceLimit({ resourceKey: gates[2], maxConcurrency: 2 })
    const targets = JSON.parse(process.env.JOBLOOM_M8_TARGETS).map(({ id, fencing_token }) => ({ id, fencingToken: fencing_token }))
    const results = await store.replayDeadJobs({ targets, maxPerSecond: 100 })
    assert.deepEqual(results.map(r => r.id), targets.map(t => t.id))
    assert.deepEqual(results.map(r => r.ok ? 'ok' : r.error.code), ['invalid_state_transition', 'ok', 'already_exists'])
    return { ok: true }
  }

  assert.ok(['m8-claim', 'm8-finish'].includes(phase))
  const finish = phase === 'm8-finish'
  assert.equal(await store.cooldownResource(key, 1), Number(process.env.JOBLOOM_M8_UNTIL))
  for (const gate of gates) {
    const [first] = await claim(gate)
    await store.complete(first.owner)
    assert.deepEqual(await claim(gate), [])
  }
  if (!finish) {
    assert.deepEqual(await claim(q), [])
    await store.resumeQueue(q)
    assert.deepEqual(await claim(q), [])
    await store.resumeJobType(q, 'fetch')
  }
  const calls = []
  for (const queue of finish ? [q] : [q, q + '-run']) {
    let winner
    for (let i = 1; i <= Number(process.env.JOBLOOM_M8_BOUND); i++) {
      const rows = await claim(queue)
      if (!rows.length) continue
      assert.equal(rows.length, 1)
      winner = rows[0]
      calls.push(i)
      break
    }
    assert.equal(winner.job.concurrencyKey, 'B')
    assert.equal(winner.job.attempts, 1)
    if (finish || queue !== q) await store.complete(winner.owner)
    else await store.failOrRetry(winner.owner, { code: 'busy', message: 'busy' })
  }
  if (finish) return { calls }
  assert.equal((await claim(q + '-timeout')).length, 1)
  const rows = await store.previewDeadJobs({ queue: q })
  return { calls, dead: Object.fromEntries(rows.map(j => [j.jobType, { id: j.id, fencing_token: j.fencingToken }])) }
}

async function main() {
  assert.equal(process.env.JOBLOOM_TEST_EPHEMERAL, '1')
  assert.equal(process.argv.length, 3)
  const phase = process.argv[2]
  assert.ok(['produce', 'consume', 'inspect'].includes(phase) || phase.startsWith('m8-'))
  const namespace = process.env.JOBLOOM_C30_NS
  assert.match(namespace, /^c30_[a-f0-9]{16}$/)
  const store = await open(namespace, phase === 'produce')
  try {
    if (phase.startsWith('m8-')) return await governance(store, phase)
    if (phase === 'produce') {
      const at = await store.now() + 2000
      const out = await store.enqueue(request(at))
      assert.equal(out.deduplicated, false)
      assert.equal(out.priorityBumped, false)
      verify(out.job, out.job.id, at, 'pending')
      return { id: out.job.id, at }
    }
    const id = process.env.JOBLOOM_C30_ID
    assert.match(id, /^[a-zA-Z0-9_-]{1,255}$/)
    const at = Number(process.env.JOBLOOM_C30_AT)
    assert.ok(Number.isSafeInteger(at) && at >= 0 && at < 1e14)
    if (phase === 'consume') await consume(store, id, at)
    else await inspect(store, id, at)
    return { ok: true }
  } finally { await store.close() }
}

try {
  process.stdout.write(JSON.stringify(await main()) + '\n')
} catch {
  // Never serialize a credential-bearing driver error, path or assertion dump.
  process.stderr.write('TypeScript interop phase failed\n')
  process.exitCode = 1
}
