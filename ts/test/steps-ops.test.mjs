import assert from 'node:assert/strict'
import test from 'node:test'
import { JobLoomOpsClient, validJobSteps } from 'jobloom'
import { createFetchHandler, createReadOnlyHandler, JobLoom } from 'jobloom/worker'
import { controls } from './governance-fixture.mjs'
import { open } from './redis-fixture.mjs'
import { steps } from './steps-fixture.mjs'

const base = 'https://example.test'
const client = handler => new JobLoomOpsClient(base, { fetch: (url, init) => handler(new Request(url, init)) })
const instant = ms => new Date(ms).toISOString()
const forbidden = { code: 'forbidden' }

steps('C84', async (t, f, vector) => {
  const { store, peer, name } = f
  const { job: { id } } = await store.enqueue({ jobType: 'work' })
  const { committed_attempt, reused_attempt } = vector.initial_state.jobs.j
  await f.seed(id, (BigInt(committed_attempt) - 1n).toString())
  const [first] = await store.claim(controls)
  const key = 'PRIVATE_KEY@v1', label = 'reviewed', raw = '"PRIVATE_VALUE"'
  await store.commitStep(first.owner, key, raw, label)
  await store.failOrRetry(first.owner, { message: 'retry', retryAt: await store.now() })
  const [second] = await peer.claim(controls)
  assert.equal(await store.loadStep(second.owner, key), raw)
  const reader = name === 'memory' ? peer : name === 'redis'
    ? await open(t, { ...f.opts, readOnly: true })
    : await f.open({ readOnly: true })
  if (name !== 'memory') {
    await assert.rejects(reader.loadStep(second.owner, key), forbidden)
    await assert.rejects(reader.commitStep(second.owner, key, raw, label), forbidden)
  }
  const [metadata] = (await reader.listJobSteps(id)).steps
  const row = {
    ordinal: 1, label, size_bytes: Buffer.byteLength(raw), committed_attempt, reused_attempt,
    committed_at: instant(metadata.committedAt), reused_at: instant(metadata.reusedAt),
  }
  const spy = t.mock.method(reader, 'listJobSteps')
  const app = new JobLoom({ backend: store })
  const mount = actor => createReadOnlyHandler(reader, () => app.health(), {
    authorize: (_, permission) => vector.initial_state.ops.grants[actor] === permission, publicLabels: [label],
  })
  for (const step of vector.steps) {
    const path = step.path.replace('{j}', id).replace('{gone}', 'gone')
    const response = await mount(step.actor)(new Request(base + path))
    assert.equal(response.status, step.expect.status)
    const text = await response.text()
    assert.doesNotMatch(text, /PRIVATE_|fencing_token|attempt_id|step_key|result_json|trace|stack/)
    if (response.ok) {
      const target = step.expect.present ? id : 'gone'
      assert.deepEqual(JSON.parse(text), {
        job_id: target, present: step.expect.present, steps: step.expect.count ? [row] : [],
      })
    } else assert.equal(spy.mock.callCount(), 0)
  }
  assert.equal((await mount('other')(new Request(base + '/api/v1/jobs/%GG/steps?bad'))).status, 403)
  assert.equal((await mount('reader')(new Request(base + '/api/v1/jobs/' + id + '/steps', { method: 'POST' }))).status, 404)
  const ops = client(mount('reader'))
  assert.deepEqual(await ops.listJobSteps(id), { job_id: id, present: true, steps: [row] })
  const writer = client(createFetchHandler(app, { writes: true, authorize: () => true }))
  assert.deepEqual(await writer.listJobSteps(id), { job_id: id, present: true, steps: [{ ...row, label: null }] })
  const { job } = await store.enqueue({ jobType: 'work' })
  assert.deepEqual(await writer.listJobSteps(job.id), { job_id: job.id, present: true, steps: [] })
  assert.deepEqual(await writer.listJobSteps('gone'), { job_id: 'gone', present: false, steps: [] })
})

test('Fetch reader rejects mismatched, overexposed and malformed adapters; a missing capability is a 404', async () => {
  const app = new JobLoom()
  const row = { ordinal: 1, sizeBytes: 4, committedAt: 1, committedAttempt: '1' }
  const view = { jobId: 'j', present: true, steps: [row] }
  for (const timeline of [{ ...view, jobId: 'other' }, { ...view, present: false }, { ...view, key: 'PRIVATE_VALUE' },
    { ...view, steps: [{ ...row, resultJson: 'PRIVATE_VALUE' }] }, { ...view, steps: [{ ...row, reusedAttempt: '2' }] },
    { ...view, steps: Array(33).fill(row) }]) {
    const reader = { listJobSteps: () => timeline }
    const response = await createReadOnlyHandler(reader, () => app.health())(new Request(base + '/api/v1/jobs/j/steps'))
    assert.equal(response.status, 500)
    assert.doesNotMatch(await response.text(), /PRIVATE_VALUE/)
  }
  await assert.rejects(client(createReadOnlyHandler({}, () => app.health())).listJobSteps('j'), { status: 404 })
})

test('browser rejects oversized, duplicate, lossy or overexposed timelines without surfacing raw data', async () => {
  const row = {
    ordinal: 1, label: 'safe', size_bytes: 4, committed_attempt: '9223372036854775806',
    committed_at: instant(2), reused_attempt: '9223372036854775807', reused_at: instant(1),
  }
  const view = { job_id: 'j', present: true, steps: [row] }
  const raw = JSON.stringify(view)
  assert.equal(validJobSteps(view, 'j'), true) // a later attempt may have an earlier wall clock
  const invalid = [
    { ...view, job_id: 'wrong' }, { ...view, present: false }, { ...view, next_cursor: null },
    { ...view, steps: Array.from({ length: 33 }, (_, i) => ({ ...row, ordinal: i + 1 })) },
    { ...view, steps: Array.from({ length: 5 }, (_, i) => ({ ...row, ordinal: i + 1, size_bytes: 4096 })) },
  ]
  for (const bad of [
    { ordinal: 2 }, { size_bytes: 4097 }, { size_bytes: 0 }, { label: ' ' }, { label: '\ud800' }, { label: undefined },
    { committed_attempt: '0' }, { committed_attempt: '01' }, { committed_attempt: 1 }, { committed_at: 'yesterday' },
    { reused_attempt: row.committed_attempt }, { reused_attempt: '9223372036854775808' },
    { reused_at: null }, { reused_attempt: null }, { step_key: 'PRIVATE_KEY' }, { result_json: 'PRIVATE_VALUE' },
    { attempt_id: 'PRIVATE_ATTEMPT' }, { fencing_token: '1' }, { stack: 'PRIVATE_STACK' },
  ]) invalid.push({ ...view, steps: [{ ...row, ...bad }] })
  const invalidBytes = Buffer.from(raw)
  invalidBytes[invalidBytes.indexOf('safe')] = 255
  for (const data of [
    ...invalid.map(value => JSON.stringify(value)), invalidBytes, ' '.repeat(65537) + raw,
    raw.replace('"safe"', '"PRIVATE_LABEL","la\\u0062el":"safe"'),
    raw.replace('"ordinal":1', '"ordinal":1.0'), raw.replace('"size_bytes":4', '"size_bytes":4e0'),
  ]) {
    await assert.rejects(client(() => new Response(data)).listJobSteps('j'), error => {
      assert.equal(error.code, 'invalid_response')
      assert.doesNotMatch(String(error), /PRIVATE_/)
      return true
    })
  }
})
