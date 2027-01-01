import assert from 'node:assert/strict'
import { JobLoom } from 'jobloom/worker'
import { declare, dispatch, finish, forbidden, scheduler, seedGeneration } from './dispatch-fixture.mjs'
import { changed, controls, invalid, missing, stale } from './governance-fixture.mjs'

const submit = (options = {}) => ({ taskType: 'fetch', items: [{ itemKey: 'x' }], onFinish: finish, ...options })
const reports = { ...controls, queue: 'reports' }

dispatch('C65', async (_t, { store, peer }) => {
  let grants = 0
  const app = new JobLoom({ backend: store, authorizeFinish(input) {
    grants++
    assert.deepEqual(input.target.payload, finish.payload)
    input.target.payload.format = 'modified'
    return input.target.queue === 'reports'
  } })
  const input = submit({ onFinish: structuredClone(finish), runConcurrency: 2, items: [
    { itemKey: 'x', priority: 1 }, { itemKey: 'y' },
  ] })
  await assert.rejects(new JobLoom({ backend: peer }).submitRun(input), forbidden)
  for (const extra of [{ when: [] }, { when: ['completed', 'completed'] }, { when: ['running'] },
    { dedupKey: 'no' }, { expiresAt: 1 }, { payload: '界'.repeat(6000) }, { onFinish: finish }]) {
    await assert.rejects(app.submitRun(submit({ onFinish: { ...finish, ...extra } })), invalid)
  }
  const pending = app.submitRun(input)
  input.onFinish.payload.format = 'raced'
  const { id } = await pending
  const [x] = await store.claim(controls), [y] = await peer.claim({ ...controls, workerId: 'b' })
  assert.deepEqual([x.job.itemKey, y.job.itemKey], ['x', 'y'])
  await Promise.all([store.complete(x.owner), peer.complete(y.owner)])
  await assert.rejects(store.complete(x.owner), stale)
  const [report] = await peer.claim(reports)
  assert.equal(report.job.runId, undefined)
  assert.equal(report.job.maxAttempts, 3)
  assert.equal(report.job.priority, 0)
  assert.deepEqual(report.job.payload.input, finish.payload)
  await peer.failOrRetry(report.owner, { message: 'failed independently' })
  const run = await store.getRun(id)
  assert.equal(run.runningItems, 0)
  assert.equal(run.status, 'completed')
  assert.equal(run.completedItems, 2)
  assert.equal(run.totalItems, 2)
  assert.deepEqual(report.job.payload.run, {
    run_id: id, terminal_generation: '1', status: 'completed', total_items: 2, completed_items: 2,
    failed_items: 0, cancelled_items: 0, finished_at_ms: run.finishedAt,
  })
  assert.deepEqual(await app.listRunFinishes(id), {
    truncated: false, finishes: [{
      runId: id, terminalGeneration: '1', status: 'completed', totalItems: 2, completedItems: 2,
      failedItems: 0, cancelledItems: 0, finishedAt: run.finishedAt,
      outcome: 'enqueued', jobId: report.job.id, jobStatus: 'dead',
    }],
  })
  assert.equal(grants, 1)
  assert.equal((await store.listJobs()).length, 3)
})

dispatch('C65', async (_t, { store, peer }) => {
  const text = '界'.repeat(5460) + 'xx'
  assert.equal(Buffer.byteLength(JSON.stringify(text)), 16384)
  const request = payload => ({ queue: 'reports', jobType: 'summarize', payload })
  const large = request(text + 'x')
  await assert.rejects(store.declareSchedule(declare('s', large)), invalid)
  await assert.rejects(store.submitRun(submit({ onFinish: large })), invalid)
  assert.deepEqual(await peer.listJobs(), [])
  assert.deepEqual(await peer.listRuns(), [])
  assert.deepEqual(await peer.listSchedules(), [])
  const app = scheduler(store)
  await app.declareSchedule(declare('s', request(text)))
  const delivery = await app.dispatchScheduleNow('s', 1, 'a'.repeat(32))
  assert.equal((await peer.getJob(delivery.jobId)).payload, text)
  const { id } = await store.submitRun(submit({ onFinish: request(text) }))
  await peer.cancelRun(id)
  const [report] = (await store.listRunFinishes(id)).finishes
  assert.equal((await store.getJob(report.jobId)).payload.input, text)
}, 'exact UTF-8 byte boundary on both private targets')

dispatch('C66', async (_t, { store, peer, at }) => {
  const { id } = await store.submitRun(submit())
  const [member] = await store.claim(controls)
  const dead = await store.failOrRetry(member.owner, { message: 'permanent' })
  const failed = await peer.getRun(id)
  assert.equal(failed.status, 'failed')
  const [original] = (await peer.listRunFinishes(id)).finishes
  for (const child of [await peer.rerunFailed(id), await peer.cloneRun(id)]) {
    assert.equal(child.parentRunId, id)
    await store.cancelRun(child.id)
    assert.deepEqual(await peer.listRunFinishes(child.id), { finishes: [], truncated: false })
  }
  await at(dead.finishedAt + 1)
  await peer.retryDeadJob(dead.id)
  const open = await store.getRun(id)
  assert.equal(open.status, 'running')
  assert.equal(open.finishedAt, undefined)
  assert.equal(open.terminalGeneration, '1')
  const [retry] = await store.claim(controls)
  assert.equal(retry.job.id, dead.id)
  assert.equal(retry.job.fencingToken, '2')
  const done = await store.complete(retry.owner)
  const run = await peer.getRun(id)
  assert.equal(run.status, 'completed')
  assert.equal(run.failedItems, 0)
  const { finishes } = await peer.listRunFinishes(id)
  assert.deepEqual(finishes[1], original)
  assert.deepEqual(finishes.map(r => [r.terminalGeneration, r.status, r.completedItems, r.failedItems, r.finishedAt]), [
    ['2', 'completed', 1, 0, done.finishedAt], ['1', 'failed', 0, 1, dead.finishedAt],
  ])
  assert.equal(new Set(finishes.map(r => r.jobId)).size, 2)
  assert.ok(finishes.every(r => r.jobStatus === 'pending'))
  assert.equal((await store.listJobs()).length, 5)
})

dispatch('C67', async (_t, { store, peer }) => {
  const request = submit({ onFinish: { ...finish, when: ['cancelled'] } })
  const { id } = await store.submitRun(request)
  const [first] = await store.claim(controls)
  const pair = await Promise.allSettled([store.complete(first.owner), peer.cancelRun(id)])
  const cancelled = pair[1].status === 'fulfilled'
  const errors = pair.filter(r => r.status === 'rejected').map(r => r.reason.code)
  assert.deepEqual(errors, [cancelled ? stale.code : changed.code])
  const { finishes } = await peer.listRunFinishes(id)
  assert.deepEqual(finishes.map(r => [r.terminalGeneration, r.status, r.outcome, r.completedItems, r.cancelledItems]),
    [cancelled ? ['1', 'cancelled', 'enqueued', 0, 1] : ['1', 'completed', 'skipped', 1, 0]])
  assert.equal(!!finishes[0].jobId, cancelled)
  assert.equal((await store.listJobs()).length, cancelled ? 2 : 1)

  // Settle both deterministic branches too, including multi-member cancellation.
  for (const cancel of [false, true]) {
    const next = await store.submitRun({ ...request, items: cancel ? [{}, {}, {}] : [{}] })
    const [claim] = await store.claim(controls)
    if (cancel) {
      await peer.cancelRun(next.id)
      await assert.rejects(store.complete(claim.owner), stale)
    } else {
      await store.complete(claim.owner)
      await assert.rejects(peer.cancelRun(next.id), changed)
    }
    const rows = (await peer.listRunFinishes(next.id)).finishes
    assert.equal(rows.length, 1)
    assert.equal(rows[0].cancelledItems, cancel ? 3 : 0)
    assert.equal(rows[0].outcome, cancel ? 'enqueued' : 'skipped')
    assert.equal(rows[0].jobStatus, cancel ? 'pending' : undefined)
  }
})

dispatch('C68', async (_t, { store, peer, at, controlled }) => {
  const end = await store.now() + (controlled ? 100 : 450)
  const mixed = await store.submitRun(submit({ items: [{ itemKey: 'x', priority: 2 }, { itemKey: 'y', expiresAt: end }] }))
  const [x] = await peer.claim(controls)
  assert.equal(x.job.itemKey, 'x')
  await store.complete(x.owner)
  await peer.pauseRun(mixed.id)
  const lost = await store.submitRun(submit({ maxAttempts: 1, items: [{ executionTimeoutMs: 95 }] }))
  const [timeout] = await store.claim(controls)
  const cancelled = await store.submitRun(submit())
  const [single] = await peer.listJobs({ runId: cancelled.id })
  await peer.cancelJob(single.id)
  await at(Math.max(end, timeout.attempt.executionDeadline))
  assert.equal(await peer.expireJobs(1), 1)
  assert.deepEqual(await peer.rescueExpiredLeases(), [timeout.job.id])
  await assert.rejects(store.complete(timeout.owner), stale)
  assert.equal(await peer.expireJobs(), 0)
  assert.deepEqual(await peer.rescueExpiredLeases(), [])
  const rows = []
  for (const run of [mixed, lost, cancelled]) rows.push(...(await store.listRunFinishes(run.id)).finishes)
  assert.deepEqual(rows.map(r => [r.status, r.completedItems, r.failedItems, r.cancelledItems]), [
    ['partial_failed', 1, 0, 1], ['failed', 0, 1, 0], ['failed', 0, 0, 1],
  ])
  assert.ok(rows.every(r => r.terminalGeneration === '1' && r.outcome === 'enqueued' && r.jobStatus === 'pending'))
  assert.equal(new Set(rows.map(r => r.jobId)).size, 3)
  assert.equal((await store.listJobs()).length, 7)
})

dispatch('C68', async (_t, { store, peer }) => {
  const worker = new JobLoom({ backend: peer })
  let calls = 0
  worker.registerJob('fetch', () => { calls++ }, { cache: { ttlMs: 60000 } })
  const cacheKey = 'v1:fixture'
  await store.cacheSet(cacheKey, { hit: true }, await store.now() + 60000)
  const cached = await store.submitRun(submit({ items: [{ cacheKey }] }))
  assert.equal(await worker.runOnce(), 1)
  assert.equal(calls, 0)
  const exhausted = await store.submitRun(submit({ maxAttempts: 1 }))
  const [last] = await peer.claim(controls)
  const result = await peer.failOrRetry(last.owner, { message: 'retryable', retryAt: await peer.now() + 10000 })
  assert.equal(result.status, 'dead')
  const keyed = await store.submitRun(submit({ items: [{ dedupKey: 'member' }] }))
  const [job] = await peer.listJobs({ runId: keyed.id })
  await peer.cancelByDedupKey('default', 'member', job.id, job.fencingToken)
  for (const [source, status] of [[cached, 'completed'], [exhausted, 'failed'], [keyed, 'failed']]) {
    const { finishes } = await store.listRunFinishes(source.id)
    assert.deepEqual(finishes.map(r => [r.status, r.terminalGeneration, r.jobStatus]), [[status, '1', 'pending']])
  }
}, 'cache hit, exhausted retry and conditional member cancellation')

dispatch('C69', async (t, f) => {
  const { store, peer, at } = f
  const { id } = await store.submitRun(submit())
  await seedGeneration(t, f, id)
  const [member] = await store.claim(controls)
  const done = await peer.complete(member.owner)
  const history = await peer.listRunFinishes(id)
  assert.equal(history.truncated, true)
  const latest = '9007199254740993'
  assert.deepEqual(history.finishes.map(r => r.terminalGeneration),
    Array.from({ length: 16 }, (_, n) => (BigInt(latest) - BigInt(n)).toString()))
  assert.ok(history.finishes.slice(1).every(r => r.jobStatus === null))
  await at(done.finishedAt + 2)
  const result = await peer.cleanup({ jobsMs: 1, limit: 1 })
  assert.equal(result.runs, 1)
  assert.equal(result.jobs, 1)
  await assert.rejects(store.getRun(id), missing)
  await assert.rejects(store.listRunFinishes(id), missing)
  const [report] = await store.claim(reports)
  assert.equal(report.job.id, history.finishes[0].jobId)
  assert.equal(report.job.payload.run.terminal_generation, latest)
  assert.equal((await peer.complete(report.owner)).status, 'completed')
  assert.deepEqual(await store.claim(reports), [])

  // Exhaustion must reject a reopen before changing either member or history.
  const final = await store.submitRun(submit())
  await seedGeneration(t, f, final.id, '9223372036854775806')
  const [last] = await store.claim(controls)
  await store.failOrRetry(last.owner, { message: 'last' })
  await assert.rejects(peer.retryDeadJob(last.job.id), changed)
  assert.equal((await store.getJob(last.job.id)).status, 'dead')
  assert.equal((await store.getRun(final.id)).terminalGeneration, '9223372036854775807')
})

dispatch('C69', async (_t, { store, peer, at }) => {
  const { id } = await store.submitRun(submit())
  const jobs = []
  for (let generation = 1; generation <= 17; generation++) {
    const [member] = await store.claim(controls)
    await store.failOrRetry(member.owner, { message: 'terminal' })
    const history = await peer.listRunFinishes(id)
    assert.equal(history.truncated, generation > 16)
    assert.equal(history.finishes.length, Math.min(16, generation))
    const row = history.finishes[0]
    assert.equal(row.terminalGeneration, String(generation))
    jobs.push(row.jobId)
    if (generation < 17) await peer.retryDeadJob(member.job.id)
  }
  assert.equal(new Set(jobs).size, 17)
  assert.equal((await store.getJob(jobs[0])).status, 'pending')
  const done = await peer.cancelJob(jobs.at(-1))
  await at(done.finishedAt + 2)
  assert.equal((await store.cleanup({ jobsMs: 1 })).jobs, 1)
  const { finishes } = await peer.listRunFinishes(id)
  assert.deepEqual(finishes.map(r => r.jobId), jobs.slice(1).reverse())
  assert.equal(finishes[0].jobStatus, null)
  assert.equal((await store.getRun(id)).status, 'failed')
}, '17 real generations and target cleanup without source deletion')
