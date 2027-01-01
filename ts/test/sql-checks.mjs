import assert from 'node:assert/strict'
import test from 'node:test'
import { scheduleOwner } from 'jobloom/worker'

export function runSqlChecks(name, factory) {
  test(name + ' preflight respects a saturated Run across candidate pages and refuses oversized cleanup', async t => {
    const { store, peer } = await factory(t)
    const batch = await store.submitRun({
      taskType: 'bulk', runConcurrency: 2,
      items: Array.from({ length: 1025 }, () => ({ priority: 100 })),
    })
    const { job } = await store.enqueue({ jobType: 'interactive' })
    const claims = await peer.claim({ workerId: 'worker', limit: 4 })
    assert.deepEqual(claims.map(c => c.job.runId), [batch.id, batch.id, undefined])
    assert.equal(claims[2].job.id, job.id)
    assert.equal((await store.getRun(batch.id)).runningItems, 2)
    await store.cancelRun(batch.id)
    await store.complete(claims[2].owner)
    await new Promise(resolve => setTimeout(resolve, 5))
    assert.deepEqual(await peer.cleanup({ jobsMs: 1 }), { jobs: 1, runs: 0, scheduleRuns: 0, workers: 0 })
    assert.equal((await store.getRun(batch.id)).cancelledItems, 1025)
    assert.equal((await store.queueStats())[0].cancelled, 1025)
  })

  test(name + ' strict multi-chunk rollback, receipt race, JSON and bytewise pagination', async t => {
    const { store, peer } = await factory(t)
    const request = {
      jobType: 'fetch', dedupKey: 'one', submissionId: 'same', payload: { name: '音楽', ids: ['9007199254740993'] },
      traceParent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
    }
    const [first, second] = await Promise.all([store.enqueue(request), peer.enqueue(request)])
    assert.equal(first.job.id, second.job.id)
    assert.notEqual(first.deduplicated, second.deduplicated)
    assert.deepEqual((await peer.getJob(first.job.id)).payload, request.payload)
    assert.equal((await peer.getJob(first.job.id)).traceParent, request.traceParent)
    const chunk = Array.from({ length: 130 }, (_, i) => ({ jobType: 'other', dedupKey: 'batch-' + i }))
    await assert.rejects(store.enqueueBatch([...chunk, request]), { code: 'already_exists' })
    await assert.rejects(store.submitRun({
      taskType: 'other', items: [...chunk, { dedupKey: 'one' }],
    }), { code: 'already_exists' })
    assert.equal((await peer.listRuns()).length, 0)
    assert.equal((await peer.listJobs()).length, 1)
    const jobs = await store.enqueueBatch(chunk)
    const seen = []
    let before
    for (;;) {
      const page = await peer.listJobs({ jobType: 'other', limit: 11, before })
      if (!page.length) break
      assert.ok(page.length <= 11)
      seen.push(...page.map(j => j.id))
      before = { ms: page.at(-1).createdAt, id: page.at(-1).id }
    }
    assert.deepEqual(seen, jobs.map(j => j.id).sort().reverse())
    const [c] = await store.claim({ workerId: 'a', acceptedJobTypes: ['fetch'] })
    await store.complete(c.owner, null)
    const again = await peer.enqueue(request)
    assert.equal(again.job.id, c.job.id)
    assert.equal(again.job.result, null)
    assert.equal((await peer.listAttempts(c.job.id))[0].result, null)
    await store.cacheSet('v1:cached', null)
    assert.equal(await peer.cacheGet('v1:cached'), null)
    await peer.cacheSet('v1:cached', {}, await peer.now())
    assert.equal(await store.cacheGet('v1:cached'), undefined)
  })

  test(name + ' competing workers, independent namespaces and inspection-only handles', async t => {
    const { store, peer, open } = await factory(t)
    const other = await open({ autoMigrate: true, naming: { tablePrefix: 'other_' } })
    const reader = await open({ readOnly: true })
    await assert.rejects(open({ autoMigrate: true, readOnly: true }), { code: 'invalid_argument' })
    const run = await store.submitRun({
      taskType: 'batch', runConcurrency: 3,
      items: Array.from({ length: 18 }, (_, i) => ({ itemKey: String(i) })),
    })
    assert.equal((await reader.getRun(run.id)).totalItems, 18)
    assert.equal((await other.listJobs()).length, 0)
    await assert.rejects(other.getRun(run.id), { code: 'not_found' })
    await assert.rejects(reader.claim({ workerId: 'denied' }), { code: 'forbidden' })
    await assert.rejects(reader.pauseRun(run.id), { code: 'forbidden' })
    await assert.rejects(reader.enqueue({ jobType: 'denied' }), { code: 'forbidden' })
    await assert.rejects(reader.cacheSet('denied', 1), { code: 'forbidden' })
    await assert.rejects(reader.cleanup({ jobsMs: 1 }), { code: 'forbidden' })
    const all = new Set()
    for (let i = 0; i < 6; i++) {
      const issued = (await Promise.all([store, peer, store, peer].map((b, j) =>
        b.claim({ workerId: 'w' + j, limit: 10 })))).flat()
      assert.equal(issued.length, 3)
      assert.equal((await reader.getRun(run.id)).runningItems, 3)
      for (const c of issued) {
        assert.equal(c.job.runId, run.id)
        assert.equal(all.has(c.job.id), false)
        all.add(c.job.id)
      }
      await Promise.all(issued.map((c, i) => (i % 2 ? store : peer).complete(c.owner)))
      assert.equal((await reader.getRun(run.id)).runningItems, 0)
    }
    assert.equal(all.size, 18)
    assert.equal((await reader.getRun(run.id)).status, 'completed')
  })

  test(name + ' definition edits, stale clocks, leader proof, active lease retention and manual reentry', async t => {
    const f = await factory(t)
    const b = f.store, other = f.peer
    const def = { id: 'calendar:daily', intervalSeconds: 60, mode: 'leader', allowConcurrent: true }
    const due = await b.now()
    const s = await b.upsertSchedule(def, due)
    assert.equal((await other.upsertSchedule(def, due + 20000)).nextRunAt, due)
    const old = await b.tryAcquire('scheduler', 'owner', 5000)
    assert.equal(await other.tryAcquire('scheduler', 'other', 5000), undefined)
    assert.equal(await b.release(old), true)
    assert.equal(old.lost.aborted, true)
    const guard = await other.tryAcquire('scheduler', 'owner', 5000)
    assert.ok(BigInt(guard.generation) > BigInt(old.generation))
    const automatic = {
      scheduleId: s.id, instanceId: 'owner', triggerSource: 'schedule',
      expectedRevision: 1, scheduledFor: due, nextRunAt: due + 60000,
    }
    await assert.rejects(b.claimScheduleRun({ ...automatic, leader: old }), { code: 'fencing_mismatch' })
    const active = await other.claimScheduleRun({ ...automatic, leader: guard })
    await b.heartbeatScheduleRun(scheduleOwner(active), 30000)
    const manual = () => b.claimScheduleRun({ scheduleId: s.id, instanceId: 'manual', triggerSource: 'manual' })
    for (let n = 0; n < 3; n++) {
      const row = await manual()
      await b.finishScheduleRun(scheduleOwner(row), { status: 'failed', errorMessage: 'sample' })
    }
    const retained = await b.listScheduleRuns(s.id)
    assert.equal(retained.length, 4)
    assert.equal(retained.filter(row => row.status === 'running')[0].id, active.id)
    await b.pauseSchedule(s.id)
    const changed = await b.upsertSchedule({ ...def, allowConcurrent: false }, due + 120000)
    assert.equal(changed.revision, 2)
    assert.equal(changed.paused, true)
    await assert.rejects(manual(), { code: 'schedule_already_running' })
    await b.finishScheduleRun(scheduleOwner(active), { status: 'completed' })
    assert.equal((await b.listScheduleRuns(s.id)).length, 4)
    const bypass = await manual()
    assert.equal((await b.getSchedule(s.id)).nextRunAt, due + 120000)
    assert.equal((await b.getSchedule(s.id)).runningRunId, bypass.id)
    await b.finishScheduleRun(scheduleOwner(bypass), { status: 'completed' })
    await b.resumeSchedule(s.id)
    await assert.rejects(b.claimScheduleRun({ ...automatic, leader: guard }), { code: 'invalid_state_transition' })
    assert.equal((await b.getSchedule(s.id)).consecutiveFailures, 0)
    assert.equal(await other.release(guard), true)
  })
}

export async function exactOrdinals(store, peer, seedJob, seedGeneration) {
  const { job } = await store.enqueue({ jobType: 'fetch', payload: { amount: '9007199254740993' } })
  await seedJob(job.id, '9007199254740992')
  const [c] = await peer.claim({ workerId: 'owner' })
  assert.equal(c.job.fencingToken, '9007199254740993')
  assert.equal(c.attempt.fencingToken, '9007199254740993')
  assert.equal(c.attempt.attemptNo, '9007199254740993')
  await assert.rejects(store.complete({ ...c.owner, fencingToken: '9007199254740992' }), { code: 'fencing_mismatch' })
  await store.heartbeat(c.owner, 30000, 'alive')
  await store.complete(c.owner, { done: true })
  const [attempt] = await peer.listAttempts(job.id)
  assert.equal(attempt.attemptNo, '9007199254740993')
  assert.equal(attempt.phase, 'alive')
  const initial = await store.tryAcquire('scheduler', 'a', 5000)
  assert.ok(await store.release(initial))
  await seedGeneration('9007199254740992')
  const leader = await peer.tryAcquire('scheduler', 'b', 5000)
  assert.equal(leader.generation, '9007199254740993')
  const renewed = await peer.renew(leader, 10000)
  assert.equal(renewed.generation, leader.generation)
  assert.equal(renewed.lost, leader.lost)
  assert.ok(await peer.release(renewed))
  await seedGeneration('9223372036854775806')
  const last = await store.tryAcquire('scheduler', 'a', 5000)
  assert.equal(last.generation, '9223372036854775807')
  assert.ok(await store.release(last))
  await assert.rejects(peer.tryAcquire('scheduler', 'b', 5000), { code: 'invalid_state_transition' })
}
