// Native runner shared by actual adapters. Translate every backend step and
// compare its postconditions; a new operation or unhandled field fails closed.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { parse } from 'yaml'
import {
  createFetchHandler, JobLoom, JobLoomError, nextAfter, RetryAfter, scheduleOwner,
} from 'jobloom/worker'

const spec = parse(readFileSync(new URL('../../spec/v1/conformance/scenarios.yaml', import.meta.url), 'utf8'))
const codeOf = vector => vector.id.slice(0, 3)
const key = (aliases, id) => Object.keys(aliases).find(k => aliases[k] === id)
const ordered = attempts => [...attempts].sort((a, b) => BigInt(a.attemptNo) < BigInt(b.attemptNo) ? -1 : 1)

function input(row) {
  return {
    itemKey: row.item_key, dedupKey: row.dedup_key, priority: row.priority,
    payload: row.payload_json, cacheKey: row.cache_key, traceParent: row.trace_parent,
  }
}

// Live backends use their own clock: rebase inclusive deadlines onto observed
// leases. Never inject a fixture timestamp as the authority for a durable write.
class Scenario {
  jobs = {}
  runs = {}
  claims = {}
  executions = {}
  races = {}
  deadlines = new Map()

  constructor(vector, fixture, origin) {
    this.vector = vector
    this.store = fixture.store
    this.peer = fixture.peer ?? fixture.store
    this.advance = fixture.advanceTo
    this.origin = origin
  }

  async at(ms) {
    if (this.advance) {
      await this.advance(this.origin + ms)
      return
    }
    const target = this.deadlines.get(ms) ?? this.origin + ms
    // Leave a safe margin for live pre-deadline probes; the Memory adapter
    // tests the exact one-millisecond edge instead.
    const margin = [499, 999].includes(ms) ? 150 : ms === 900 ? 100 : 0
    for (;;) {
      const remaining = target - margin - await this.store.now()
      if (remaining <= 0) return
      await sleep(Math.min(remaining, 40))
    }
  }

  relative(ms) { return ms === undefined ? null : ms - this.origin }

  enqueueRequest(row) {
    const def = spec.defaults.job
    return {
      ...input(row), queue: row.queue ?? def.queue, jobType: row.job_type ?? def.job_type,
      maxAttempts: row.max_attempts ?? def.max_attempts,
      runAt: this.origin + (row.run_at_ms ?? row.at_ms ?? def.run_at_ms),
    }
  }

  runRequest(row) {
    return {
      taskType: row.task_type ?? spec.defaults.job.job_type, queue: row.queue,
      maxAttempts: row.max_attempts, runConcurrency: row.run_concurrency,
      metadata: row.metadata_json, items: row.items.map(input),
    }
  }

  async seed() {
    const state = this.vector.initial_state
    for (const [name, fields] of Object.entries(state.jobs ?? {})) {
      const out = await this.store.enqueue(this.enqueueRequest(fields))
      assert.equal(out.deduplicated, false)
      this.jobs[name] = out.job.id
    }
    if (codeOf(this.vector) === 'C02' && this.jobs.same_a > this.jobs.same_b) {
      ;[this.jobs.same_a, this.jobs.same_b] = [this.jobs.same_b, this.jobs.same_a]
    }
    for (const [name, fields] of Object.entries(state.runs ?? {})) {
      const run = await this.store.submitRun(this.runRequest(fields))
      this.runs[name] = run.id
      const items = await this.store.listJobs({ runId: run.id })
      assert.equal(items.length, fields.items.length)
      for (const item of items) this.jobs[item.itemKey] = item.id
    }
    for (const [id, fields] of Object.entries(state.schedules ?? {})) {
      const row = await this.store.upsertSchedule({
        id, intervalSeconds: fields.interval_seconds, allowConcurrent: fields.allow_concurrent,
      }, this.origin + fields.next_run_at_ms)
      assert.equal(row.revision, fields.revision ?? 1)
    }
  }

  // Partial assertions apply only to object keys. Lists must match exactly;
  // step aliases refer to original claim snapshots rather than fresh owners.
  match(actual, expected, path = '') {
    if (Array.isArray(expected)) {
      if (path.endsWith('.item_keys') || path.endsWith('.dlq')) {
        assert.deepEqual([...actual].sort(), [...expected].sort(), path)
      } else assert.deepEqual(actual, expected, path)
    } else if (expected && typeof expected === 'object') {
      for (const [field, value] of Object.entries(expected)) {
        assert.ok(actual && Object.hasOwn(actual, field), 'missing assertion ' + path + '.' + field)
        this.match(actual[field], value, path + '.' + field)
      }
    } else if (path.endsWith('.attempt_no')) {
      assert.equal(actual, String(expected), path)
    } else if (!this.advance && typeof expected === 'number' && path.endsWith('.locked_until_ms')) {
      assert.equal(actual, (this.deadlines.get(expected) ?? this.origin + expected) - this.origin, path)
    } else if (!this.advance && typeof expected === 'number' &&
      (path.endsWith('.finished_at_ms') || (path.endsWith('.run_at_ms') && codeOf(this.vector) === 'C08'))) {
      assert.ok(Number.isInteger(actual) && actual >= expected && actual <= this.observed, path)
    } else assert.equal(actual, expected, path)
  }

  async snapshot() {
    const b = this.store, jobs = {}, attempts = {}, runs = {}, schedules = {}, executions = {}, claimed = {}
    const rows = await b.listJobs({ limit: 201 })
    const batches = await b.listRuns({ limit: 201 })
    let attemptCount = 0
    for (const job of rows) {
      const list = ordered(await b.listAttempts(job.id))
      attemptCount += list.length
      const name = key(this.jobs, job.id)
      if (name) {
        jobs[name] = {
          status: job.status, priority: job.priority, attempts: job.attempts, active_attempt_id: job.activeAttemptId ?? null,
          active_attempt: Object.keys(this.claims).find(k => this.claims[k][0]?.attempt.id === job.activeAttemptId),
          locked_by: job.lockedBy ?? null, locked_until_ms: this.relative(job.lockedUntil), fencing_token: job.fencingToken,
          run_id: job.runId ?? null, payload_json: job.payload, result_json: job.result,
          run_at_ms: this.relative(job.runAt), attempt_statuses: list.map(a => a.status),
        }
      }
      for (const a of list) {
        const alias = Object.keys(this.claims).find(k => this.claims[k][0]?.attempt.id === a.id)
        if (alias) attempts[alias] = {
          status: a.status, attempt_no: a.attemptNo, phase: a.phase, worker_id: a.workerId,
          finished_at_ms: this.relative(a.finishedAt), result_json: a.result,
        }
      }
    }
    for (const [alias, id] of Object.entries(this.runs)) {
      const r = await b.getRun(id)
      runs[alias] = {
        status: r.status, control_status: r.controlStatus, total_items: r.totalItems, running_items: r.runningItems,
        completed_items: r.completedItems, failed_items: r.failedItems, cancelled_items: r.cancelledItems,
        parent: key(this.runs, r.parentRunId), rerun_kind: r.rerunKind,
        metadata_json: r.metadata, finished_at_ms: this.relative(r.finishedAt),
        item_keys: rows.filter(j => j.runId === id).map(j => j.itemKey),
      }
      assert.equal(r.totalItems, rows.filter(j => j.runId === id).length)
      assert.ok(r.runningItems <= r.runConcurrency)
    }
    for (const s of await b.listSchedules()) {
      const history = await b.listScheduleRuns(s.id)
      schedules[s.id] = {
        next_run_at_ms: this.relative(s.nextRunAt), active_count: history.filter(run => run.status === 'running').length,
        occurrences_ms: history.filter(run => run.scheduledFor !== undefined)
          .map(run => this.relative(run.scheduledFor)).sort((a, b) => a - b),
        consecutive_failures: s.consecutiveFailures,
      }
      for (const run of history) {
        const alias = Object.keys(this.executions).find(k => this.executions[k].id === run.id)
        if (alias) executions[alias] = {
          status: run.status, trigger_source: run.triggerSource, error_message: run.errorMessage,
          scheduled_for_ms: this.relative(run.scheduledFor),
        }
      }
    }
    for (const [alias, items] of Object.entries(this.claims)) claimed[alias] = items.map(c => key(this.jobs, c.job.id))
    this.observed = await b.now() - this.origin
    return {
      jobs, runs, attempts, executions, schedules, claimed, races: this.races,
      run_count: batches.length, job_count: rows.length, attempt_count: attemptCount,
      dlq: rows.filter(j => j.status === 'dead').map(j => key(this.jobs, j.id)),
      order_by_id: ['same_a', 'same_b'].sort((a, b) => this.jobs[a] < this.jobs[b] ? -1 : 1),
      children_have_fresh_ids_and_preserved_inputs: this.childrenMatch(rows),
    }
  }

  childrenMatch(rows) {
    const parents = rows.filter(j => j.runId === this.runs.r)
    const children = rows.filter(j => [this.runs.subset, this.runs.copy].includes(j.runId))
    if (children.length !== 3 || new Set(rows.map(j => j.id)).size !== rows.length) return false
    for (const item of children) {
      const parent = parents.find(j => j.itemKey === item.itemKey)
      assert.ok(parent)
      for (const k of ['queue', 'jobType', 'payload', 'priority', 'dedupKey', 'traceParent', 'cacheKey', 'maxAttempts']) {
        assert.deepEqual(item[k], parent[k])
      }
      assert.equal(item.status, 'pending')
      assert.equal(item.attempts, 0)
      assert.equal(item.fencingToken, '0')
    }
    return true
  }

  async perform(step) {
    const b = step.actor === 'b' || step.actor === 'operator' || step.actor === 'reconciler' ? this.peer : this.store
    const owner = this.claims[step.attempt]?.[0].owner
    switch (step.op) {
      case 'enqueue': {
        const out = await b.enqueue(this.enqueueRequest(step))
        if (step.as) this.jobs[step.as] = out.job.id
        return {
          status: out.job.status, job: key(this.jobs, out.job.id), deduplicated: out.deduplicated,
          priority_bumped: out.priorityBumped, run_at_ms: this.relative(out.job.runAt),
        }
      }
      case 'claim': {
        const leaseMs = step.lease_ms ?? spec.defaults.claim.lease_ms
        const rows = await b.claim({ workerId: step.actor, leaseMs, limit: step.limit ?? spec.defaults.claim.limit })
        if (step.as) this.claims[step.as] = rows
        for (const c of rows) {
          assert.equal(c.owner.jobId, c.job.id)
          assert.equal(c.owner.attemptId, c.attempt.id)
          assert.equal(c.owner.fencingToken, c.job.fencingToken)
          assert.equal(c.job.lockedUntil, c.attempt.startedAt + leaseMs)
          this.deadlines.set(step.at_ms + leaseMs, c.job.lockedUntil)
        }
        return {
          jobs: rows.map(c => key(this.jobs, c.job.id)), count: rows.length,
          fencing_token: rows[0]?.job.fencingToken, attempt_no: rows[0]?.attempt.attemptNo,
        }
      }
      case 'heartbeat': {
        const before = await b.now()
        await b.heartbeat(owner, step.lease_ms, step.phase)
        if (step.at_ms === 900) {
          const updated = await b.getJob(owner.jobId)
          assert.ok(updated.lockedUntil >= before + step.lease_ms && updated.lockedUntil <= await b.now() + step.lease_ms)
          this.deadlines.set(step.at_ms + step.lease_ms, updated.lockedUntil)
        }
        return {}
      }
      case 'complete':
        await b.complete(owner, step.result_json)
        return {}
      case 'fail':
      case 'retry':
      case 'retry_dead_job': {
        const j = step.op === 'retry_dead_job' ? await b.retryDeadJob(this.jobs[step.job]) :
          await b.failOrRetry(owner, {
            message: 'test failure', retryAt: step.op === 'retry' ? this.origin + step.retry_at_ms : undefined,
          })
        const r = j.runId && await b.getRun(j.runId)
        return { status: j.status, attempts: j.attempts, run_status: r?.status, run_finished_at_ms: this.relative(r?.finishedAt) }
      }
      case 'rescue_expired_leases': return { count: (await b.rescueExpiredLeases()).length }
      case 'submit_run': await b.submitRun(this.runRequest(step)); return {}
      case 'pause_run': await b.pauseRun(this.runs[step.run]); return {}
      case 'resume_run': await b.resumeRun(this.runs[step.run]); return {}
      case 'cancel_run': await b.cancelRun(this.runs[step.run]); return {}
      case 'rerun_failed':
      case 'clone_run': {
        const id = this.runs[step.run]
        const child = step.op === 'clone_run' ? await b.cloneRun(id) : await b.rerunFailed(id)
        if (step.as) this.runs[step.as] = child.id
        return {}
      }
      case 'claim_manual':
      case 'claim_schedule': {
        const run = await b.claimScheduleRun({
          scheduleId: step.schedule, instanceId: step.actor, leaseMs: step.lease_ms ?? spec.defaults.claim.lease_ms,
          triggerSource: step.op === 'claim_manual' ? 'manual' : 'schedule', expectedRevision: step.revision,
          scheduledFor: step.scheduled_for_ms === undefined ? undefined : this.origin + step.scheduled_for_ms,
          nextRunAt: step.next_run_at_ms === undefined ? undefined : this.origin + step.next_run_at_ms,
        })
        if (step.as) this.executions[step.as] = run
        if (step.lease_ms) this.deadlines.set(step.at_ms + step.lease_ms, run.lockedUntil)
        const history = await b.listScheduleRuns(step.schedule)
        return { active_count: history.filter(r => r.status === 'running').length }
      }
      case 'finish_schedule':
        await b.finishScheduleRun(scheduleOwner(this.executions[step.execution]), { status: step.status })
        return {}
      case 'rescue_schedules': return { expired: (await b.rescueScheduleLeases()).length }
      case 'inspect': return this.snapshot()
      default: assert.fail('missing driver for ' + step.op)
    }
  }

  async step(step) {
    let actual
    try {
      actual = await this.perform(step)
    } catch (error) {
      assert.ok(error instanceof JobLoomError, error instanceof Error ? error.name : 'unexpected rejection')
      if (step.expect?.error) assert.equal(error.code, step.expect.error)
      else if (step.expect?.accepted === false) {
        assert.ok(['invalid_state_transition', 'fencing_mismatch'].includes(error.code), error.code)
      } else if (step.race === 'tick') assert.equal(error.code, 'invalid_state_transition')
      else if (step.race === 'end' && step.op === 'complete') assert.equal(error.code, 'fencing_mismatch')
      else throw error
      return { error: error.code }
    }
    assert.ok(!step.expect?.error && step.expect?.accepted !== false, 'unexpected successful ' + step.op)
    this.match(actual, step.expect ?? {}, step.op)
    return { accepted: true, claimed: actual.count ?? 0 }
  }

  async run() {
    await this.seed()
    const steps = [...this.vector.steps]
    while (steps.length) {
      const step = steps.shift()
      await this.at(step.at_ms)
      if (!step.race) {
        await this.step(step)
        continue
      }
      const group = [step]
      while (steps[0]?.race === step.race) group.push(steps.shift())
      const outcomes = await Promise.all(group.map(s => Promise.resolve().then(() => this.step(s))))
      this.races[step.race] = {
        accepted: outcomes.filter(o => o.accepted).length,
        errors: outcomes.filter(o => o.error).map(o => o.error),
        total_claimed: outcomes.reduce((n, o) => n + (o.claimed ?? 0), 0),
      }
    }
    const actual = await this.snapshot()
    const { one_of: branches, ...wanted } = this.vector.expected
    this.match(actual, wanted)
    if (branches) {
      const matches = branches.filter(branch => {
        try { this.match(actual, branch); return true } catch (error) {
          if (error instanceof assert.AssertionError) return false
          throw error
        }
      })
      assert.equal(matches.length, 1, 'race mixed incompatible outcomes')
    }
  }
}

export async function eventually(test, message, timeout = 5000) {
  const end = performance.now() + timeout
  while (!await test()) {
    if (performance.now() > end) assert.fail(message)
    await sleep(5)
  }
}

async function retryAfter(s) {
  const options = s.vector.initial_state.handlers.app.fetch
  const app = new JobLoom({ backend: s.store })
  let count = 0
  app.registerJob('fetch', () => {
    count++
    throw new RetryAfter(count === 1 ? 321 : 1)
  }, { retry: { maxAttempts: options.max_attempts, baseDelayMs: options.base_delay_ms, jitterMs: options.jitter_ms } })
  const { job } = await app.enqueue('fetch')
  assert.equal(job.maxAttempts, 2)
  const begin = await s.store.now()
  assert.equal(await app.runOnce(), 1)
  const waiting = await s.store.getJob(job.id)
  assert.equal(waiting.status, 'retry_wait')
  assert.ok(waiting.runAt >= begin + 321 && waiting.runAt <= waiting.updatedAt + 321)
  if (s.advance) {
    assert.equal(waiting.runAt, s.origin + 321)
    await s.at(320)
  }
  assert.equal(await app.runOnce(), 0)
  assert.equal(count, 1)
  await s.at(waiting.runAt - s.origin)
  assert.equal(await app.runOnce(), 1)
  const dead = await s.store.getJob(job.id)
  assert.equal(count, 2)
  assert.equal(dead.status, 'dead')
  assert.equal(dead.attempts, 2)
  assert.deepEqual(ordered(await s.store.listAttempts(job.id)).map(row => row.status), ['retry', 'failed'])
  assert.deepEqual((await s.store.listJobs({ status: 'dead' })).map(row => row.id), [job.id])
}

async function rateAndCache(s) {
  const options = s.vector.initial_state.handlers.app.fetch
  const starts = [], events = []
  let active = 0, peak = 0
  const app = new JobLoom({
    backend: s.store, concurrency: 2, pollIntervalMs: 5,
    observe: event => events.push(event),
  })
  const handler = async () => {
    starts.push(performance.now())
    peak = Math.max(peak, ++active)
    await sleep(60)
    active--
    return { v: 1 }
  }
  for (const type of ['fetch', 'scrape']) app.registerJob(type, handler, {
    rateLimit: { resource: options.resource, maxConcurrency: options.max_concurrency, minStartIntervalMs: options.min_start_interval_ms },
    cache: { ttlMs: options.ttl_seconds * 1000 },
  })
  const submit = async (key, priority, type = 'fetch') =>
    (await app.enqueue(type, {}, { priority, cacheKey: key })).job.id
  const x = await submit('v1:x', 10), y = await submit('v1:y', 0, 'scrape')
  const run = app.start()
  const settled = n => eventually(() => events.filter(e => e.kind === 'job_settled').length === n, 'jobs did not settle')
  try {
    await eventually(() => starts.length > 0, 'workers did not start')
    if (s.advance) await s.at(99)
    await settled(2)
    if (s.advance) await s.at(200)
    assert.equal(starts.filter(t => t - starts[0] <= 99).length, 1)
    assert.equal(starts.length, 2)
    for (const id of [x, y]) assert.equal((await s.store.getJob(id)).status, 'completed')
    if (s.advance) await s.at(201)
    const hit = await submit('v1:x', 0)
    await settled(3)
    if (s.advance) await s.at(500)
    assert.equal(starts.length, 2)
    assert.deepEqual((await s.store.getJob(hit)).result, { v: 1 })
    assert.deepEqual((await s.store.listAttempts(hit)).map(row => row.status), ['completed'])
    if (s.advance) await s.at(1200)
    else await sleep(1100)
    const miss = await submit('v1:x', 0)
    await settled(4)
    assert.equal((await s.store.getJob(miss)).status, 'completed')
    assert.equal(starts.length, 3)
    assert.equal(peak, 1)
    for (let i = 1; i < starts.length; i++) assert.ok(starts[i] - starts[i - 1] >= 100)
    if (s.advance) await s.at(1500)
  } finally {
    await app.stop()
    await run
  }
  assert.deepEqual(events.filter(e => e.kind === 'job_settled').map(e => e.cacheHit), [false, false, true, false])
  assert.deepEqual(events.filter(e => e.kind === 'error'), [])
}

async function typedWorker(s) {
  await s.seed()
  const a = new JobLoom({ backend: s.store }), b = new JobLoom({ backend: s.peer })
  let calls = 0
  a.registerJob('fetch', job => { calls++; assert.equal(job.id, s.jobs.j) })
  assert.equal(await a.runOnce({ limit: 1 }), 1)
  await s.at(1)
  await assert.rejects(b.runOnce({ limit: 1 }), { code: 'registry_not_configured' })
  assert.equal(calls, 1)
  s.match(await s.snapshot(), { jobs: s.vector.expected.jobs, dlq: [] })
}

async function misfire(s) {
  for (const step of s.vector.steps.filter(step => step.op === 'next_cron')) {
    const definition = { id: 'calendar-' + step.after, timezone: step.timezone, cronExpr: step.cron_expr }
    const next = nextAfter(definition, Date.parse(step.after))
    assert.equal(new Date(next).toISOString(), step.expect.next)
    const record = await s.store.upsertSchedule(definition, next)
    assert.equal(record.timezone, step.timezone)
    assert.equal(record.nextRunAt, next)
  }
  const origin = s.advance ? s.origin : await s.store.now() - 33500
  const def = { id: 's', intervalSeconds: 10 }
  await s.store.upsertSchedule(def, origin)
  const app = new JobLoom({ backend: s.store })
  let calls = 0
  const initial = await app.registerSchedule(def, () => { calls++ })
  assert.equal(initial.nextRunAt, origin)
  assert.equal(initial.revision, 1)
  if (s.advance) await s.at(33500)
  assert.equal(await app.tick(), 1)
  if (s.advance) await s.at(33501)
  assert.equal(await app.tick(), 0)
  assert.equal(calls, 1)
  const rows = await s.store.listScheduleRuns('s')
  assert.deepEqual(rows.map(r => r.scheduledFor), [origin])
  assert.equal(rows[0].status, 'completed')
  assert.equal((await s.store.getSchedule('s')).nextRunAt, origin + 40000)
}

async function readOnly(s) {
  await s.seed()
  const [claim] = await s.store.claim({ workerId: 'a' })
  await s.at(1)
  await s.store.complete(claim.owner, { text: 'RESULT_SENTINEL' })
  const app = new JobLoom({ backend: s.peer })
  const send = createFetchHandler(app)
  for (const step of s.vector.steps.filter(step => step.op === 'http')) {
    await s.at(step.at_ms)
    const url = 'https://example.test' + step.path.replace('{j}', s.jobs.j)
    const response = await send(new Request(url, { method: step.method }))
    assert.equal(response.status, step.expect.status)
    const raw = await response.text()
    for (const needle of s.vector.expected.responses_without) assert.ok(!raw.includes(needle), needle)
    const data = JSON.parse(raw)
    if (step.expect.count) {
      const rows = data.jobs ?? data.attempts
      assert.equal(rows.length, step.expect.count)
      assert.equal(rows[0].fencing_token, '1')
    }
    if (step.expect.error) assert.equal(data.code, step.expect.error)
  }
  assert.equal((await s.store.getJob(s.jobs.j)).status, 'completed')
}

async function workerRegistry(s) {
  const ttl = s.advance ? 1000 : 300
  const half = s.advance ? 500 : 120
  const afterExpire = s.advance ? 1100 : 380
  const w1 = await s.store.upsertWorker({
    workerId: 'worker_py', serviceName: 'ingest', queues: ['bulk'], jobTypes: ['crawl.a'],
    concurrency: 2, metadata: { lang: 'python' }, ttlMs: ttl,
  })
  assert.equal(w1.status, 'online')
  const w2 = await s.store.upsertWorker({
    workerId: 'worker_ts', serviceName: 'ingest', queues: ['interactive'], jobTypes: ['crawl.b'],
    concurrency: 1, ttlMs: ttl,
  })
  assert.equal(w2.status, 'online')
  await s.at(half)
  const hb = await s.store.heartbeatWorker({ workerId: 'worker_py', ttlMs: ttl })
  assert.equal(hb.status, 'online')
  assert.equal(hb.startedAt, w1.startedAt)
  await s.at(afterExpire)
  const online = await s.peer.listWorkers({ status: 'online' })
  assert.deepEqual(online.map(w => w.workerId), ['worker_py'])
  const offline = await s.peer.listWorkers({ status: 'offline' })
  assert.deepEqual(offline.map(w => w.workerId), ['worker_ts'])
  const app = new JobLoom({ backend: s.peer })
  const send = createFetchHandler(app)
  const response = await send(new Request('https://example.test/api/v1/workers?queue=bulk'))
  assert.equal(response.status, 200)
  const raw = await response.text()
  assert.ok(!raw.includes('metadata_json') && !raw.includes('python'))
  const body = JSON.parse(raw)
  assert.deepEqual(body.workers.map(w => w.worker_id), ['worker_py'])
  assert.equal(await s.store.deregisterWorker('worker_py'), true)
  assert.deepEqual(await s.peer.listWorkers({ status: 'online' }), [])
  const all = await s.peer.listWorkers()
  assert.deepEqual(all.map(w => [w.workerId, w.status]), [['worker_py', 'offline'], ['worker_ts', 'offline']])
}

async function concurrencyCap(s) {
  await s.store.setResourceLimit({ resourceKey: 'site:a', maxConcurrency: 1 })
  let a1 = (await s.store.enqueue({ jobType: 'fetch', concurrencyKey: 'site:a', priority: 10 })).job
  let a2 = (await s.store.enqueue({ jobType: 'fetch', concurrencyKey: 'site:a', priority: 10 })).job
  if (a1.runAt > a2.runAt || (a1.runAt === a2.runAt && a1.id > a2.id)) [a1, a2] = [a2, a1]
  const b1 = (await s.store.enqueue({ jobType: 'fetch', concurrencyKey: 'site:b', priority: 0 })).job
  const [c1] = await s.store.claim({ workerId: 'w1' })
  assert.equal(c1.job.id, a1.id)
  const [c2] = await s.peer.claim({ workerId: 'w2' })
  assert.equal(c2.job.id, b1.id)
  assert.deepEqual(await s.peer.claim({ workerId: 'w2' }), [])
  await s.at(100)
  await s.store.complete(c1.owner)
  const [c3] = await s.peer.claim({ workerId: 'w2' })
  assert.equal(c3.job.id, a2.id)
  assert.equal((await s.store.getJob(a1.id)).status, 'completed')
  assert.equal((await s.store.getJob(a2.id)).status, 'running')
  assert.equal((await s.store.getJob(b1.id)).status, 'running')
  // Verify Run clone preserves concurrencyKey.
  const run = await s.store.submitRun({
    taskType: 'fetch', items: [{ itemKey: 'k1', concurrencyKey: 'site:a' }],
  })
  const cloned = await s.store.cloneRun(run.id)
  const clonedJobs = await s.store.listJobs({ runId: cloned.id })
  assert.equal(clonedJobs[0].concurrencyKey, 'site:a')
}

async function concurrencyInterval(s) {
  const interval = s.advance ? 5000 : 350
  const mid = s.advance ? 1000 : 80
  await s.store.setResourceLimit({ resourceKey: 'site:paced', minIntervalMs: interval })
  let p1 = (await s.store.enqueue({ jobType: 'fetch', concurrencyKey: 'site:paced' })).job
  let p2 = (await s.store.enqueue({ jobType: 'fetch', concurrencyKey: 'site:paced' })).job
  if (p1.runAt > p2.runAt || (p1.runAt === p2.runAt && p1.id > p2.id)) [p1, p2] = [p2, p1]
  const [c1] = await s.store.claim({ workerId: 'w1' })
  assert.equal(c1.job.id, p1.id)
  await s.store.complete(c1.owner)
  await s.at(mid)
  assert.deepEqual(await s.peer.claim({ workerId: 'w2' }), [])
  if (s.advance) await s.at(interval)
  else {
    const rl = await s.store.getResourceLimit('site:paced')
    await eventually(async () => await s.store.now() >= rl.nextAllowedAt, 'interval did not elapse')
  }
  const [c2] = await s.peer.claim({ workerId: 'w2' })
  assert.equal(c2.job.id, p2.id)
  assert.equal((await s.store.getJob(p1.id)).status, 'completed')
  assert.equal((await s.store.getJob(p2.id)).status, 'running')
  assert.equal(await s.store.deleteResourceLimit('site:paced'), true)
  assert.equal(await s.store.getResourceLimit('site:paced'), undefined)
}

async function phaseAndErrorCode(s) {
  const j = (await s.store.enqueue({ jobType: 'fetch', maxAttempts: 3 })).job
  const [c] = await s.store.claim({ workerId: 'w1', leaseMs: 5000 })
  assert.equal(c.job.id, j.id)
  await s.store.heartbeat(c.owner, 5000, 'page_3_of_10')
  await s.store.failOrRetry(c.owner, { code: 'auth_required', message: 'credentials expired' })
  const done = await s.peer.getJob(j.id)
  assert.equal(done.status, 'dead')
  assert.equal(done.attempts, 1)
  assert.equal(done.phase, 'page_3_of_10')
  assert.equal(done.lastErrorCode, 'auth_required')
  const [att] = await s.peer.listAttempts(j.id)
  assert.equal(att.status, 'failed')
  assert.equal(att.phase, 'page_3_of_10')
  assert.equal(att.errorCode, 'auth_required')
}

async function phaseBoundaries(s) {
  const path = new URL('../../spec/v1/conformance/phase-labels.json', import.meta.url)
  const { valid, invalid } = JSON.parse(readFileSync(path, 'utf8'))
  const app = new JobLoom({ backend: s.store })
  app.registerJob('phase_probe', async (_, ctx) => {
    for (const label of valid) await ctx.setPhase(label)
    for (const label of invalid) {
      await assert.rejects(ctx.setPhase(label), { code: 'invalid_argument' })
      await assert.rejects(ctx.heartbeat(label), { code: 'invalid_argument' })
    }
  })
  const { job } = await app.enqueue('phase_probe')
  assert.equal(await app.runOnce(), 1)
  const saved = await s.peer.getJob(job.id)
  const attempts = await s.peer.listAttempts(job.id)
  assert.deepEqual([saved.status, saved.attempts, saved.phase], ['completed', 1, valid.at(-1)])
  assert.deepEqual(attempts.map(a => a.phase), [valid.at(-1)])
}

const custom = {
  C06: retryAfter, C15: rateAndCache, C22: typedWorker, C28: misfire, C29: readOnly,
  C31: workerRegistry, C32: concurrencyCap, C33: concurrencyInterval, C34: phaseAndErrorCode,
  C39: phaseBoundaries,
}

/** Each factory creates a fresh namespace. Only Memory may inject advanceTo. */
export function runConformance(name, factory) {
  for (const vector of spec.scenarios) {
    if (!vector.applies_to.includes(name) || !['backend', 'runtime', 'http', 'worker_limits'].includes(vector.suite)) continue
    const code = codeOf(vector)
    test(name + ' ' + code + ' ' + vector.id.slice(4).replaceAll('_', ' '), { timeout: 20000 }, async t => {
      const fixture = await factory(t, Date.parse(vector.clock))
      assert.equal(fixture.store.mode, name)
      const scenario = new Scenario(vector, fixture, await fixture.store.now())
      if (vector.suite === 'backend') await scenario.run()
      else await custom[code](scenario)
    })
  }

  test(name + ' manual retry reopens a partially failed Run and records a new finish', async t => {
    const { store, peer = store, advanceTo } = await factory(t, 0)
    const { id } = await store.submitRun({ taskType: 'batch', items: [{}, {}] })
    const claim = () => store.claim({ workerId: 'worker' })
    const [first] = await claim()
    const startedAt = first.attempt.startedAt
    const nextTick = async ms => {
      if (advanceTo) return advanceTo(ms + 1)
      await eventually(async () => await store.now() > ms, 'backend clock did not advance')
    }
    const checkRun = async (job, expected) => {
      const run = await peer.getRun(id)
      assert.equal(run.startedAt, startedAt)
      assert.equal(run.updatedAt, job.updatedAt)
      assert.equal(run.finishedAt, job.finishedAt)
      assert.equal(run.totalItems, 2)
      assert.equal(run.cancelledItems, 0)
      assert.deepEqual({
        status: run.status, runningItems: run.runningItems, completedItems: run.completedItems, failedItems: run.failedItems,
      }, expected)
    }

    await store.complete(first.owner)
    await nextTick(startedAt)
    const [second] = await claim()
    const dead = await store.failOrRetry(second.owner, { message: 'permanent' })
    assert.ok(dead.finishedAt > startedAt)
    await checkRun(dead, { status: 'partial_failed', runningItems: 0, completedItems: 1, failedItems: 1 })

    await nextTick(dead.finishedAt)
    const pending = await store.retryDeadJob(dead.id)
    assert.equal(pending.finishedAt, undefined)
    await assert.rejects(store.retryDeadJob(dead.id), { code: 'invalid_state_transition' })
    await checkRun(pending, { status: 'running', runningItems: 0, completedItems: 1, failedItems: 0 })
    const [retry] = await claim()
    assert.equal(retry.job.id, dead.id)
    await assert.rejects(store.complete(second.owner), { code: 'fencing_mismatch' })
    await checkRun(retry.job, { status: 'running', runningItems: 1, completedItems: 1, failedItems: 0 })
    const done = await store.complete(retry.owner)
    assert.ok(done.finishedAt > dead.finishedAt)
    await checkRun(done, { status: 'completed', runningItems: 0, completedItems: 2, failedItems: 0 })
  })
}
