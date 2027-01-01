import { operations } from 'virtual:jobloom-operations'
import { JobLoomApiError } from 'jobloom'
import { describe, expect, it, vi } from 'vitest'
import { type Action, actions, type Change, commit } from '../src/commands'
import { connect, problem, type Service } from '../src/data'
import { scheduleInventory } from '../src/dispatch'
import {
  attempt,
  checkpoint,
  death,
  definition,
  delivery,
  event,
  finish,
  gateway,
  health,
  job,
  json,
  queue,
  run,
  schedule,
  services,
  single,
  worker,
} from './fixtures'

const page = new URL('https://example.test/tools/ops/?theme=dark&layout=embed&url=ignored&token=ignored')
const signal = new AbortController().signal
const targets = ['a', 'b'].map((id) => ({ id, fencing_token: '9007199254740993' }))
async function load(send: typeof fetch, token = '') {
  return connect(page, token, signal, send)
}
async function one(send: typeof fetch, permissions = single.permissions) {
  const m = await load((url, init) =>
    String(url).endsWith('jobloom-config.json')
      ? Promise.resolve(json({ ...single, permissions }))
      : send(url, init),
  )
  const local = m.services[0]
  if (!local) throw Error('Missing service')
  return local
}

describe('mounts and caller authority', () => {
  it('keeps the mount prefix, uses only supplied credentials and forbids redirects', async () => {
    const send = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(json(gateway))
      .mockResolvedValueOnce(json({ services }))
      .mockResolvedValueOnce(json(health))
    const m = await load(send, 'in-memory')
    expect(m).toMatchObject({ layout: 'embed', theme: 'dark', gateway: true })
    expect(JSON.stringify(m)).not.toContain('in-memory')
    expect(await m.services[1]?.call(signal, 'health')).toEqual(health)
    expect(send.mock.calls.map((c) => c[0])).toEqual([
      '/tools/ops/jobloom-config.json',
      '/tools/ops/services',
      '/tools/ops/services/west/api/v1/health',
    ])
    for (const [i, [, init]] of send.mock.calls.entries()) {
      expect(init).toMatchObject({ credentials: 'same-origin', redirect: 'error', cache: 'no-store' })
      expect(new Headers(init?.headers).get('Authorization')).toBe(i ? 'Bearer in-memory' : null)
    }
  })

  it.each(
    [
      [{ id: 'east', base_path: '//example.test' }],
      [{ id: 'bad/name', base_path: '/services/bad/name' }],
      [{ id: 'east', base_path: '/services/west' }],
      [{ id: 'east', base_path: '/services/east/..' }],
      [services[0], services[0]],
      [{ id: 'local', base_path: '' }, services[1]],
      [{ id: 'east', base_path: '/services/east', permissions: ['ops:admin'] }],
      [{ id: 'east', base_path: '/services/east' }],
      [{ ...services[0], target: 'not public' }],
    ].map((entries) => ({ entries })),
  )('rejects invalid service inventory $entries', async ({ entries }) => {
    const send = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(json(gateway))
      .mockResolvedValueOnce(json({ services: entries }))
    await expect(load(send)).rejects.toMatchObject({ code: 'invalid_response' })
    expect(send).toHaveBeenCalledTimes(2)
  })
  it('rejects ambiguous mount paths and invalid credentials before making requests', async () => {
    const send = vi.fn<typeof fetch>()
    await expect(load(send, 'bad value')).rejects.toMatchObject({ code: 'unauthorized' })
    await expect(
      connect(new URL('https://example.test/ops'), 'caller', signal, send),
    ).rejects.toMatchObject({ code: 'invalid_response' })
    expect(send).not.toHaveBeenCalled()
  })
  it('direct database views remain read-only even with a bogus write hint', async () => {
    const send = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(json(gateway))
      .mockResolvedValueOnce(
        json({ services: [{ id: 'local', base_path: '', permissions: single.permissions }] }),
      )
    const [s] = (await load(send)).services
    await expect(s?.call(signal, 'retryJob', 'x')).rejects.toMatchObject({ code: 'forbidden' })
    expect(send).toHaveBeenCalledTimes(2)
  })
  it('has separate control and replay grants, with neither inferred from GET', async () => {
    const send = vi.fn<typeof fetch>()
    const s = await one(send, ['ops:read', 'ops:control'])
    await expect(s.call(signal, 'retryJobs', ['id'])).rejects.toMatchObject({ code: 'forbidden' })
    await expect(s.call(signal, 'replayDeadJobs', { targets })).rejects.toMatchObject({ code: 'forbidden' })
    await expect(s.call(signal, 'expireJobs')).rejects.toMatchObject({ code: 'forbidden' })
    const maintenance = await one(send, ['ops:read', 'ops:maintenance'])
    await expect(maintenance.call(signal, 'pauseClaims', { queue: 'q' })).rejects.toMatchObject({
      code: 'forbidden',
    })
    await expect(maintenance.call(signal, 'replayDeadJobs', { targets })).rejects.toMatchObject({
      code: 'forbidden',
    })
    const noRead = await one(send, [])
    await expect(noRead.call(signal, 'listRuns')).rejects.toMatchObject({ code: 'forbidden' })
    expect(send).not.toHaveBeenCalled()
  })
})

describe('OpenAPI projections and receipts', () => {
  it('projects worker and job reads with exact cursors, IDs and large ordinals', async () => {
    const values = [
      health,
      { queues: [queue] },
      { schedules: [schedule] },
      { runs: [event] },
      { jobs: [job] },
      { runs: [run] },
      { attempts: [attempt] },
      { workers: [worker] },
    ]
    const send = vi.fn<typeof fetch>(async () => json(values.shift()))
    const s = await one(send)
    await s.call(signal, 'health')
    await s.call(signal, 'queueStats')
    await s.call(signal, 'listSchedules')
    await s.call(signal, 'listScheduleRuns', schedule.id)
    await s.call(signal, 'listJobs', {
      queue: job.queue,
      status: 'dead',
      cursor: 'opaque',
      run_id: undefined,
      job_type: 'fetch',
      limit: 20,
    })
    await s.call(signal, 'listRuns')
    const result = await s.call(signal, 'listAttempts', job.id)
    const workers = await s.call(signal, 'listWorkers', {
      status: 'online',
      queue: 'normal',
      job_type: 'fetch',
    })
    expect(send.mock.calls[4]?.[0]).toBe(
      '/tools/ops/api/v1/jobs?queue=normal&status=dead&job_type=fetch&limit=20&cursor=opaque',
    )
    expect(result.attempts[0]?.attempt_no).toBe('9007199254740993')
    expect(workers.workers[0]?.worker_id).toBe('worker-py-1')
    expect(send).toHaveBeenCalledTimes(8)
    expect(Object.keys(operations)).toHaveLength(37)
  })
  it('accepts a timeline only for the requested job and only under read access', async () => {
    const send = vi.fn<typeof fetch>()
    const denied = await one(send, ['ops:control'])
    await expect(denied.call(signal, 'listJobSteps', job.id)).rejects.toMatchObject({ code: 'forbidden' })
    expect(send).not.toHaveBeenCalled()
    const service = await one(send, ['ops:read'])
    const read = () => service.call(signal, 'listJobSteps', job.id)
    const ok = { job_id: job.id, present: true, steps: [checkpoint] }
    send.mockResolvedValueOnce(json(ok))
    await expect(read()).resolves.toEqual(ok)
    expect(send.mock.calls[0]?.[0]).toBe('/tools/ops/api/v1/jobs/id-1/steps')
    for (const bad of [
      { ...ok, job_id: 'wrong' },
      { ...ok, present: false },
      { ...ok, result_json: 'private' },
      { ...ok, steps: [{ ...checkpoint, step_key: 'private@v1' }] },
      { ...ok, steps: [{ ...checkpoint, reused_at: null }] },
      { ...ok, steps: [{ ...checkpoint, reused_attempt: checkpoint.committed_attempt }] },
      { ...ok, steps: [{ ...checkpoint, committed_attempt: 3 }] },
      { ...ok, steps: [checkpoint, checkpoint] },
      {
        ...ok,
        steps: Array.from({ length: 5 }, (_, i) => ({ ...checkpoint, ordinal: i + 1, size_bytes: 4096 })),
      },
    ]) {
      send.mockResolvedValueOnce(json(bad))
      await expect(read()).rejects.toMatchObject({ code: 'invalid_response' })
    }
    for (const present of [false, true]) {
      const empty = { ...ok, present, steps: [] }
      send.mockResolvedValueOnce(json(empty))
      await expect(read()).resolves.toEqual(empty)
    }
  })
  it('rejects broadened, repeated and private preview rows, including the exclusive time boundary', async () => {
    const send = vi.fn<typeof fetch>()
    const s = await one(send)
    const query = {
      queue: death.queue,
      job_type: death.job_type,
      error_code: 'bad.input',
      finished_from: death.finished_at,
      finished_before: '2026-03-04T05:06:08.000Z',
      limit: 2,
    }
    send.mockResolvedValueOnce(json({ jobs: [death] }))
    expect(await s.call(signal, 'previewDeadJobs', query)).toEqual({ jobs: [death] })
    for (const patch of [
      { queue: 'other' },
      { job_type: 'other' },
      { last_error_code: 'other' },
      { finished_at: query.finished_before },
      { finished_at: '2026-03-04T05:06:06.999Z' },
      { dedup_key: 'hidden' },
      { last_error_message: 'hidden' },
      { run_id: 'run' },
      { fencing_token: '9223372036854775808' },
    ]) {
      send.mockResolvedValueOnce(json({ jobs: [{ ...death, ...patch }] }))
      await expect(s.call(signal, 'previewDeadJobs', query)).rejects.toMatchObject({
        code: 'invalid_response',
      })
    }
    send.mockResolvedValueOnce(json({ jobs: [{ ...death, last_error_code: 'private error detail' }] }))
    await expect(s.call(signal, 'previewDeadJobs')).rejects.toMatchObject({ code: 'invalid_response' })
    send.mockResolvedValueOnce(json({ jobs: [death, death] }))
    await expect(s.call(signal, 'previewDeadJobs', query)).rejects.toMatchObject({
      code: 'invalid_response',
    })
    send.mockResolvedValueOnce(
      json({ pauses: [{ queue: 'other', id: 'id', paused_at: death.finished_at }] }),
    )
    await expect(s.call(signal, 'listQueuePauses', { queue: 'q' })).rejects.toMatchObject({
      code: 'invalid_response',
    })
  })
  it('rejects health, schedule, list and history violations before exposing data', async () => {
    const send = vi.fn<typeof fetch>()
    const s = await one(send)
    const invalid = { code: 'invalid_response' }
    send.mockResolvedValueOnce(json({ ...health, backend_mode: 'redis_memory_fallback' }))
    await expect(s.call(signal, 'health')).rejects.toMatchObject(invalid)
    send.mockResolvedValueOnce(json({ schedules: [{ ...schedule, cron_expr: '* * * * *' }] }))
    await expect(s.call(signal, 'listSchedules')).rejects.toMatchObject(invalid)
    for (const row of [
      { ...job, payload_json: 'redacted' },
      { ...job, unknown: true },
      { ...job, created_at: 'yesterday' },
      { ...job, fencing_token: 123 },
      { ...job, priority: 2 ** 31 },
    ]) {
      send.mockResolvedValueOnce(json({ jobs: [row] }))
      await expect(s.call(signal, 'listJobs')).rejects.toMatchObject(invalid)
    }
    send.mockResolvedValueOnce(json({ attempts: [attempt] }))
    await expect(s.call(signal, 'listAttempts', 'wrong')).rejects.toMatchObject(invalid)
    send.mockResolvedValueOnce(json({ jobs: [job] }))
    await expect(s.call(signal, 'listJobs', { queue: 'wrong' })).rejects.toMatchObject(invalid)
  })
  it('dispatches each confirmed command once, with the right method and success code', async () => {
    const send = vi.fn<typeof fetch>()
    const service = await one(send, [...single.permissions, 'ops:maintenance'])
    const batch = { kind: 'run', service, item: run } as const
    const task = { kind: 'job', service, item: job } as const
    const tick = { kind: 'schedule', service, item: schedule } as const
    const cases: Record<Action, [Change, unknown, number]> = {
      pauseRun: [{ action: 'pauseRun', target: batch }, { ...run, control_status: 'paused' }, 200],
      resumeRun: [{ action: 'resumeRun', target: batch }, run, 200],
      cancelRun: [
        { action: 'cancelRun', target: batch },
        { ...run, status: 'cancelled', control_status: 'cancelled' },
        200,
      ],
      rerunFailed: [
        { action: 'rerunFailed', target: batch },
        { ...run, id: 'child', parent_run_id: run.id },
        201,
      ],
      cloneRun: [
        { action: 'cloneRun', target: batch },
        { ...run, id: 'child', parent_run_id: run.id },
        201,
      ],
      triggerScheduleNow: [{ action: 'triggerScheduleNow', target: tick }, event, 202],
      pauseSchedule: [{ action: 'pauseSchedule', target: tick }, { ...schedule, paused: true }, 200],
      resumeSchedule: [{ action: 'resumeSchedule', target: tick }, schedule, 200],
      cancelJob: [{ action: 'cancelJob', target: task }, { ...job, status: 'cancelled' }, 200],
      retryJob: [{ action: 'retryJob', target: task }, { ...job, status: 'pending' }, 200],
      pauseClaims: [
        { action: 'pauseClaims', service, scope: { queue: 'normal' }, source: {} },
        { queue: 'normal', paused: true },
        200,
      ],
      resumeClaims: [
        { action: 'resumeClaims', service, scope: { queue: 'normal', job_type: 'fetch' }, source: {} },
        { queue: 'normal', job_type: 'fetch', paused: false },
        200,
      ],
      expireJobs: [{ action: 'expireJobs', service, source: {}, limit: 16 }, { expired: 4 }, 200],
      replayDeadJobs: [
        { action: 'replayDeadJobs', service, targets, rate: 10, source: {} },
        {
          results: [
            { id: 'a', ok: true },
            { id: 'b', ok: false, error: { code: 'not_found', message: 'discard me' } },
          ],
        },
        200,
      ],
    }
    for (const k of Object.keys(actions) as Action[]) {
      const [change, body, status] = cases[k]
      send.mockResolvedValueOnce(json(body, status))
      const result = await commit(change)
      expect(JSON.stringify(result)).not.toContain('discard me')
      if (k === 'triggerScheduleNow')
        expect(result).toMatchObject({ type: 'detail', target: { accepted: event.id } })
      if (k === 'replayDeadJobs')
        expect(result).toMatchObject({
          type: 'receipt',
          items: [{ ok: true }, { ok: false, error: { code: 'not_found' } }],
        })
    }
    expect(send).toHaveBeenCalledTimes(14)
    for (const [, init] of send.mock.calls) {
      expect(init?.method).toBe('POST')
      expect(new Headers(init?.headers).get('X-JobLoom-Request')).toBe('console')
    }
  })
  it('does not repeat, redirect or guess the result of an uncertain mutation', async () => {
    const send = vi.fn<typeof fetch>()
    const service: Service = await one(send)
    const change = { action: 'replayDeadJobs', service, targets, rate: 1, source: {} } as const
    const unknown = {
      type: 'receipt',
      items: targets.map(({ id }) => ({ id, ok: false, error: { code: 'outcome_unknown' } })),
    }
    for (const body of [
      { results: [{ id: 'a', ok: true }] },
      {
        results: [
          { id: 'a', ok: true },
          { id: 'b', ok: false },
        ],
      },
      {
        results: [
          { id: 'b', ok: true },
          { id: 'a', ok: true },
        ],
      },
      {
        results: [
          { id: 'a', ok: true, error: { code: 'not_found', message: 'x' } },
          { id: 'b', ok: true },
        ],
      },
    ]) {
      send.mockResolvedValueOnce(json(body))
      await expect(commit(change)).resolves.toMatchObject(unknown)
    }
    send.mockRejectedValueOnce(Error('private text'))
    await expect(commit(change)).resolves.toMatchObject(unknown)
    expect(send.mock.calls.every(([url]) => String(url).endsWith('/jobs/replay'))).toBe(true)
    send.mockResolvedValueOnce(json({ queue: 'other', paused: true }))
    await expect(
      commit({ action: 'pauseClaims', service, scope: { queue: 'q' }, source: {} }),
    ).rejects.toMatchObject({ code: 'outcome_unknown' })
    send.mockResolvedValueOnce(json(event, 200))
    await expect(
      commit({ action: 'triggerScheduleNow', target: { kind: 'schedule', item: schedule, service } }),
    ).rejects.toMatchObject({ code: 'outcome_unknown' })
    expect(send).toHaveBeenCalledTimes(7)
    expect(problem(new Error('private text'))).toBe('internal_error')
    expect(problem(new JobLoomApiError('fencing_mismatch', 409))).toBe('fencing_mismatch')
  })
})

it('checks config targets, CAS receipts, duplicate keys and list filters', async () => {
  const send = vi.fn<typeof fetch>()
  const service = await one(send)
  const target = {
    scope_type: 'queue',
    scope_id: 'default',
    namespace: 'app',
    config: { count: 2 },
  } as const
  const row = { ...target, revision: 3, updated_at: health.timestamp }
  const input = { ...target, expected_revision: 2 }
  for (const wrong of [
    { ...row, scope_id: 'other' },
    { ...row, revision: 8 },
  ]) {
    send.mockResolvedValueOnce(json(wrong))
    await expect(service.call(signal, 'upsertConfig', input)).rejects.toMatchObject({
      code: 'outcome_unknown',
    })
  }
  send.mockResolvedValueOnce(json(row))
  await expect(service.call(signal, 'upsertConfig', input)).resolves.toEqual(row)
  for (const configs of [[row, row], [{ ...row, scope_type: 'worker' }]]) {
    send.mockResolvedValueOnce(json({ configs }))
    await expect(service.call(signal, 'listConfigs', { scope_type: 'queue' })).rejects.toMatchObject({
      code: 'invalid_response',
    })
  }
  const schema = { namespace: 'app', schema: {}, updated_at: health.timestamp }
  send.mockResolvedValueOnce(json({ schemas: [schema, schema] }))
  await expect(service.call(signal, 'listConfigSchemas')).rejects.toMatchObject({
    code: 'invalid_response',
  })
})

describe('dispatch authority and original-target binding', () => {
  it('never guesses a callback profile on an inventory error', async () => {
    const send = vi.fn<typeof fetch>()
    const s = await one(send)
    for (const status of [404, 403, 503]) {
      send.mockResolvedValueOnce(
        json({ code: status === 404 ? 'not_found' : 'forbidden', message: '' }, status),
      )
      await expect(scheduleInventory(s, signal)).rejects.toMatchObject({ status })
    }
    expect(send.mock.calls.map(([path]) => path)).toEqual(
      Array(3).fill('/tools/ops/api/v1/schedules/definitions'),
    )
  })
  const target = { id: schedule.id, expected_revision: 3 }
  const intent = { ...target, request_id: delivery.id.slice(5) }
  const request = {
    id: schedule.id,
    expected_revision: 2,
    name: schedule.name,
    queue: job.queue,
    job_type: job.job_type,
    interval_seconds: 3600,
    input: { page: 1 },
  }
  const retired = { id: schedule.id, kind: 'enqueue', revision: 4, deleted: true }
  it('keeps all four writes independent of legacy grants and checks all seven routes', async () => {
    const send = vi.fn<typeof fetch>()
    const denied = await one(send, [...single.permissions, 'ops:maintenance'])
    await expect(denied.call(signal, 'declareSchedule', request)).rejects.toMatchObject({
      code: 'forbidden',
    })
    await expect(
      denied.call(signal, 'setSchedulePaused', { ...target, paused: true }),
    ).rejects.toMatchObject({ code: 'forbidden' })
    await expect(denied.call(signal, 'unregisterSchedule', target)).rejects.toMatchObject({
      code: 'forbidden',
    })
    await expect(denied.call(signal, 'dispatchScheduleNow', intent)).rejects.toMatchObject({
      code: 'forbidden',
    })
    const s = await one(send, ['ops:read', 'ops:dispatch'])
    await expect(s.call(signal, 'triggerScheduleNow', schedule.id)).rejects.toMatchObject({
      code: 'forbidden',
    })
    expect(send).not.toHaveBeenCalled()
    for (const response of [
      definition,
      { definitions: [definition] },
      { ...definition, revision: 4, schedule: { ...schedule, paused: true } },
      delivery,
      { deliveries: [delivery] },
      retired,
      { finishes: [finish], truncated: false },
    ])
      send.mockResolvedValueOnce(json(response))
    await s.call(signal, 'declareSchedule', request)
    await s.call(signal, 'listScheduleDefinitions', { id: schedule.id })
    await s.call(signal, 'setSchedulePaused', { ...target, paused: true })
    await s.call(signal, 'dispatchScheduleNow', intent)
    await s.call(signal, 'listScheduleDeliveries', schedule.id, { limit: 20 })
    await s.call(signal, 'unregisterSchedule', target)
    await s.call(signal, 'listRunFinishes', run.id)
    expect(send.mock.calls.map(([path]) => String(path).split('/api/v1/')[1])).toEqual([
      'schedules/declare',
      'schedules/definitions?id=hourly',
      'schedules/set-paused',
      'schedules/dispatch',
      'schedules/hourly/deliveries?limit=20',
      'schedules/unregister',
      'runs/batch/finishes',
    ])
    expect(send.mock.calls.filter(([, opts]) => opts?.method === 'POST')).toHaveLength(4)
    expect(JSON.parse(String(send.mock.calls[0]?.[1]?.body))).toEqual(request)
  })
  it('does not accept another intent, parent, revision, private fields or truncated numbers', async () => {
    const send = vi.fn<typeof fetch>()
    const s = await one(send, ['ops:read', 'ops:dispatch'])
    for (const row of [
      { ...delivery, id: `srun_${'d'.repeat(32)}` },
      { ...delivery, revision: 4 },
      { ...delivery, input: {} },
    ]) {
      send.mockResolvedValueOnce(json(row))
      await expect(s.call(signal, 'dispatchScheduleNow', intent)).rejects.toMatchObject({
        code: 'outcome_unknown',
      })
    }
    for (const row of [
      { ...definition, schedule: { ...schedule, id: 'other' } },
      { ...definition, input: {} },
      retired,
    ]) {
      send.mockResolvedValueOnce(json({ definitions: [row] }))
      await expect(s.call(signal, 'listScheduleDefinitions')).rejects.toMatchObject({
        code: 'invalid_response',
      })
    }
    send.mockResolvedValueOnce(json({ definitions: [retired] }))
    await expect(s.call(signal, 'listScheduleDefinitions', { id: 'prefix' })).rejects.toMatchObject({
      code: 'invalid_response',
    })
    for (const row of [
      { ...finish, terminal_generation: 1 },
      { ...finish, result: 'hidden' },
      { ...finish, run_id: 'elsewhere' },
      { ...finish, completed_items: 1 },
    ]) {
      send.mockResolvedValueOnce(json({ finishes: [row], truncated: false }))
      await expect(s.call(signal, 'listRunFinishes', run.id)).rejects.toMatchObject({
        code: 'invalid_response',
      })
    }
    send.mockResolvedValueOnce(json({ deliveries: [{ ...delivery, schedule_id: 'other' }] }))
    await expect(s.call(signal, 'listScheduleDeliveries', schedule.id)).rejects.toMatchObject({
      code: 'invalid_response',
    })
  })
})
