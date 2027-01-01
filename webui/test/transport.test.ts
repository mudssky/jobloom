import { operations } from 'virtual:jobloom-operations'
import { JobLoomApiError } from 'jobloom'
import { describe, expect, it, vi } from 'vitest'
import { type Action, actions, type Change, commit } from '../src/commands'
import { connect, problem, type Service } from '../src/data'
import {
  attempt,
  event,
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
      '/tools/ops/services?permissions=1',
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
    const noRead = await one(send, [])
    await expect(noRead.call(signal, 'listRuns')).rejects.toMatchObject({ code: 'forbidden' })
    expect(send).not.toHaveBeenCalled()
  })
})

describe('OpenAPI projections and receipts', () => {
  it('projects all eight reads including workers, exact cursors, IDs and large ordinals', async () => {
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
    expect(Object.keys(operations)).toHaveLength(23)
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
  it('dispatches each of the eleven operations once, with the right method and success code', async () => {
    const send = vi.fn<typeof fetch>()
    const service = await one(send)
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
      retryJobs: [
        { action: 'retryJobs', service, ids: ['a', 'b'] },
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
      if (k === 'retryJobs')
        expect(result).toMatchObject({
          type: 'receipt',
          items: [{ ok: true }, { ok: false, error: { code: 'not_found' } }],
        })
    }
    expect(send).toHaveBeenCalledTimes(11)
    for (const [, init] of send.mock.calls) {
      expect(init?.method).toBe('POST')
      expect(new Headers(init?.headers).get('X-JobLoom-Request')).toBe('console')
    }
  })
  it('does not repeat, redirect or guess the result of an uncertain mutation', async () => {
    const send = vi.fn<typeof fetch>()
    const service: Service = await one(send)
    const change = { action: 'retryJobs', service, ids: ['a', 'b'] } as const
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
      await expect(commit(change)).rejects.toMatchObject({ code: 'outcome_unknown' })
    }
    send.mockRejectedValueOnce(Error('private text'))
    await expect(commit(change)).rejects.toMatchObject({ code: 'outcome_unknown' })
    send.mockResolvedValueOnce(json(event, 200))
    await expect(
      commit({ action: 'triggerScheduleNow', target: { kind: 'schedule', item: schedule, service } }),
    ).rejects.toMatchObject({ code: 'outcome_unknown' })
    expect(send).toHaveBeenCalledTimes(6)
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
