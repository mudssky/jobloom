// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import runtimeSchema from '../../spec/v1/conformance/runtime-schema.json'
import { App } from '../src/App'
import {
  callback,
  death,
  gateway,
  health,
  job,
  json,
  queue,
  run,
  services,
  single,
  worker,
} from './fixtures'

beforeEach(() => {
  vi.stubGlobal('scrollTo', vi.fn())
  vi.stubGlobal('matchMedia', () => ({ matches: false, addEventListener() {}, removeEventListener() {} }))
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true
  }
  HTMLDialogElement.prototype.close = function () {
    this.open = false
  }
  window.history.replaceState(null, '', '/workspace/ops/?lang=en')
})
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

function serve(
  mode: 'single' | 'gateway',
  write: (path: string, init: RequestInit) => Promise<Response>,
  read?: (path: string) => Response | undefined,
  permissions = single.permissions,
) {
  const send = vi.fn<typeof fetch>(async (url, init = {}) => {
    const path = String(url)
    if (path === '/workspace/ops/jobloom-config.json')
      return json(mode === 'single' ? { ...single, permissions } : gateway)
    if (path === '/workspace/ops/services') return json({ services })
    if (init.method === 'POST') return write(path, init)
    const reply = read?.(path)
    if (reply) return reply
    if (path.endsWith('/health'))
      return json({ ...health, service_name: path.includes('/west/') ? 'West' : 'East' })
    if (path.endsWith('/queues/stats')) return json({ queues: [queue] })
    if (path.endsWith('/schedules/definitions')) return json({ definitions: [callback] })
    if (path.includes('/jobs/dead?')) return json({ jobs: [death, { ...death, id: 'id-2' }] })
    if (path.includes('/queues/pauses?')) return json({ pauses: [] })
    if (path.includes('/jobs?'))
      return json({ jobs: path.includes('status=completed') ? [] : [job, { ...job, id: 'id-2' }] })
    if (path.includes('/runs?')) return json({ runs: [] })
    if (path.endsWith('/workers') || path.includes('/workers?')) return json({ workers: [worker] })
    return json({ code: 'not_found', message: 'private input' }, 404)
  })
  vi.stubGlobal('fetch', send)
  return send
}

it.each([
  {
    service: 'west',
    reads: ['jobs?status=completed&limit=100', 'jobs?status=dead&limit=100'],
    visible: 'Unavailable',
  },
  {
    service: 'west',
    reads: ['runs?status=running&limit=3', 'runs?status=pending&limit=3'],
    visible: 'East · batch',
  },
  { service: 'east', reads: ['schedules/definitions'], visible: 'West · UTC' },
])('keeps other overview data and retries only $service $reads', async ({ service, reads, visible }) => {
  const base = `/workspace/ops/services/${service}/api/v1/`
  let failing = true
  const send = serve(
    'gateway',
    async () => json({}),
    (path) => {
      // Only west has samples, but both services still supply runs and schedules.
      if (path.endsWith('/east/api/v1/queues/stats')) return json({ queues: [] })
      if (failing && path === base + reads[0])
        return json({ code: 'backend_unavailable', message: 'private input' }, 503)
      if (path.includes('/runs?status=running')) return json({ runs: [run] })
    },
  )
  render(<App />)
  const issue = await screen.findByRole('alert')
  expect(issue.textContent).toContain(`${service} ·`)
  await screen.findByText(visible)
  await screen.findByRole('button', { name: 'normal · Dead: 2' })

  failing = false
  send.mockClear()
  fireEvent.click(within(issue).getByRole('button', { name: 'Reload' }))
  await waitFor(() => expect(screen.queryByRole('alert')).toBeNull())
  expect(send.mock.calls.map(([url, init]) => `${init?.method ?? 'GET'} ${url}`).sort()).toEqual(
    reads.map((read) => `GET ${base}${read}`).sort(),
  )
  expect(screen.queryByText('Unavailable')).toBeNull()
})

it('keeps the selected authority on language changes and returns a mixed receipt once', async () => {
  let release = () => {}
  const gate = new Promise<void>((resolve) => {
    release = resolve
  })
  const writes: string[] = []
  const send = serve('gateway', async (path, init) => {
    writes.push(path)
    await gate
    const [{ id: first }, { id: second }] = JSON.parse(String(init.body)).targets
    return json({
      results: [
        { id: first, ok: true },
        { id: second, ok: false, error: { code: 'fencing_mismatch', message: 'unreviewed text' } },
      ],
    })
  })
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Review dead letters' }))
  const box = await screen.findByRole('checkbox', { name: 'Select east · id-2' })
  fireEvent.click(box)
  fireEvent.click(screen.getByRole('checkbox', { name: 'Select east · id-1' }))
  const west = await screen.findByRole('checkbox', { name: 'Select west · id-1' })
  expect((west as HTMLInputElement).disabled).toBe(true)
  fireEvent.click(screen.getByRole('button', { name: 'Replay selection (2)' }))
  const modal = within(await screen.findByRole('dialog'))
  const count = send.mock.calls.length
  fireEvent.change(modal.getByRole('combobox'), { target: { value: 'zh-CN' } })
  const submit = await modal.findByRole('button', { name: /确认.*重放/ })
  expect(document.documentElement.lang).toBe('zh-CN')
  expect(send).toHaveBeenCalledTimes(count)
  fireEvent.click(submit)
  fireEvent.click(submit)
  expect(writes).toEqual(['/workspace/ops/services/east/api/v1/jobs/replay'])
  release()
  await screen.findByText('fencing_mismatch')
  expect(document.body.textContent).not.toContain('unreviewed text')
  expect(writes).toHaveLength(1)
  const body = send.mock.calls.find(([, init]) => init?.method === 'POST')?.[1]?.body
  expect(JSON.parse(String(body))).toEqual({
    targets: ['id-2', 'id-1'].map((id) => ({ id, fencing_token: death.fencing_token })),
    max_per_second: 10,
  })
  expect(window.location.search).toBe('?lang=en')
  expect(
    (await screen.findAllByRole('checkbox', { hidden: true })).every(
      (el) => !(el as HTMLInputElement).checked,
    ),
  ).toBe(true)
})

it('explains a manual execution conflict without exposing upstream error text', async () => {
  const send = serve('single', async () =>
    json({ code: 'schedule_already_running', message: 'untrusted diagnostic' }, 409),
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Schedules' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Run now' }))
  fireEvent.click(screen.getByRole('button', { name: 'Confirm: Run now' }))
  await screen.findByText('schedule_already_running')
  expect(document.body.textContent).not.toContain('untrusted diagnostic')
  expect(send.mock.calls.filter((c) => c[1]?.method === 'POST')).toHaveLength(1)
  fireEvent.click(screen.getByRole('button', { name: 'Refresh records' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(send.mock.calls.filter((c) => c[1]?.method === 'POST')).toHaveLength(1)
})

it('clears old selections and caches when the caller changes and never persists credentials', async () => {
  const send = serve('single', async () => json({}))
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Review dead letters' }))
  fireEvent.click(await screen.findByRole('checkbox', { name: 'Select local · id-2' }))
  fireEvent.click(screen.getByRole('button', { name: 'Check access' }))
  const dialog = within(screen.getByRole('dialog'))
  fireEvent.change(dialog.getByLabelText(/Bearer/), { target: { value: 'session-only' } })
  fireEvent.click(dialog.getByRole('button', { name: 'Connect' }))
  await screen.findByRole('button', { name: 'Review dead letters' })
  expect(screen.queryByRole('checkbox')).toBeNull()
  const calls = send.mock.calls.filter(([url]) => String(url).endsWith('/health'))
  expect(calls).toHaveLength(2)
  expect(new Headers(calls.at(-1)?.[1]?.headers).get('Authorization')).toBe('Bearer session-only')
  expect(send.mock.calls.every(([url]) => !String(url).includes('session-only'))).toBe(true)
  expect(JSON.stringify([localStorage, sessionStorage, location.href])).not.toContain('session-only')
})

it('renders read-only workers inventory and applies exact status/queue/job_type filters', async () => {
  const send = serve('single', async () => json({}))
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Workers' }))
  expect(await screen.findByText('worker-py-1')).toBeTruthy()
  expect(screen.getByText('fetch')).toBeTruthy()
  fireEvent.change(screen.getByLabelText('All statuses'), { target: { value: 'online' } })
  await waitFor(() =>
    expect(send.mock.calls.some(([url]) => String(url).includes('/workers?status=online'))).toBe(true),
  )
})

it('submits the revision that was opened, not the latest background snapshot', async () => {
  let revision = 3
  const target = { namespace: 'runtime', scope_type: 'queue', scope_id: 'default' }
  const writes: unknown[] = []
  const send = serve(
    'single',
    async (_, init) => {
      writes.push(JSON.parse(String(init.body)))
      return json({ code: 'invalid_state_transition', message: 'stale' }, 409)
    },
    (path) => {
      if (path.endsWith('/config-schemas'))
        return json({
          schemas: [
            {
              namespace: 'runtime',
              schema: {
                properties: { local_limit: { type: 'integer', minimum: 1 } },
              },
              updated_at: health.timestamp,
            },
          ],
        })
      if (path.endsWith('/configs'))
        return json({
          configs: [
            { ...target, revision, config: { local_limit: revision }, updated_at: health.timestamp },
          ],
        })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Configs' }))
  const refresh = await screen.findByRole('button', { name: 'Refresh' })
  fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
  const dialog = within(await screen.findByRole('dialog'))
  fireEvent.change(dialog.getByRole('spinbutton'), { target: { value: '7' } })
  revision++
  fireEvent.click(refresh)
  await waitFor(() =>
    expect(send.mock.calls.filter(([url]) => String(url).endsWith('/configs'))).toHaveLength(2),
  )
  await screen.findByText('r4')
  fireEvent.click(dialog.getByRole('button', { name: 'Save config' }))
  await waitFor(() =>
    expect(writes).toEqual([{ ...target, config: { local_limit: 7 }, expected_revision: 3 }]),
  )
})

it('creates only if absent and rejects duplicate freeform keys without sending a write', async () => {
  const writes: unknown[] = []
  serve(
    'single',
    async (_, init) => {
      writes.push(JSON.parse(String(init.body)))
      return json({ code: 'invalid_state_transition', message: 'conflict' }, 409)
    },
    (path) => {
      if (path.endsWith('/config-schemas')) return json({ schemas: [] })
      if (path.endsWith('/configs')) return json({ configs: [] })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Configs' }))
  fireEvent.click(await screen.findByRole('button', { name: 'New config' }))
  const dialog = within(await screen.findByRole('dialog'))
  fireEvent.change(dialog.getByLabelText('Namespace'), { target: { value: 'app' } })
  fireEvent.change(dialog.getByLabelText('Key'), { target: { value: 'field' } })
  fireEvent.click(dialog.getByRole('button', { name: /Add field/ }))
  const second = dialog.getAllByLabelText('Key')[1]
  if (!second) throw new Error('missing second field')
  fireEvent.change(second, { target: { value: 'field' } })
  fireEvent.click(dialog.getByRole('button', { name: 'Save config' }))
  expect(writes).toHaveLength(0)
  fireEvent.change(second, { target: { value: '__proto__' } })
  fireEvent.click(dialog.getByRole('button', { name: 'Save config' }))
  await waitFor(() =>
    expect(writes).toEqual([
      {
        namespace: 'app',
        scope_type: 'queue',
        scope_id: 'default',
        expected_revision: 0,
        config: { field: '', ['__proto__']: '' },
      },
    ]),
  )
})

it.each([
  [{}, 'Inherited from Global: true'],
  [{ draining: null }, 'Clear inherited value (null)'],
  [{ draining: false }, 'Disabled (false)'],
] as const)('shows and submits the actual queue override %j', async (config, label) => {
  const writes: unknown[] = []
  const base = { namespace: 'runtime', revision: 2, updated_at: health.timestamp }
  const target = { namespace: 'runtime', scope_type: 'queue', scope_id: 'bulk' }
  serve(
    'single',
    async (_, init) => {
      writes.push(JSON.parse(String(init.body)))
      return json({ ...base, ...target, config, revision: 3 })
    },
    (path) => {
      if (path.endsWith('/config-schemas'))
        return json({
          schemas: [{ namespace: 'runtime', updated_at: health.timestamp, schema: runtimeSchema }],
        })
      if (path.endsWith('/configs'))
        return json({
          configs: [
            { ...base, scope_type: 'global', scope_id: 'default', config: { draining: true } },
            { ...base, ...target, config },
          ],
        })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Configs' }))
  const edits = await screen.findAllByRole('button', { name: 'Edit' })
  if (!edits[1]) throw Error('Missing queue layer')
  fireEvent.click(edits[1])
  const dialog = within(await screen.findByRole('dialog'))
  expect(dialog.getByRole('combobox').textContent).toBe(label)
  fireEvent.click(dialog.getByRole('button', { name: 'Save config' }))
  await waitFor(() => expect(writes).toEqual([{ ...target, config, expected_revision: 2 }]))
})

it('round-trips literal keys and empty freeform entries without adding placeholder rows', async () => {
  const config = { '  field  ': 1, '': '', ['__proto__']: { safe: true }, ' ': false, clear: null }
  const target = { namespace: 'custom', scope_type: 'queue', scope_id: 'bulk' }
  const entry = { ...target, config, revision: 7, updated_at: health.timestamp }
  const writes: unknown[] = []
  serve(
    'single',
    async (_, init) => {
      writes.push(JSON.parse(String(init.body)))
      return json({ ...entry, revision: 8 })
    },
    (path) => {
      if (path.endsWith('/config-schemas')) return json({ schemas: [] })
      if (path.endsWith('/configs')) return json({ configs: [entry] })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Configs' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
  const dialog = within(await screen.findByRole('dialog'))
  fireEvent.click(dialog.getByRole('button', { name: /Add field/ }))
  fireEvent.click(dialog.getByRole('button', { name: 'Save config' }))
  await waitFor(() => expect(writes).toEqual([{ ...target, config, expected_revision: 7 }]))
})

it('previews nested merge patches without saving inherited values into the edited layer', async () => {
  const writes: unknown[] = []
  const base = { namespace: 'crawler', updated_at: health.timestamp, revision: 1 }
  const entry = { ...base, scope_type: 'queue', scope_id: 'queue-A', config: {} }
  serve(
    'single',
    async (_, init) => {
      writes.push(JSON.parse(String(init.body)))
      return json({ ...entry, revision: 2 })
    },
    (path) => {
      if (path.endsWith('/config-schemas'))
        return json({
          schemas: [
            {
              namespace: 'crawler',
              schema: { properties: { nested: { type: 'object' } } },
              updated_at: health.timestamp,
            },
          ],
        })
      if (path.endsWith('/configs'))
        return json({
          configs: [
            {
              ...base,
              scope_type: 'global',
              scope_id: 'default',
              config: { nested: { keep: 1, drop: 2 } },
            },
            entry,
            {
              ...base,
              scope_type: 'service',
              scope_id: 'East',
              config: { nested: { drop: null, add: [3] } },
            },
          ],
        })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Configs' }))
  const edits = await screen.findAllByRole('button', { name: 'Edit' })
  if (!edits[1]) throw Error('Missing queue layer')
  fireEvent.click(edits[1])
  const dialog = within(await screen.findByRole('dialog'))
  expect(dialog.getByLabelText('nested').getAttribute('placeholder')).toBe(
    'Inherited from Service: {"keep":1,"add":[3]}',
  )
  fireEvent.click(dialog.getByRole('button', { name: 'Save config' }))
  await waitFor(() =>
    expect(writes).toEqual([
      {
        namespace: 'crawler',
        scope_type: 'queue',
        scope_id: 'queue-A',
        config: {},
        expected_revision: 1,
      },
    ]),
  )
})

it('distinguishes unsupported, disconnected and denied previews from an empty list and recovers by GET', async () => {
  let mode = 404
  const send = serve(
    'single',
    async () => json({}),
    (path) => {
      if (!path.includes('/jobs/dead?') || !mode) return
      if (mode === 404) return new Response('old host', { status: 404 })
      if (mode === 503) throw Error('untrusted connection error')
      return json({ code: 'forbidden', message: 'untrusted denial' }, 403)
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Review dead letters' }))
  await screen.findByText(/does not support this operation/)
  for (const [status, code] of [
    [503, 'backend_unavailable'],
    [403, 'forbidden'],
  ] as const) {
    mode = status
    fireEvent.click(screen.getByRole('button', { name: 'Reload' }))
    await screen.findByText(code)
    expect(screen.queryByRole('checkbox')).toBeNull()
    expect(screen.queryByText('No standalone dead jobs in this preview')).toBeNull()
  }
  mode = 0
  fireEvent.click(screen.getByRole('button', { name: 'Reload' }))
  await screen.findByRole('checkbox', { name: 'Select local · id-1' })
  expect(send.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(0)
  expect(document.body.textContent).not.toContain('untrusted')
})

it('requires a fresh selection after a same-ID death or a failed background read, even in an open dialog', async () => {
  let token = death.fencing_token
  const send = serve(
    'single',
    async () => json({}),
    (path) => {
      if (path.includes('/jobs/dead?')) return json({ jobs: [{ ...death, fencing_token: token }] })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Review dead letters' }))
  fireEvent.click(await screen.findByRole('checkbox', { name: 'Select local · id-1' }))
  const refresh = screen.getByRole('button', { name: 'Refresh' })
  fireEvent.click(screen.getByRole('button', { name: 'Replay selection (1)' }))
  const dialog = within(screen.getByRole('dialog'))
  const confirm = dialog.getByRole('button', { name: 'Confirm: Replay selection' }) as HTMLButtonElement
  token = '9007199254740994'
  fireEvent.click(refresh)
  await screen.findByText(/The selected jobs changed/)
  await waitFor(() => expect(confirm.disabled).toBe(true))
  expect(dialog.getByText('id-1 · 9007199254740993')).toBeTruthy()
  fireEvent.click(confirm)
  expect(send.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(0)
})

it('refreshes only the original service after an uncertain write, never reusing the selection', async () => {
  let submitted = false
  const send = serve(
    'gateway',
    async () => {
      submitted = true
      throw Error('private transport failure')
    },
    (path) => {
      if (submitted && path.includes('/east/api/v1/jobs/dead?')) return json({ jobs: [] })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Review dead letters' }))
  fireEvent.click(await screen.findByRole('checkbox', { name: 'Select east · id-1' }))
  fireEvent.click(screen.getByRole('button', { name: 'Replay selection (1)' }))
  send.mockClear()
  fireEvent.click(screen.getByRole('button', { name: 'Confirm: Replay selection' }))
  await screen.findByText('Requeued: 0 · Changed: 0 · Failed: 0 · Unknown: 1')
  await screen.findByText('No standalone dead jobs in this preview')
  expect(screen.getByText('outcome_unknown')).toBeTruthy()
  expect(document.body.textContent).not.toContain('private transport')
  fireEvent.click(screen.getByRole('button', { name: 'Done' }))
  expect(screen.queryByRole('button', { name: /Replay selection/ })).toBeNull()
  expect(send.mock.calls.every(([url]) => String(url).includes('/east/'))).toBe(true)
  expect(send.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(1)
})

it('shows overlapping pause scopes across pages and removes only the confirmed type on its queue', async () => {
  const stamp = health.timestamp
  const writes: unknown[] = []
  const send = serve(
    'single',
    async (path, init) => {
      const target = JSON.parse(String(init.body))
      writes.push([path, target])
      return json({ ...target, paused: false })
    },
    (path) => {
      if (!path.includes('/queues/pauses?')) return
      if (path.includes('cursor=page2'))
        return json({ pauses: [{ queue: 'images', id: '3', paused_at: stamp }] })
      return json({
        pauses: [
          { queue: 'images', job_type: 'fetch', id: '1', paused_at: stamp },
          { queue: 'reports', id: '2', paused_at: stamp },
        ],
        next_cursor: 'page2',
      })
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Queue controls' }))
  await screen.findByText(/More pauses may apply/)
  expect(screen.queryByRole('button', { name: 'Expire jobs' })).toBeNull()
  fireEvent.click(screen.getByRole('button', { name: 'Load more pauses' }))
  await screen.findByText('The entire queue is also paused.')
  expect(screen.queryByText(/More pauses may apply/)).toBeNull()
  const [resume] = screen.getAllByRole('button', { name: 'Resume' })
  if (!resume) throw Error('No type pause')
  fireEvent.click(resume)
  const modal = within(screen.getByRole('dialog'))
  expect(modal.getByText('images')).toBeTruthy()
  expect(modal.getByText('fetch')).toBeTruthy()
  fireEvent.click(modal.getByRole('button', { name: 'Confirm: Resume claims' }))
  await screen.findByText(/This pause was removed/)
  expect(writes).toEqual([['/workspace/ops/api/v1/queues/resume', { queue: 'images', job_type: 'fetch' }]])
  expect(send.mock.calls.every(([url]) => !String(url).includes('job_type'))).toBe(true)
})

it('requires independent maintenance permission and confirms a bounded service-wide pass', async () => {
  const writes: unknown[] = []
  serve(
    'single',
    async (path, init) => {
      writes.push([path, JSON.parse(String(init.body))])
      return json({ expired: 2 })
    },
    undefined,
    ['ops:read', 'ops:maintenance'],
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Queue controls' }))
  await screen.findByText('No queue control permission')
  expect(screen.queryByRole('button', { name: 'Pause claims' })).toBeNull()
  const input = screen.getByRole('spinbutton')
  fireEvent.change(input, { target: { value: '65' } })
  const expire = screen.getByRole('button', { name: 'Expire jobs' }) as HTMLButtonElement
  expect(expire.disabled).toBe(true)
  fireEvent.change(input, { target: { value: '3' } })
  fireEvent.click(expire)
  expect(screen.getByText(/at most 3 expired waiting jobs/)).toBeTruthy()
  expect(writes).toEqual([])
  fireEvent.click(screen.getByRole('button', { name: 'Confirm: Expire jobs' }))
  await screen.findByText(/Expired waiting jobs cancelled: 2/)
  expect(writes).toEqual([['/workspace/ops/api/v1/maintenance/expire', { limit: 3 }]])
})

it('blocks a pending pause when its service goes offline and requires a fresh authorized read', async () => {
  let offline = false
  const send = serve(
    'single',
    async () => json({ queue: 'empty', paused: true }),
    (path) => {
      if (offline && path.includes('/queues/pauses?'))
        return json({ code: 'backend_unavailable', message: 'private' }, 503)
    },
  )
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: 'Queue controls' }))
  fireEvent.change(await screen.findByPlaceholderText('Name an existing or empty queue'), {
    target: { value: 'empty' },
  })
  const refresh = screen.getByRole('button', { name: 'Refresh' })
  fireEvent.click(screen.getByRole('button', { name: 'Pause claims' }))
  const modal = within(screen.getByRole('dialog'))
  const confirm = modal.getByRole('button', { name: 'Confirm: Pause claims' }) as HTMLButtonElement
  offline = true
  fireEvent.click(refresh)
  await waitFor(() => expect(confirm.disabled).toBe(true))
  fireEvent.click(confirm)
  expect(send.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(0)
  fireEvent.click(modal.getByRole('button', { name: 'Back' }))
  offline = false
  fireEvent.click(await screen.findByRole('button', { name: 'Reload' }))
  await screen.findByText('No active queue or type pauses.')
  expect(send.mock.calls.filter(([, init]) => init?.method === 'POST')).toHaveLength(0)
})
