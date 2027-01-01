// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { App } from '../src/App'
import { gateway, health, job, json, queue, run, schedule, services, single, worker } from './fixtures'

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
) {
  const send = vi.fn<typeof fetch>(async (url, init = {}) => {
    const path = String(url)
    if (path === '/workspace/ops/jobloom-config.json') return json(mode === 'single' ? single : gateway)
    if (path === '/workspace/ops/services?permissions=1') return json({ services })
    if (init.method === 'POST') return write(path, init)
    const reply = read?.(path)
    if (reply) return reply
    if (path.endsWith('/health'))
      return json({ ...health, service_name: path.includes('/west/') ? 'West' : 'East' })
    if (path.endsWith('/queues/stats')) return json({ queues: [queue] })
    if (path.endsWith('/schedules')) return json({ schedules: [schedule] })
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
  { service: 'east', reads: ['schedules'], visible: 'West · UTC' },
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
    const [first, second] = JSON.parse(String(init.body)).job_ids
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
  fireEvent.click(screen.getByRole('button', { name: 'Retry selection (2)' }))
  const modal = within(await screen.findByRole('dialog'))
  const count = send.mock.calls.length
  fireEvent.change(modal.getByRole('combobox'), { target: { value: 'zh-CN' } })
  const submit = await modal.findByRole('button', { name: /确认.*重放/ })
  expect(document.documentElement.lang).toBe('zh-CN')
  expect(send).toHaveBeenCalledTimes(count)
  fireEvent.click(submit)
  fireEvent.click(submit)
  expect(writes).toEqual(['/workspace/ops/services/east/api/v1/jobs/retry-batch'])
  release()
  await screen.findByText('fencing_mismatch')
  expect(document.body.textContent).not.toContain('unreviewed text')
  expect(writes).toHaveLength(1)
  const body = send.mock.calls.find(([, init]) => init?.method === 'POST')?.[1]?.body
  expect(JSON.parse(String(body))).toEqual({ job_ids: ['id-2', 'id-1'] })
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
