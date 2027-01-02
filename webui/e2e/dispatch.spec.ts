import { expect, type Locator, type Page, test } from '@playwright/test'
import {
  attempt,
  definition,
  delivery,
  finish,
  gateway,
  health,
  queue,
  run,
  schedule,
  services,
} from '../test/fixtures.js'

function button(root: Page | Locator, name: string) {
  return root.getByRole('button', { name, exact: true })
}

async function host(page: Page) {
  const writes: string[] = [],
    reads: string[] = [],
    errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await page.route('**/*', async (route) => {
    const req = route.request()
    const { pathname, search } = new URL(req.url())
    const reply = (json: unknown, status = 200) => route.fulfill({ json, status })
    if (pathname === '/jobloom-config.json') return reply(gateway)
    if (pathname === '/services')
      return reply({
        services: services.map((row) =>
          row.id === 'east' ? { ...row, permissions: [...row.permissions, 'ops:dispatch'] } : row,
        ),
      })
    if (!pathname.includes('/api/')) return route.continue()
    if (req.method() !== 'GET') {
      writes.push(pathname)
      return route.abort()
    }
    reads.push(pathname + search)
    if (pathname.endsWith('/health')) return reply(health)
    if (pathname.endsWith('/queues/stats')) return reply({ queues: [queue] })
    if (pathname.endsWith('/definitions')) return reply({ definitions: [definition] })
    if (pathname.endsWith('/deliveries'))
      return reply({ deliveries: [{ ...delivery, outcome: 'deduplicated' }] })
    if (pathname.endsWith('/jobs')) return reply({ jobs: [] })
    if (pathname.endsWith('/attempts')) return reply({ attempts: [attempt] })
    if (pathname.endsWith('/runs')) return reply({ runs: [run] })
    if (pathname.endsWith('/finishes')) return reply({ finishes: [finish], truncated: false })
    return reply({ code: 'not_found', message: 'untrusted' }, 404)
  })
  const go = async () => {
    await page.goto('/?lang=en')
    await page.getByRole('navigation').getByText('Schedules', { exact: true }).click()
  }
  const close = async () => {
    await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toHaveCount(0)
  }
  return {
    go,
    close,
    writes,
    reads,
    errors,
    modal: page.getByRole('dialog'),
    east: page.getByRole('region', { name: 'east' }),
    west: page.getByRole('region', { name: 'west' }),
  }
}

test('same schedule, run and job IDs stay on the selected service even without dispatch grants', async ({
  page,
}) => {
  const { go, close, modal, east, west, reads, writes, errors } = await host(page)
  await go()
  await expect(button(east, 'Find or create')).toBeVisible()
  await expect(button(west, 'Find or create')).toHaveCount(0)
  await expect(button(page, 'Run now')).toHaveCount(0)
  await button(west, 'Deliveries').click()
  await expect(modal.getByText('Deduplication hit · r3')).toBeVisible()
  await expect(modal.getByText('No dispatch permission')).toBeVisible()
  await expect(button(modal, 'Dispatch now')).toHaveCount(0)
  await button(modal, 'id-1').click()
  await expect(modal.getByText(`Attempt ${attempt.attempt_no}`, { exact: true })).toBeVisible()
  await close()
  await page.getByRole('navigation').getByText('Batch runs', { exact: true }).click()
  await east.getByText(run.task_type, { exact: true }).click()
  await button(modal, 'id-1').click()
  await expect(modal.getByText(`Attempt ${attempt.attempt_no}`, { exact: true })).toBeVisible()
  expect(reads.filter((p) => p.includes('/attempts'))).toEqual(
    ['west', 'east'].map((id) => `/services/${id}/api/v1/jobs/id-1/attempts?limit=20`),
  )
  await close()
  // Overview/search reads use the older inventory, never its callback assumption.
  await page.keyboard.press('Control+k')
  await modal.getByRole('searchbox').fill('hourly')
  await button(modal, 'Hourly west · hourly').click()
  await expect(modal.getByText('Deduplication hit · r3')).toBeVisible()
  await expect(button(modal, 'Run now')).toHaveCount(0)
  expect(writes).toEqual([])
  expect(errors).toEqual([])
})

test('manual delivery never replaces a lost intent; check the right revision across pages and drawers', async ({
  page,
}) => {
  const { go, close, east, modal, writes, errors } = await host(page)
  let receipt = ''
  await page.route('**/east/api/v1/schedules/dispatch', async (route) => {
    const req = route.request().postDataJSON()
    expect(req).toEqual({
      id: 'hourly',
      expected_revision: 3,
      request_id: expect.stringMatching(/^[0-9a-f]{32}$/),
    })
    writes.push(req.request_id)
    receipt = `srun_${req.request_id}`
    return route.abort()
  })
  await page.route('**/east/api/v1/schedules/hourly/deliveries**', (route) => {
    const later = new URL(route.request().url()).searchParams.get('cursor') === 'older'
    return route.fulfill({
      json: later
        ? { deliveries: [{ ...delivery, id: receipt }] }
        : { deliveries: [{ ...delivery, revision: 2, job_status: 'retry_wait' }], next_cursor: 'older' },
    })
  })
  await go()
  await button(east, 'Deliveries').click()
  await expect(modal.getByText('Retrying')).toBeVisible()
  await button(modal, 'Dispatch now').click()
  await button(modal, 'Confirm: Dispatch now').dblclick()
  await expect(modal.getByText('outcome_unknown')).toBeVisible()
  await expect(modal.getByText(receipt, { exact: true })).toBeVisible()
  await close()
  await button(east, 'Deliveries').click()
  await expect(button(modal, 'Dispatch now')).toBeDisabled()
  await button(modal, 'Next').click()
  await expect(modal.getByText(/Delivery confirmed/)).toBeVisible()
  await expect(button(modal, 'Dispatch now')).toBeEnabled()
  expect(writes).toHaveLength(1)
  expect(errors).toEqual([])
})

test('an old Cron stays visible for repair but cannot be dispatched or resubmitted', async ({ page }) => {
  const { go, east, modal, writes, errors } = await host(page)
  const legacy = '15/20 9 * * 1-5'
  const old = { ...definition, schedule: { ...schedule, interval_seconds: undefined, cron_expr: legacy } }
  await page.route('**/east/api/v1/schedules/definitions**', (route) =>
    route.fulfill({ json: { definitions: [old] } }),
  )
  await go()
  await button(east, 'Deliveries').click()
  await expect(modal.getByText(legacy, { exact: true })).toBeVisible()
  await expect(button(modal, 'Dispatch now')).toBeDisabled()
  await button(modal, 'Replace definition').click()
  await modal.getByLabel('Approved JSON input').fill('{}')
  await button(modal, 'Review schedule').click()
  await expect(modal.getByRole('alert')).toContainText('A-B/N')
  await modal.getByLabel('Cron expression', { exact: true }).fill('15-59/20 9 * * 1-5')
  await button(modal, 'Review schedule').click()
  await expect(button(modal, 'Confirm: Replace definition')).toBeEnabled()
  expect(writes).toEqual([])
  expect(errors).toEqual([])
})

test('a concurrent retirement invalidates a reviewed replacement; recreation uses a fresh input and the tombstone', async ({
  page,
}) => {
  const { go, east, modal, writes, errors } = await host(page)
  let state: unknown = definition
  await page.route('**/east/api/v1/schedules/definitions**', (route) => {
    const exact = new URL(route.request().url()).searchParams.get('id')
    if (exact) expect(exact).toBe('hourly')
    return route.fulfill({ json: { definitions: exact || !writes.length ? [state] : [] } })
  })
  await page.route('**/east/api/v1/schedules/declare', (route) => {
    const body = route.request().postDataJSON()
    writes.push(String(body.expected_revision))
    if (writes.length === 1) {
      expect(body.input).toEqual({ value: 'private-draft' })
      expect(body.timezone).toBe('Asia/Shanghai')
      state = { id: 'hourly', kind: 'enqueue', deleted: true, revision: 4 }
      return route.fulfill({
        status: 409,
        json: { code: 'invalid_state_transition', message: 'private-draft' },
      })
    }
    expect(body).toMatchObject({
      id: 'hourly',
      queue: 'normal',
      job_type: 'fetch',
      expected_revision: 4,
      input: {},
    })
    state = { ...definition, revision: 5, schedule: { ...schedule, name: 'hourly' } }
    return route.fulfill({ json: state })
  })
  await go()
  await button(east, 'Deliveries').click()
  await button(modal, 'Replace definition').click()
  const input = modal.getByLabel('Approved JSON input')
  await expect(input).toHaveValue('')
  await input.fill('{"value":"clear-on-change"}')
  await modal.getByLabel('Queue', { exact: true }).fill('alternate')
  await expect(input).toHaveValue('')
  await input.fill('{"value":"private-draft"}')
  const zone = modal.getByLabel('Time zone', { exact: true })
  await zone.fill('CST')
  await button(modal, 'Review schedule').click()
  await expect(modal.getByRole('alert')).toContainText('time zone')
  expect(writes).toEqual([])
  await zone.fill('asia/shanghai')
  await button(modal, 'Review schedule').click()
  await expect(modal.getByText('Asia/Shanghai')).toBeVisible()
  await expect(modal).not.toContainText('private-draft')
  await expect(modal.getByText('alternate')).toBeVisible()
  await button(modal, 'Confirm: Replace definition').click()
  await expect(modal.getByText('invalid_state_transition', { exact: true })).toBeVisible()
  await expect(modal).not.toContainText('private-draft')
  await button(modal, 'Refresh records').click()
  await expect(modal.getByText('Retired', { exact: true })).toBeVisible()
  expect(writes).toEqual(['3'])
  await button(modal, 'Recreate schedule').click()
  await expect(input).toHaveValue('')
  await modal.getByLabel('Queue', { exact: true }).fill('normal')
  await modal.getByLabel('Job type', { exact: true }).fill('fetch')
  await input.fill('{}')
  await button(modal, 'Review schedule').click()
  await expect(modal.getByText('4', { exact: true })).toBeVisible()
  await button(modal, 'Confirm: Recreate schedule').click()
  await expect(modal.getByText('hourly · r5')).toBeVisible()
  expect(writes).toEqual(['3', '4'])
  expect(await page.evaluate(() => [localStorage.length, sessionStorage.length])).toEqual([0, 0])
  expect(page.url()).not.toContain('private-draft')
  expect(errors).toEqual([])
})

test('denied capabilities are not old hosts, and degraded hosts cannot write', async ({ page }) => {
  const { go, east, modal, writes, reads } = await host(page)
  await page.route('**/west/api/v1/schedules/definitions', (route) =>
    route.fulfill({ status: 403, json: { code: 'forbidden', message: 'private' } }),
  )
  await page.route('**/east/api/v1/health', (route) =>
    route.fulfill({ json: { ...health, degraded: true } }),
  )
  await go()
  await expect(page.getByText('forbidden', { exact: true })).toBeVisible()
  await expect(button(page, 'Run now')).toHaveCount(0)
  await button(east, 'Deliveries').click()
  await expect(modal.getByText('Deduplication hit · r3')).toBeVisible()
  await expect(button(modal, 'Dispatch now')).toHaveCount(0)
  expect(writes).toEqual([])
  expect(reads.filter((p) => p.endsWith('/west/api/v1/schedules'))).toHaveLength(0)
})

test('finish condition misses, missing jobs and truncated int64 histories remain distinct', async ({
  page,
}) => {
  const { go, modal, east, writes } = await host(page)
  const { job_id, job_status, ...snapshot } = finish
  const newest = 9007199254740993n
  const finishes = Array.from({ length: 16 }, (_, i) => ({
    ...snapshot,
    terminal_generation: String(newest - BigInt(i)),
    ...(i === 0
      ? { outcome: 'skipped' }
      : { job_id: `${job_id}-${i}`, job_status: i === 1 ? null : job_status }),
  }))
  await page.route('**/east/api/v1/runs/batch/finishes', (route) =>
    route.fulfill({ json: { finishes, truncated: true } }),
  )
  await go()
  await page.getByRole('navigation').getByText('Batch runs', { exact: true }).click()
  await east.getByText(run.task_type, { exact: true }).click()
  await expect(modal.getByText(/Showing the latest 16/)).toBeVisible()
  await expect(modal.getByText(/Condition not met/)).toBeVisible()
  await expect(modal.getByText('Job no longer retained')).toBeVisible()
  await expect(button(modal, 'id-1-1')).toHaveCount(0)
  expect((await modal.getByText(/^Generation /).allTextContents()).slice(0, 2)).toEqual([
    'Generation 9007199254740993 · Failed',
    'Generation 9007199254740992 · Failed',
  ])
  expect(writes).toEqual([])
})
