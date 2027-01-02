import { expect, type Page, test } from '@playwright/test'
import {
  attempt,
  callback,
  checkpoint,
  death,
  event,
  gateway,
  health,
  job,
  queue,
  run,
  services,
  single,
  stamp,
} from '../test/fixtures.js'

// Browser-only transport faults. No simulated views enter the release build.
async function fixture(page: Page, multi: boolean) {
  const writes: string[] = [],
    reads: string[] = []
  let started = false
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await page.route('**/*', async (route) => {
    const request = route.request()
    const { pathname, searchParams, search, origin } = new URL(request.url())
    const finish = (value: unknown, status = 200) => route.fulfill({ json: value, status })
    if (origin !== 'http://127.0.0.1:43915') return route.abort()
    if (pathname === '/jobloom-config.json') return finish(multi ? gateway : single)
    if (pathname === '/services' && !search) return finish({ services })
    if (!pathname.includes('/api/')) return route.continue()
    const west = pathname.startsWith('/services/west/')
    const name = west ? 'Archive' : 'Catalog'
    if (request.method() === 'POST') {
      writes.push(pathname)
      if (pathname.endsWith('/hourly/run')) {
        started = true
        return finish(event, 202)
      }
      if (pathname.endsWith('/jobs/replay')) {
        const { targets, max_per_second } = request.postDataJSON()
        expect(max_per_second).toBe(4)
        expect(targets).toEqual(
          ['next-Catalog', 'more-Catalog'].map((id) => ({ id, fencing_token: death.fencing_token })),
        )
        return finish({
          results: targets.map(({ id }: { id: string }, i: number) =>
            i === 0
              ? { id, ok: true }
              : { id, ok: false, error: { code: 'fencing_mismatch', message: 'private message' } },
          ),
        })
      }
      return route.abort()
    }
    reads.push(pathname + search)
    if (pathname.endsWith('/health'))
      return finish({
        ...health,
        service_name: name,
        instance_id: `${name}-01`,
        ...(west ? { backend_mode: 'redis_memory_fallback', degraded: true } : {}),
      })
    if (pathname.endsWith('/queues/stats')) return finish({ queues: [queue] })
    if (pathname.endsWith('/jobs/dead')) {
      if (searchParams.has('cursor')) {
        if (searchParams.get('cursor') !== name)
          return finish({ code: 'invalid_argument', message: 'wrong cursor' }, 400)
        return finish({
          jobs: [
            { ...death, id: `next-${name}` },
            { ...death, id: `more-${name}` },
          ],
        })
      }
      return finish({ jobs: [death, { ...death, id: 'id-2' }], next_cursor: name })
    }
    if (pathname.endsWith('/schedules/definitions')) return finish({ definitions: [callback] })
    if (pathname.endsWith('/hourly/runs'))
      return finish({ runs: started ? [{ ...event, status: 'completed', finished_at: stamp }] : [] })
    if (pathname.endsWith('/runs'))
      return finish({ runs: searchParams.get('status') === 'pending' ? [] : [run] })
    if (pathname.endsWith('/jobs')) {
      if (searchParams.get('status') === 'completed')
        return finish({ jobs: [{ ...job, status: 'completed' }] })
      if (searchParams.has('cursor')) {
        if (searchParams.get('cursor') !== name)
          return finish({ code: 'invalid_argument', message: 'wrong cursor' }, 400)
        return finish({ jobs: [{ ...job, id: `next-${name}` }] })
      }
      return finish({ jobs: [job, { ...job, id: 'id-2' }], next_cursor: name })
    }
    if (pathname.endsWith('/attempts'))
      return finish({ attempts: [{ ...attempt, job_id: pathname.split('/').at(-2) }] })
    return finish({ code: 'not_found', message: 'private' }, 404)
  })
  return { reads, writes, errors }
}

test('federated cursors, filters, selection and confirmations stay scoped through locale changes', async ({
  page,
}) => {
  const { reads, writes, errors } = await fixture(page, true)
  await page.goto('/?lang=en&theme=dark')
  await expect(page.getByText('west is degraded')).toBeVisible()
  await page.getByRole('button', { name: 'Review dead letters' }).click()
  const east = page.getByRole('region', { name: 'east' })
  const west = page.getByRole('region', { name: 'west' })
  await east.getByRole('checkbox', { name: 'Select east · id-2' }).check()
  await expect(west.getByRole('checkbox').first()).toBeDisabled()
  await page.getByRole('button', { name: 'Next', exact: true }).first().click()
  await expect(east.getByText(/next-Catalog/)).toBeVisible()
  await expect(west.getByText(/id-1/)).toBeVisible()
  await expect(page.getByRole('checkbox', { checked: true })).toHaveCount(0)
  await east.getByRole('button', { name: 'Select page' }).click()
  await east.getByRole('spinbutton', { name: /Starts/ }).fill('4')
  await page.getByRole('button', { name: 'Replay selection (2)' }).click()
  const confirm = page.getByRole('dialog')
  await expect(confirm.getByText(`next-Catalog · ${death.fencing_token}`)).toBeVisible()
  const before = reads.length
  await confirm.getByRole('combobox').selectOption('zh-CN')
  await expect(confirm.getByRole('button', { name: '确认重放所选死信' })).toBeVisible()
  expect(reads).toHaveLength(before)
  await confirm.getByRole('button', { name: '确认重放所选死信' }).click()
  await expect(confirm.getByText('fencing_mismatch')).toBeVisible()
  await expect(page.getByText('private message')).toHaveCount(0)
  expect(writes).toEqual(['/services/east/api/v1/jobs/replay'])
  await page.keyboard.press('Escape')
  await expect(page.getByRole('checkbox', { checked: true })).toHaveCount(0)
  expect(errors).toEqual([])
})

test('embedded page follows language, confirms a manual trigger and checks its exact execution', async ({
  page,
}) => {
  const { writes, errors } = await fixture(page, false)
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/?layout=embed&theme=auto&lang=zh-CN')
  await page.getByRole('navigation').getByText('定时调度').click()
  await page.getByRole('button', { name: '立即运行', exact: true }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('combobox').selectOption('en')
  await dialog.getByRole('button', { name: 'Confirm: Run now' }).click()
  await expect(dialog.getByText(/Manual execution found/)).toBeVisible()
  expect(writes).toEqual(['/api/v1/schedules/hourly/run'])
  await page.keyboard.press('Escape')
  await page.keyboard.press('Control+k')
  await dialog.getByRole('searchbox').fill('id-1')
  await dialog.getByText('fetch').click()
  await expect(dialog.getByText('Attempt 9007199254740993')).toBeVisible()
  await page.keyboard.press('Escape')
  await page.getByRole('navigation').getByText('Jobs', { exact: true }).click()
  await page.getByPlaceholder('Exact queue name').fill('normal')
  await page.getByPlaceholder('Exact job type').fill('fetch')
  await page.getByRole('button', { name: 'Apply filters' }).click()
  await page.getByRole('button', { name: 'Retry', exact: true }).first().click()
  await dialog.getByRole('button', { name: 'Confirm: Retry job' }).click()
  await expect(dialog.getByText('outcome_unknown')).toBeVisible()
  expect(writes).toEqual(['/api/v1/schedules/hourly/run', '/api/v1/jobs/id-1/retry'])
  expect(errors).toEqual([])
})

test('config editor preserves numeric enums, JSON field types and rejected drafts', async ({ page }) => {
  const { errors } = await fixture(page, false)
  const writes: unknown[] = []
  const target = { namespace: 'crawler', scope_type: 'queue', scope_id: 'default' }
  const schema = {
    properties: {
      depth: { type: 'integer', enum: [1, 2, 3] },
      nested: { type: 'object' },
    },
  }
  await page.route('**/api/v1/config-schemas', (route) =>
    route.fulfill({ json: { schemas: [{ namespace: 'crawler', schema, updated_at: stamp }] } }),
  )
  await page.route('**/api/v1/configs', (route) => {
    const req = route.request()
    if (req.method() === 'GET') {
      return route.fulfill({
        json: { configs: [{ ...target, revision: 2, config: { depth: 1 }, updated_at: stamp }] },
      })
    }
    writes.push(req.postDataJSON())
    return route.fulfill({ status: 409, json: { code: 'invalid_state_transition', message: 'conflict' } })
  })
  await page.goto('/?lang=en')
  await page.getByRole('button', { name: 'Configs' }).click()
  await page.getByRole('button', { name: 'Edit', exact: true }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('combobox', { name: 'depth' }).click()
  await page.getByRole('option', { name: 'Clear inherited value (null)' }).click()
  await dialog.getByRole('tab', { name: 'JSON editor' }).click()
  await expect(dialog.locator('.cm-content')).toContainText('"depth": null')
  await dialog.getByRole('tab', { name: 'Form' }).click()
  await expect(dialog.getByRole('combobox', { name: 'depth' })).toContainText(
    'Clear inherited value (null)',
  )
  await dialog.getByRole('combobox', { name: 'depth' }).click()
  await page.getByRole('option', { name: '3', exact: true }).click()
  await dialog.getByLabel('nested').fill('{"flag":false}')
  await dialog.getByRole('tab', { name: 'JSON editor' }).click()
  const editor = dialog.locator('.cm-content')
  await expect(editor).toContainText('"depth": 3')
  for (const bad of ['{"depth":1,"depth":2}', '{"nested":{"x":0,"\\u0078":2}}', '{"nested":{"x":1e400}}']) {
    await editor.click()
    await page.keyboard.press('ControlOrMeta+a')
    await page.keyboard.insertText(bad)
    await expect(dialog.getByRole('button', { name: 'Format' })).toBeDisabled()
    await dialog.getByRole('tab', { name: 'Form' }).click()
    await dialog.getByRole('button', { name: 'Save config' }).click()
    await expect(editor).toHaveText(bad)
    expect(writes).toEqual([])
  }
  await editor.click()
  await page.keyboard.press('ControlOrMeta+a')
  await page.keyboard.insertText('{"depth":2,"nested":{"flag":false}}')
  await dialog.getByRole('button', { name: 'Save config' }).click()
  await expect(page.getByText(/This config changed/).first()).toBeVisible()
  await expect(editor).toContainText('"depth":2')
  expect(writes).toEqual([
    { ...target, expected_revision: 2, config: { depth: 2, nested: { flag: false } } },
  ])
  expect(errors).toEqual([])
})

test('narrow preview applies the UTC half-open window, drops stale picks and submits only proofs', async ({
  page,
}) => {
  const { reads, errors } = await fixture(page, false)
  const writes: unknown[] = []
  await page.route('**/api/v1/jobs/replay', (route) => {
    const { targets, max_per_second } = route.request().postDataJSON()
    writes.push({ targets, max_per_second })
    return route.fulfill({
      json: {
        results: [
          { id: death.id, ok: true },
          {
            id: 'id-2',
            ok: false,
            error: { code: 'invalid_state_transition', message: 'private diagnostic' },
          },
        ],
      },
    })
  })
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/?lang=en&layout=embed&theme=dark')
  await page.getByRole('button', { name: 'Review dead letters' }).click()
  await page.getByRole('checkbox').first().check()
  await page.getByPlaceholder('Exact queue name').fill('normal')
  await expect(page.getByRole('checkbox', { checked: true })).toHaveCount(0)
  await page.getByPlaceholder('Exact job type').fill('fetch')
  await page.getByPlaceholder('Reviewed code').fill('bad.input')
  await page.getByLabel('Finished from (UTC, inclusive)').fill('2026-03-04T05:06:07')
  await page.getByLabel('Finished before (UTC, exclusive)').fill('2026-03-04T05:06:07')
  await page.getByLabel('Page size (1–100)').fill('2')
  await page.getByRole('button', { name: 'Preview', exact: true }).click()
  await expect(page.getByText(/The end must be after the start/)).toBeVisible()
  expect(reads.filter((path) => path.startsWith('/api/v1/jobs/dead?'))).toHaveLength(1)
  await page.getByLabel('Finished before (UTC, exclusive)').fill('2026-03-04T05:06:08')
  await page.getByRole('button', { name: 'Preview', exact: true }).click()
  await page.getByRole('button', { name: 'Select page' }).click()
  const query = reads.filter((path) => path.startsWith('/api/v1/jobs/dead?')).at(-1)
  expect(Object.fromEntries(new URL(query ?? '', page.url()).searchParams)).toEqual({
    queue: 'normal',
    job_type: 'fetch',
    error_code: 'bad.input',
    finished_from: stamp,
    finished_before: '2026-03-04T05:06:08.000Z',
    limit: '2',
  })
  const rate = page.getByRole('spinbutton', { name: /Starts/ })
  await rate.fill('101')
  const replay = page.getByRole('button', { name: 'Replay selection (2)' })
  await expect(replay).toBeDisabled()
  await rate.fill('1')
  await replay.click()
  const modal = page.getByRole('dialog')
  await expect(modal.getByText(stamp, { exact: true })).toBeVisible()
  await expect(modal.getByText('bad.input')).toBeVisible()
  await modal.getByRole('button', { name: 'Confirm: Replay selection' }).click()
  await expect(modal.getByText('Requeued: 1 · Changed: 1 · Failed: 0 · Unknown: 0')).toBeVisible()
  await expect(modal.getByText('private diagnostic')).toHaveCount(0)
  expect(writes).toEqual([
    {
      targets: [death.id, 'id-2'].map((id) => ({ id, fencing_token: death.fencing_token })),
      max_per_second: 1,
    },
  ])
  expect(page.url()).not.toContain('bad.input')
  expect(errors).toEqual([])
})

test('a federated service switch discards the selection and unsupported services never offer a fallback write', async ({
  page,
}) => {
  const { writes, errors } = await fixture(page, true)
  await page.route('**/west/api/v1/jobs/dead**', (route) =>
    route.fulfill({ status: 404, body: 'not found' }),
  )
  await page.goto('/?lang=en')
  await page.getByRole('button', { name: 'Review dead letters' }).click()
  await page.getByRole('checkbox', { name: 'Select east · id-1' }).check()
  await page.getByRole('button', { name: 'west Degraded', exact: true }).click()
  await expect(page.getByText(/does not support this operation/)).toBeVisible()
  await expect(page.getByRole('button', { name: /Replay selection/ })).toHaveCount(0)
  await page.getByRole('button', { name: 'east', exact: true }).click()
  await expect(page.getByRole('checkbox', { name: 'Select east · id-1' })).not.toBeChecked()
  expect(writes).toHaveLength(0)
  expect(errors).toEqual([])
})

test('job history switches authorities, refreshes reuse and drops stale or unsafe data', async ({
  page,
}) => {
  const { writes, errors } = await fixture(page, true)
  const calls: string[] = []
  const hidden = 'PRIVATE_STEP_CONTENT'
  const diagnostics: string[] = []
  page.on('console', (message) => {
    if (message.text().includes(hidden)) diagnostics.push('private message')
  })
  let state = 'valid'
  await page.route('**/jobs/*/steps', async (route) => {
    const request = route.request()
    const { pathname, search } = new URL(request.url())
    calls.push(pathname)
    expect(request.method()).toBe('GET')
    expect(search).toBe('')
    const job_id = pathname.split('/').at(-2)
    if (pathname.includes('/west/')) return route.fulfill({ json: { job_id, present: false, steps: [] } })
    if (job_id === 'id-2') return route.fulfill({ json: { job_id, present: true, steps: [] } })
    if (state === 'absent') return route.fulfill({ status: 404, body: hidden })
    if (state === 'denied')
      return route.fulfill({ status: 403, json: { code: 'forbidden', message: hidden } })
    if (state === 'malformed')
      return route.fulfill({
        json: {
          job_id,
          present: true,
          steps: [{ ...checkpoint, result_json: hidden, step_key: 'hidden@v1' }],
        },
      })
    return route.fulfill({ json: { job_id, present: true, steps: [checkpoint] } })
  })
  await page.goto('/?lang=en&theme=dark')
  await page.getByRole('navigation').getByText('Jobs', { exact: true }).click()
  const east = page.getByRole('region', { name: 'east' })
  const west = page.getByRole('region', { name: 'west' })
  await expect(east.getByText('fetch', { exact: true })).toHaveCount(2)
  expect(calls).toEqual([])
  const modal = page.getByRole('dialog')
  await east.getByText('fetch', { exact: true }).first().click()
  await expect(modal.getByText('Committed on attempt 9007199254740993')).toBeVisible()
  await expect(modal.getByText('Last reused on attempt 9007199254740994')).toBeVisible()
  await expect(modal.getByText('Read input')).toBeVisible()
  const reload = modal.getByRole('button', { name: 'Refresh history' })
  state = 'malformed'
  await reload.click()
  await expect(modal.getByText('invalid_response', { exact: true })).toBeVisible()
  await expect(modal.getByText('Read input')).toHaveCount(0)
  for (const [mode, text] of [
    ['denied', 'You don’t have permission to read step history.'],
    ['absent', 'This service does not provide step history.'],
    ['valid', 'Read input'],
  ] as const) {
    state = mode
    await reload.click()
    await expect(modal.getByText(text)).toBeVisible()
  }
  await page.keyboard.press('Escape')
  await west.getByText('fetch', { exact: true }).first().click()
  await expect(modal.getByText('This job is missing or has been cleaned up.')).toBeVisible()
  await expect(modal.getByText('Read input')).toHaveCount(0)
  await page.keyboard.press('Escape')
  await east.getByText('fetch', { exact: true }).last().click()
  await expect(modal.getByText('No steps committed for this job.')).toBeVisible()
  expect(calls.slice(-2)).toEqual([
    '/services/west/api/v1/jobs/id-1/steps',
    '/services/east/api/v1/jobs/id-2/steps',
  ])
  expect(await page.content()).not.toContain(hidden)
  expect(await page.content()).not.toContain('hidden@v1')
  expect([...errors, ...writes, ...diagnostics]).toEqual([])
})

test('a delayed timeline cannot follow the user to the same job ID on another service', async ({
  page,
}) => {
  const { errors, writes } = await fixture(page, true)
  let release!: () => void
  const stalled = new Promise<void>((resolve) => {
    release = resolve
  })
  await page.route('**/east/api/v1/jobs/id-1/steps', async (route) => {
    await stalled
    await route.fulfill({ json: { job_id: 'id-1', present: true, steps: [checkpoint] } })
  })
  await page.route('**/west/api/v1/jobs/id-1/steps', (route) =>
    route.fulfill({ json: { job_id: 'id-1', present: true, steps: [] } }),
  )
  await page.goto('/?lang=en')
  await page.getByRole('navigation').getByText('Jobs', { exact: true }).click()
  const open = (name: string) =>
    page.getByRole('region', { name }).getByText('fetch', { exact: true }).first().click()
  const modal = page.getByRole('dialog')
  const request = page.waitForRequest('**/east/api/v1/jobs/id-1/steps')
  try {
    await open('east')
    await request
    await page.keyboard.press('Escape')
    await open('west')
    await expect(modal.getByText('No steps committed for this job.')).toBeVisible()
  } finally {
    release()
  }
  await modal.getByRole('button', { name: 'Refresh history' }).click()
  await expect(modal.getByText('Read input')).toHaveCount(0)
  await expect(modal.getByText('No steps committed for this job.')).toBeVisible()
  expect([...errors, ...writes]).toEqual([])
})
