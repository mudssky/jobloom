import { expect, type Page, test } from '@playwright/test'
import {
  attempt,
  event,
  gateway,
  health,
  job,
  queue,
  run,
  schedule,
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
    if (pathname === '/services' && search === '?permissions=1') return finish({ services })
    if (!pathname.includes('/api/')) return route.continue()
    const west = pathname.startsWith('/services/west/')
    const name = west ? 'Archive' : 'Catalog'
    if (request.method() === 'POST') {
      writes.push(pathname)
      if (pathname.endsWith('/hourly/run')) {
        started = true
        return finish(event, 202)
      }
      if (pathname.endsWith('/retry-batch')) {
        const ids = request.postDataJSON().job_ids as string[]
        return finish({
          results: ids.map((id, i) =>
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
    if (pathname.endsWith('/schedules')) return finish({ schedules: [schedule] })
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
    if (pathname.endsWith('/attempts')) return finish({ attempts: [attempt] })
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
  await east.getByRole('checkbox').check()
  await page.getByRole('button', { name: 'Retry selection (2)' }).click()
  const confirm = page.getByRole('dialog')
  await expect(confirm.getByText('next-Catalog')).toBeVisible()
  const before = reads.length
  await confirm.getByRole('combobox').selectOption('zh-CN')
  await expect(confirm.getByRole('button', { name: '确认重放所选死信' })).toBeVisible()
  expect(reads).toHaveLength(before)
  await confirm.getByRole('button', { name: '确认重放所选死信' }).click()
  await expect(confirm.getByText('fencing_mismatch')).toBeVisible()
  await expect(page.getByText('private message')).toHaveCount(0)
  expect(writes).toEqual(['/services/east/api/v1/jobs/retry-batch'])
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
  await page.getByRole('option', { name: '3', exact: true }).click()
  await dialog.getByLabel('nested').fill('{"flag":false}')
  await dialog.getByRole('tab', { name: 'JSON editor' }).click()
  const editor = dialog.locator('.cm-content')
  await expect(editor).toContainText('"depth": 3')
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
