import { expect, type Locator, type Page, test } from '@playwright/test'

// Only scripts/check-webui.py starts these servers. No requests to the SDK,
// gateway, bootstrap, WebUI assets, or data sources are mocked in this suite.
function mount(key: string) {
  const url = process.env[`JOBLOOM_BROWSER_${key}`]
  if (!url || !/^http:\/\/127\.0\.0\.1:\d+\/(?:_jobloom\/)?$/.test(url))
    throw Error('Use scripts/check-webui.py')
  return url
}

function monitor(page: Page, url: string) {
  const events: { method: string; path: string; status: number }[] = []
  const problems: string[] = []
  page.on('pageerror', () => problems.push('pageerror'))
  page.on('console', (msg) => {
    if (/violates.*Content Security Policy/i.test(msg.text())) problems.push('content security policy')
  })
  page.on('request', (req) => {
    if (new URL(req.url()).origin !== new URL(url).origin) problems.push('external request')
    const token = process.env.JOBLOOM_BROWSER_CALLER
    if (token && req.url().includes(token)) problems.push('token in URL')
  })
  page.on('response', (response) =>
    events.push({
      method: response.request().method(),
      path: new URL(response.url()).pathname,
      status: response.status(),
    }),
  )
  return { events, problems }
}

for (const host of ['GO', 'AXUM']) {
  test(`${host}: embedded real Ops in a same-origin frame; language and theme remain local`, async ({
    page,
  }) => {
    const url = mount(host)
    const { events, problems } = monitor(page, url)
    const shell = new URL('/host', url).toString()
    await page.route(shell, (route) =>
      route.fulfill({
        contentType: 'text/html',
        body: `<!doctype html>
      <html lang="en"><body><aside>Host menu</aside>
      <iframe title="Ops" style="width:100%;height:780px;border:0;color-scheme:dark"
        src="${url}?layout=embed&amp;lang=zh-CN&amp;theme=auto"></iframe></body></html>`,
      }),
    )
    await page.goto(shell)
    const child = page.frameLocator('iframe')
    await expect(child.getByRole('heading', { name: '运行概览' })).toBeVisible()
    await expect(child.locator('html')).toHaveAttribute('lang', 'zh-CN')
    await expect(child.locator('html')).toHaveAttribute('data-tone', 'dark')
    await page.locator('iframe').evaluate((node) => {
      node.style.colorScheme = 'light'
    })
    await expect(child.locator('html')).toHaveAttribute('data-tone', 'light')
    await child.getByRole('navigation').getByText('定时调度').click()
    await expect(child.getByText('library.scan', { exact: true })).toBeVisible()
    await child.getByRole('button', { name: '外观与设置' }).click()
    await child.getByRole('combobox', { name: '语言', exact: true }).selectOption('en')
    await child.getByRole('button', { name: 'Done', exact: true }).click()
    await child.getByRole('button', { name: 'Run now', exact: true }).click()
    await child.getByRole('button', { name: 'Confirm: Run now' }).click()
    await expect(child.getByText('unauthorized', { exact: true })).toBeVisible()
    expect(events.filter((e) => e.method === 'POST')).toEqual([
      { method: 'POST', path: '/_jobloom/api/v1/schedules/library.scan/run', status: 401 },
    ])
    await expect(page.locator('html')).toHaveAttribute('lang', 'en')
    expect(problems).toEqual([])
  })
}

test('direct SQLite viewer reads without migrations or service credentials in the browser', async ({
  page,
}) => {
  const url = mount('DIRECT')
  const { events, problems } = monitor(page, url)
  await page.goto(url)
  await expect(page.getByText('SQLite', { exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Access: Read only' })).toBeVisible()
  await page.getByRole('navigation').getByText('Configs', { exact: true }).click()
  await expect(page.getByText('No dynamic config entries configured')).toBeVisible()
  await expect(page.getByRole('button', { name: 'New config' })).toHaveCount(0)
  expect(events.some((e) => e.path === '/api/v1/configs' && e.status === 200)).toBe(true)
  await page.getByRole('navigation').getByText('Jobs', { exact: true }).click()
  await expect(page.getByText('No records in this scope')).toBeVisible()
  expect(events.some((e) => e.path === '/api/v1/jobs' && e.status === 200)).toBe(true)
  await page.getByRole('navigation').getByText('Queue controls', { exact: true }).click()
  await expect(page.getByText('No queue control permission')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Pause claims' })).toHaveCount(0)
  await page.getByRole('navigation').getByText('Dead letters', { exact: true }).click()
  await expect(page.getByText('No standalone dead jobs in this preview')).toBeVisible()
  await expect(page.getByText('No replay permission')).toBeVisible()
  expect(events.filter((e) => e.method !== 'GET')).toHaveLength(0)
  expect(problems).toEqual([])
})

function action(root: Page | Locator, name: string) {
  return root.getByRole('button', { name, exact: true })
}

test('Cobra federation: authenticate once, then route all eleven mutations to their original authority', async ({
  page,
}) => {
  const url = mount('FEDERATED')
  const { events, problems } = monitor(page, url)
  await page.goto(url)
  const token = process.env.JOBLOOM_BROWSER_CALLER
  if (!token) throw Error('No temporary caller credential')
  await page.getByLabel(/Bearer/i).fill(token)
  await action(page, 'Connect').click()
  await expect(page.getByText('2 / 2 healthy')).toBeVisible()
  await expect(action(page, 'Access: Mixed')).toBeVisible()
  const modal = page.getByRole('dialog')
  const nav = page.getByRole('navigation')
  const go = page.getByRole('region', { name: 'go', exact: true })
  const rust = page.getByRole('region', { name: 'rust', exact: true })
  const dismiss = async () => {
    await page.keyboard.press('Escape')
    await expect(modal).toHaveCount(0)
  }
  const confirm = async (label: string, service = 'go') => {
    await expect(modal.getByText(service, { exact: true })).toBeVisible()
    await action(modal, `Confirm: ${label}`).click()
    await expect(page.getByRole('heading', { name: 'Action failed' })).toHaveCount(0)
  }
  await nav.getByText('Schedules', { exact: true }).click()
  await action(rust, 'Run now').click()
  await confirm('Run now', 'rust')
  await expect(modal.getByText(/Manual execution found.*Completed/)).toBeVisible()
  await action(modal, 'Pause schedule').click()
  await confirm('Pause schedule', 'rust')
  await expect(action(modal, 'Resume schedule')).toBeVisible()
  // Radix hides the background from assistive technology while a dialog
  // is open. Verify the two real inventories before reopening the target.
  await dismiss()
  await expect(go.getByText('Enabled')).toHaveCount(2)
  await expect(rust.getByText('Paused', { exact: true })).toBeVisible()
  await rust.getByText('library.scan', { exact: true }).click()
  await action(modal, 'Resume schedule').click()
  await confirm('Resume schedule', 'rust')
  await expect(action(modal, 'Pause schedule')).toBeVisible()
  await dismiss()

  await nav.getByText('Batch runs').click()
  await expect(action(rust, 'Pause')).toBeEnabled()
  await action(go, 'Rerun failed').click()
  await confirm('Rerun failed')
  await expect(modal.getByText('Source run')).toBeVisible()
  await action(modal, 'Pause run').click()
  await confirm('Pause run')
  await action(modal, 'Resume run').click()
  await confirm('Resume run')
  await action(modal, 'Cancel run').click()
  await confirm('Cancel run')
  await expect(modal.getByText('Cancelled', { exact: true }).first()).toBeVisible()
  await action(modal, 'Clone run').click()
  await confirm('Clone run')
  await expect(action(modal, 'Pause run')).toBeVisible()
  await dismiss()

  await nav.getByText('Jobs', { exact: true }).click()
  await go.getByText('catalog.refresh', { exact: true }).click()
  await expect(modal.getByText('No steps committed for this job.')).toBeVisible()
  await action(modal, 'Cancel job').click()
  await confirm('Cancel job')
  await expect(modal.getByText('Cancelled', { exact: true })).toBeVisible()
  await dismiss()

  await page.getByLabel('All statuses').selectOption('dead')
  const deadRows = go.getByText('media.inspect', { exact: true })
  await expect(deadRows).toHaveCount(3)
  // A Run member is still inspectable through Jobs, never a replay target.
  await page.getByPlaceholder('Exact queue name').fill('media')
  await action(page, 'Apply filters').click()
  await expect(deadRows).toHaveCount(2)
  await deadRows.first().click()
  await expect(modal.getByText('Attempt 1', { exact: true })).toBeVisible()
  await action(modal, 'Retry job').click()
  await confirm('Retry job')
  await expect(modal.getByText('Pending', { exact: true })).toBeVisible()
  await dismiss()
  await nav.getByText('Dead letters', { exact: true }).click()
  await page.getByPlaceholder('Exact queue name').fill('single')
  await action(page, 'Preview').click()
  await expect(go.getByRole('checkbox')).toHaveCount(1)
  await go.getByText('media.inspect', { exact: true }).click()
  await expect(modal.getByText('Attempt 1', { exact: true })).toBeVisible()
  await expect(action(modal, 'Retry job')).toHaveCount(0)
  await dismiss()
  await go.getByRole('checkbox').check()
  await action(page, 'Replay selection (1)').click()
  await confirm('Replay selection')
  await expect(modal.getByText('Requeued: 1 · Changed: 0 · Failed: 0 · Unknown: 0')).toBeVisible()
  await dismiss()

  const posts = events.filter((e) => e.method === 'POST')
  expect(posts.map((e) => [e.path.split('/')[2], e.path.split('/').at(-1), e.status])).toEqual([
    ['rust', 'run', 202],
    ['rust', 'pause', 200],
    ['rust', 'resume', 200],
    ['go', 'rerun-failed', 201],
    ['go', 'pause', 200],
    ['go', 'resume', 200],
    ['go', 'cancel', 200],
    ['go', 'clone', 201],
    ['go', 'cancel', 200],
    ['go', 'retry', 200],
    ['go', 'replay', 200],
  ])
  expect(events.some((e) => e.status === 401 && e.path === '/services')).toBe(true)
  expect(events.filter((e) => e.status >= 400 && e.path !== '/services')).toEqual([])
  expect(await page.evaluate(() => [localStorage.length, sessionStorage.length])).toEqual([0, 0])
  expect(problems).toEqual([])
  await page.reload()
  await expect(page.getByRole('heading', { name: 'Authentication required' })).toBeVisible()
})

test('federated config creates, edits and deletes stay on their selected authority', async ({ page }) => {
  const url = mount('FEDERATED')
  const { events, problems } = monitor(page, url)
  await page.goto(url)
  const token = process.env.JOBLOOM_BROWSER_CALLER
  if (!token) throw Error('No temporary caller credential')
  await page.getByLabel(/Bearer/i).fill(token)
  await action(page, 'Connect').click()
  await page.getByRole('navigation').getByText('Configs', { exact: true }).click()
  const modal = page.getByRole('dialog')
  for (const id of ['go', 'rust']) {
    const target = page.getByRole('region', { name: id, exact: true })
    const other = page.getByRole('region', { name: id === 'go' ? 'rust' : 'go', exact: true })
    await action(target, 'New config').click()
    await modal.getByLabel(/Local concurrency limit/).fill('2')
    await action(modal, 'Save config').click()
    await expect(target.getByText('r1', { exact: true })).toBeVisible()
    await expect(other.getByText('No dynamic config entries configured')).toBeVisible()
    await action(target, 'Edit').click()
    await modal.getByRole('tab', { name: 'JSON editor' }).click()
    const editor = modal.locator('.cm-content')
    await expect(editor).toContainText('"local_limit": 2')
    await editor.click()
    await page.keyboard.press('ControlOrMeta+a')
    await page.keyboard.insertText('{"local_limit":3}')
    await action(modal, 'Save config').click()
    await expect(target.getByText('r2', { exact: true })).toBeVisible()
    await action(target, 'Delete').click()
    await action(modal, 'Delete config').click()
    await expect(target.getByText('No dynamic config entries configured')).toBeVisible()
  }
  expect(events.filter((e) => e.method === 'POST')).toEqual(
    ['go', 'rust'].flatMap((id) =>
      ['', '', '/delete'].map((suffix) => ({
        method: 'POST',
        path: `/services/${id}/api/v1/configs${suffix}`,
        status: 200,
      })),
    ),
  )
  expect(problems).toEqual([])
})

test('real Go and Rust pause the same empty queue independently and resume only the named scope', async ({
  page,
}) => {
  const url = mount('FEDERATED')
  const { events, problems } = monitor(page, url)
  await page.goto(url)
  const token = process.env.JOBLOOM_BROWSER_CALLER
  if (!token) throw Error('No temporary caller credential')
  await page.getByLabel(/Bearer/i).fill(token)
  await action(page, 'Connect').click()
  await page.getByRole('navigation').getByText('Queue controls', { exact: true }).click()
  const modal = page.getByRole('dialog')
  const go = page.getByRole('region', { name: 'go', exact: true })
  const rust = page.getByRole('region', { name: 'rust', exact: true })
  const confirm = async (service: string, verb: 'Pause' | 'Resume', scope: string) => {
    await expect(modal.getByText(service, { exact: true })).toBeVisible()
    await expect(modal.getByText('empty.queue', { exact: true })).toBeVisible()
    await expect(modal.getByText(scope, { exact: true })).toBeVisible()
    await action(modal, `Confirm: ${verb} claims`).click()
    await expect(modal.getByText('Action acknowledged')).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(modal).toHaveCount(0)
  }
  const pause = async (region: Locator, service: string, type = '') => {
    await region.getByLabel('Queue', { exact: true }).fill('empty.queue')
    await region.getByLabel('Job type (optional)').fill(type)
    await action(region, 'Pause claims').click()
    await confirm(service, 'Pause', type || 'Entire queue')
  }
  await pause(go, 'go')
  await pause(go, 'go', 'fetch')
  await expect(go.getByText('The entire queue is also paused.')).toBeVisible()
  await expect(rust.getByText('No active queue or type pauses.')).toBeVisible()
  await pause(rust, 'rust')
  await action(go, 'Resume').first().click()
  await confirm('go', 'Resume', 'fetch')
  await expect(action(go, 'Resume')).toHaveCount(1)
  await expect(action(rust, 'Resume')).toHaveCount(1)
  for (const [id, target] of [
    ['go', go],
    ['rust', rust],
  ] as const) {
    await action(target, 'Resume').click()
    await confirm(id, 'Resume', 'Entire queue')
    await expect(target.getByText('No active queue or type pauses.')).toBeVisible()
  }
  expect(events.filter((e) => e.method === 'POST').map((e) => [e.path, e.status])).toEqual(
    ['go/pause', 'go/pause', 'rust/pause', 'go/resume', 'go/resume', 'rust/resume'].map((pair) => {
      const [id, verb] = pair.split('/')
      return [`/services/${id}/api/v1/queues/${verb}`, 200]
    }),
  )
  expect(problems).toEqual([])
})

test('real federation separates admission from failure and follows both finishes after retry', async ({
  page,
}) => {
  const url = mount('FEDERATED')
  const { events, problems } = monitor(page, url)
  await page.goto(url)
  const token = process.env.JOBLOOM_BROWSER_CALLER
  if (!token) throw Error('No temporary caller credential')
  await page.getByLabel(/Bearer/i).fill(token)
  await action(page, 'Connect').click()
  const nav = page.getByRole('navigation')
  const modal = page.getByRole('dialog')
  const go = page.getByRole('region', { name: 'go', exact: true })
  const rust = page.getByRole('region', { name: 'rust', exact: true })
  const close = async () => {
    await page.keyboard.press('Escape')
    await expect(modal).toHaveCount(0)
  }
  await nav.getByText('Schedules', { exact: true }).click()
  await expect(rust.getByText('No dispatch permission')).toBeVisible()
  await go.getByText('digest.hourly', { exact: true }).click()
  await expect(modal.getByText('Enqueued · r1')).toBeVisible()
  await expect(modal.getByText('Dead', { exact: true })).toBeVisible()
  await modal.getByRole('button', { name: /^job_/ }).click()
  await expect(modal.getByText('Committed on attempt 1')).toBeVisible()
  // The federation hop does not independently approve this host label.
  await expect(modal.getByText('Read input')).toHaveCount(0)
  await expect(modal.getByText('Attempt 1', { exact: true })).toBeVisible()
  await expect(modal.getByText('Failed', { exact: true })).toBeVisible()
  await close()
  await nav.getByText('Batch runs', { exact: true }).click()
  await go.getByText('digest.build', { exact: true }).click()
  await expect(modal.getByText('Generation 2 · Completed')).toBeVisible()
  await expect(modal.getByText('Generation 1 · Failed')).toBeVisible()
  await expect(modal.getByText('Finish job enqueued')).toHaveCount(2)
  const targets = await modal.getByRole('button', { name: /^job_/ }).allTextContents()
  expect(new Set(targets).size).toBe(2)
  await close()
  await nav.getByText('Schedules', { exact: true }).click()
  await action(go, 'Find or create').click()
  await modal.getByLabel('Schedule ID').fill('digest.daily')
  await action(modal, 'Check ID').click()
  const confirm = async (label: string) => {
    await expect(modal.getByText('go', { exact: true })).toBeVisible()
    await action(modal, `Confirm: ${label}`).click()
  }
  const declare = async (label: string, input: string) => {
    await action(modal, label).click()
    await modal.getByLabel('Queue', { exact: true }).fill('digest')
    await modal.getByLabel('Job type', { exact: true }).fill('digest.build')
    await modal.getByLabel('Approved JSON input').fill(input)
    await action(modal, 'Review schedule').click()
    await confirm(label)
  }
  await declare('Create schedule', '{"page":1}')
  await expect(modal.getByText('forbidden', { exact: true })).toBeVisible()
  await action(modal, 'Refresh records').click()
  await declare('Create schedule', '{}')
  await expect(modal.getByText('digest.daily · r1')).toBeVisible()
  await action(modal, 'Pause').click()
  await confirm('Pause')
  await expect(modal.getByText('digest.daily · r2')).toBeVisible()
  await action(modal, 'Dispatch now').click()
  await confirm('Dispatch now')
  await expect(modal.getByText('Enqueued · r2')).toBeVisible()
  await expect(modal.getByText('Pending', { exact: true })).toBeVisible()
  await action(modal, 'Retire').click()
  await confirm('Retire')
  await expect(modal.getByText('digest.daily · r3')).toBeVisible()
  await expect(modal.getByText('Enqueued · r2')).toBeVisible()
  await close()
  await action(go, 'Find or create').click()
  await modal.getByLabel('Schedule ID').fill('digest.daily')
  await action(modal, 'Check ID').click()
  await declare('Recreate schedule', '{}')
  await expect(modal.getByText('digest.daily · r4')).toBeVisible()
  await expect(modal.getByText('Enabled', { exact: true })).toBeVisible()
  await expect(modal.getByText('Enqueued · r2')).toBeVisible()
  const prefix = '/services/go/api/v1/'
  expect(events.filter((e) => e.method === 'POST').map((e) => [e.path, e.status])).toEqual(
    [
      ['declare', 403],
      ['declare', 200],
      ['set-paused', 200],
      ['dispatch', 200],
      ['unregister', 200],
      ['declare', 200],
    ].map(([op, status]) => [`${prefix}schedules/${op}`, status]),
  )
  expect(
    events.some(
      (e) => e.path.startsWith(`${prefix}jobs/`) && e.path.endsWith('/attempts') && e.status === 200,
    ),
  ).toBe(true)
  expect(problems).toEqual([])
})

test('embedded Go: in-place replay shows the original checkpoint and a later reuse without private data', async ({
  page,
}) => {
  const url = mount('GO')
  const { events, problems } = monitor(page, url)
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto(`${url}?lang=en`)
  await page.getByRole('navigation').getByText('Jobs', { exact: true }).click()
  await page.getByLabel('All statuses').selectOption('completed')
  const digest = page.getByText('digest.build', { exact: true })
  await expect(digest).toHaveCount(1)
  expect(events.filter((e) => e.path.endsWith('/steps'))).toEqual([])
  const response = page.waitForResponse((r) => r.url().endsWith('/steps'))
  await digest.click()
  const raw = await (await response).text()
  const modal = page.getByRole('dialog')
  await expect(modal.getByText('Read input')).toBeVisible()
  await expect(modal.getByText('Last reused on attempt 2')).toBeVisible()
  await expect(modal.getByText('Committed on attempt 2')).toBeVisible()
  for (const value of [
    'read-digest@v1',
    'build-digest@v1',
    'source-bundle',
    'Build digest',
    'step_key',
    'result_json',
  ]) {
    expect(raw).not.toContain(value)
    expect(await page.content()).not.toContain(value)
  }
  expect(events.filter((e) => e.method !== 'GET')).toEqual([])
  expect(problems).toEqual([])
})
