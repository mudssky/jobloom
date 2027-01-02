import { expect, test } from '@playwright/test'

test('the first click runs a job and a second article gets a fresh, private receipt', async ({page}) => {
  await page.goto('./')
  const requests: string[] = []
  page.on('request', request => requests.push(request.method() + ' ' + request.url()))
  await page.locator('[data-launch]').click()
  await expect(page.locator('#status')).toHaveText('completed')
  await expect(page.locator('#message')).toContainText('5 秒')
  const first = await page.locator('#identity').innerText()
  expect(first).toMatch(/^job_[0-9a-f]{32}$/)
  await page.locator('#article-title').fill('Changed-title')
  await page.locator('#article-body').fill('🌲abcdefg😃h')
  await expect(page.locator('#status')).toHaveText('—')
  await page.locator('#reading button').click()
  await expect(page.locator('#message')).toHaveText('《Changed-title》约 2 秒')
  await expect(page.locator('#identity')).not.toHaveText(first)
  await expect(page.locator('#attempts')).toHaveText('1')
  for (const request of requests) {
    expect(request).toMatch(/^GET http:\/\/127\.0\.0\.1:43916\//)
    expect(request).not.toContain('Changed-title')
  }
})

test('a failed worker load is not displayed as a successful job', async ({page}) => {
  await page.route('**/_astro/run-article.*.js', route => route.abort())
  await page.goto('en/')
  await page.locator('[data-launch]').click()
  await expect(page.locator('#message')).toContainText('did not complete')
  await expect(page.locator('#status')).toHaveText('—')
  await expect(page.locator('#identity')).toHaveText('—')
})

test('keyboard, language switching, clipboard and ZIP agree on one runnable command', async ({page, context}) => {
  await context.grantPermissions(['clipboard-read','clipboard-write'])
  await page.goto('./#download')
  await page.locator('#try-go summary').press('Enter')
  await page.locator('[data-locale]').click()
  await expect(page).toHaveURL(/en\/#try-go$/)
  const sample = page.locator('#try-go')
  const copies = sample.locator('[data-copy]')
  await copies.first().click()
  await expect(copies.first()).toContainText('Copied')
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe('go get github.com/mudssky/jobloom/go/backend/sqlite@v0.6.0')
  await copies.last().click()
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe('go run ./examples/reading_sqlite')
  const download = page.waitForEvent('download')
  await sample.getByRole('link', {name:/Download Go/}).click()
  expect((await download).suggestedFilename()).toEqual('jobloom-go.zip')
})
