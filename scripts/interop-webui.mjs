// Optional browser leg of check-interop.py. The read-only CLI owns the
// connection. Chromium receives only a loopback mount and public identities.
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const { chromium, expect } = createRequire(new URL('../webui/package.json', import.meta.url))('@playwright/test')
const { url, out, backend, job, delivery, run, finishes, checkpoint } = JSON.parse(readFileSync(0, 'utf8'))
assert.match(url, /^http:\/\/127\.0\.0\.1:\d+\/$/)
assert.ok(['sqlite', 'postgres', 'redis'].includes(backend))
const browser = await chromium.launch({ executablePath: process.env.JOBLOOM_CHROME || undefined })
try {
  const page = await browser.newPage({ viewport: { width: 480, height: 940 }, timezoneId: 'UTC', reducedMotion: 'reduce' })
  page.setDefaultTimeout(5000)
  const errors = []
  page.on('request', req => {
    if (req.method() !== 'GET' || !req.url().startsWith(url)) errors.push('unexpected request')
  })
  page.on('pageerror', () => errors.push('console error'))
  page.on('response', response => {
    if (response.status() >= 400) errors.push('unsuccessful read')
  })
  const modal = page.getByRole('dialog')
  const tab = name => page.getByRole('navigation').getByText(name, { exact: true }).click()
  async function capture(name) {
    if (out) await modal.screenshot({ path: join(out, `m9-${backend}-${name}.png`), animations: 'disabled' })
  }
  await page.goto(url + '?lang=zh-CN&layout=embed')
  if (checkpoint) {
    await tab('任务队列')
    const response = page.waitForResponse(r => r.url().endsWith('/jobs/' + checkpoint + '/steps'))
    await page.getByText('checkpoint', { exact: true }).click()
    const safe = await (await response).json()
    assert.equal(safe.job_id, checkpoint)
    assert.equal(safe.steps.length, 2)
    assert.ok(safe.steps.every(row => row.label === null && !('step_key' in row) && !('result_json' in row)))
    await expect(modal.getByText('提交：第 1 次尝试')).toBeVisible()
    await expect(modal.getByText('最近复用：第 2 次尝试')).toBeVisible()
    await expect(modal.getByText('提交：第 2 次尝试')).toBeVisible()
    assert.doesNotMatch(await page.content(), /parse@v1|save@v1|跨语言🌱/)
    if (out) await modal.screenshot({ path: join(out, `m10-${backend}-steps.png`), animations: 'disabled' })
  } else {
    await tab('定时调度')
    await page.getByText('digest', { exact: true }).click()
    await expect(modal.getByText(delivery, { exact: true })).toBeVisible()
    await expect(modal.getByText('已入队 · r1')).toBeVisible()
    await expect(modal.getByText('死信', { exact: true })).toBeVisible()
    await expect(modal.getByText('无派发写权限')).toBeVisible()
    const button = id => modal.getByRole('button', { name: id, exact: true })
    await expect(button(job)).toBeVisible()
    await capture('delivery')
    await button(job).click()
    for (const n of [1, 2, 3]) await expect(modal.getByText(`尝试 ${n}`, { exact: true })).toBeVisible()
    await capture('attempts')
    await page.keyboard.press('Escape')
    await tab('批次运行')
    await page.getByText('fetch', { exact: true }).click()
    await expect(modal.getByText(run, { exact: true })).toBeVisible()
    await expect(modal.getByText('第 2 代 · 已完成')).toBeVisible()
    await expect(modal.getByText('第 1 代 · 失败')).toBeVisible()
    for (const id of finishes) await expect(button(id)).toBeVisible()
    await button(finishes[1]).scrollIntoViewIfNeeded()
    await capture('finishes')
  }
  assert.deepEqual(errors, [])
} finally {
  await browser.close()
}
