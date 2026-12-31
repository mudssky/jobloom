import { defineConfig } from '@playwright/test'

const origin = 'http://127.0.0.1:43916'
const baseURL = origin + (process.env.JOBLOOM_SITE_BASE || '/').replace(/\/?$/, '/')
export default defineConfig({
  testDir: './test',
  testMatch: 'browser.spec.ts',
  use: {
    baseURL,
    browserName: 'chromium',
    launchOptions: process.env.JOBLOOM_CHROME ? {executablePath:process.env.JOBLOOM_CHROME} : {},
  },
  webServer: {
    command: 'pnpm exec astro preview --ignore-lock --host 127.0.0.1 --port 43916',
    url: baseURL,
    reuseExistingServer: false,
  },
})
