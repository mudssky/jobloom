import { defineConfig } from '@playwright/test'

const url = 'http://127.0.0.1:43915'
const native = process.env.JOBLOOM_BROWSER_NATIVE === '1'
export default defineConfig({
  testDir: './e2e',
  testMatch: native ? '**/native.spec.ts' : ['**/console.spec.ts', '**/dispatch.spec.ts'],
  workers: 1,
  timeout: 30000,
  use: {
    baseURL: url,
    browserName: 'chromium',
    // A CDP color override would mask the iframe host's actual CSS color-scheme.
    colorScheme: null,
    launchOptions: process.env.JOBLOOM_CHROME ? { executablePath: process.env.JOBLOOM_CHROME } : {},
    viewport: { width: 1440, height: 960 },
    locale: 'en-US',
    timezoneId: 'UTC',
  },
  webServer: native
    ? []
    : {
        command: 'pnpm exec vite preview --host 127.0.0.1 --port 43915 --strictPort',
        url,
        reuseExistingServer: false,
      },
})
