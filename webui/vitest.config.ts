import { defineConfig, mergeConfig } from 'vitest/config'
import config from './vite.config.ts'
export default mergeConfig(
  config,
  defineConfig({
    test: {
      environment: 'node',
      include: ['test/**/*.test.{ts,tsx}'],
      clearMocks: true,
    },
  }),
)
