import { defineConfig } from 'astro/config'

export default defineConfig({
  output: 'static',
  base: process.env.JOBLOOM_SITE_BASE || '/',
  // Directory pages use /; the downloadable SVG, YAML and TXT files do not.
  trailingSlash: 'ignore',
  devToolbar: { enabled: false },
  server: { host: '127.0.0.1', port: 4321 },
})
