import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'

/** Build-time inputs only. Never map a visitor's URL directly to a checkout path. */
export const projectText = (file: string) => readFileSync(resolve('..', file), 'utf8')
export const downloads = {
  'openapi.yaml': 'spec/v1/openapi.yaml',
  'ops-extensions.yaml': 'spec/v1/ops-extensions.yaml',
  'LICENSE.txt': 'LICENSE',
  'OFL.txt': 'webui/public/OFL.txt',
  'loom.svg': 'webui/public/loom.svg',
} as const
