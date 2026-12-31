import { sdk, type Host, type Store } from './site'
import { projectText } from './files'

const { packages } = JSON.parse(projectText('ts/package-lock.json'))

export const programs = ['basic', 'reading_sqlite', 'reading_postgres', 'reading_redis', 'publish', 'index_article'] as const
export type Program = (typeof programs)[number]

export function sourceFile(host: Host, name: Program) {
  const stem = 'examples/' + name
  switch (host) {
    case 'typescript': return stem + '.mjs'
    case 'python': return stem + '.py'
    case 'go': return stem + '/main.go'
    case 'rust': return stem + '.rs'
  }
}

export function setup(host: Host, store: Store) {
  if (host === 'python') {
    const extra = store === 'memory' ? '.' : `'.[${store}]'`
    return 'python3 -m venv .venv &&\n.venv/bin/python -m pip install ' + extra
  }
  if (host === 'typescript') {
    const driver = store === 'postgres' ? 'pg' : store === 'redis' ? '@redis/client' : null
    if (driver) return `npm install --ignore-scripts --no-save ${driver}@${packages['node_modules/' + driver].version}`
  }
  return ''
}

export function program(host: Host, name: Program, store: Store = 'sqlite') {
  const file = sourceFile(host, name)
  const features = store === 'memory' ? '' : ' --features ' + store
  const command = {
    python: '.venv/bin/python ' + file,
    typescript: 'node ' + file,
    go: 'go run ./examples/' + name,
    rust: 'cargo run --locked' + features + ' --example ' + name,
  }[host]
  return { file, path: sdk[host].dir + '/' + file, command }
}

export function quickstart(host: Host, store: Store = 'sqlite') {
  const sample = program(host, store === 'memory' ? 'basic' : `reading_${store}`, store)
  return { ...sample, command: [setup(host, store), sample.command].filter(Boolean).join(' &&\n') }
}
