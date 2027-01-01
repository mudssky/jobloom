// Exercise exactly the copyable commands a visitor sees in a fresh extraction.
// This gate never reads a developer DSN. Network stores require test-services.sh.
import assert from 'node:assert/strict'
import { execFile, spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { promisify } from 'node:util'
import { setTimeout as delay } from 'node:timers/promises'
import { unzipSync } from 'fflate'
import { base, hosts, out, page, stores } from './site-output.mjs'

const services = process.argv.includes('--services')
if (services) {
  assert.equal(process.env.JOBLOOM_TEST_EPHEMERAL, '1', 'Use scripts/test-services.sh')
  for (const key of ['JOBLOOM_TEST_PG_DSN', 'JOBLOOM_TEST_REDIS_URL']) {
    assert.equal(new URL(process.env[key]).hostname, '127.0.0.1')
  }
}
const exec = promisify(execFile)
const server = createServer((req, res) => {
  for (const host of hosts) {
    const file = 'jobloom-' + host + '.zip'
    if (req.url === base + 'files/' + file) return res.end(readFileSync(join(out, 'files', file)))
  }
  res.writeHead(404).end()
})
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
const origin = 'http://127.0.0.1:' + server.address().port
const root = mkdtempSync(join(tmpdir(), 'jobloom-examples-'))

async function download(host, route, dir = mkdtempSync(join(root, 'guest-'))) {
  const { archives, commands } = page(route)
  assert.equal(archives.length, 1)
  assert.equal(archives[0], base + 'files/jobloom-' + host + '.zip')
  const result = await fetch(origin + archives[0])
  assert.equal(result.status, 200)
  for (const [path, bytes] of Object.entries(unzipSync(new Uint8Array(await result.arrayBuffer())))) {
    assert.ok(path.startsWith('jobloom-' + host + '/') && !path.includes('..') && !path.includes('\\'))
    const file = join(dir, path)
    mkdirSync(dirname(file), { recursive: true })
    writeFileSync(file, bytes, { flag: 'wx' })
  }
  return { cwd: join(dir, 'jobloom-' + host), commands }
}

async function run(cwd, command, store) {
  const env = {
    ...process.env,
    GOWORK: 'off',
    CGO_ENABLED: '0',
    CARGO_TARGET_DIR: process.env.CARGO_TARGET_DIR || join(root, 'target'),
  }
  for (const key of Object.keys(env)) {
    if (key.startsWith('JOBLOOM_') || ['PYTHONPATH', 'VIRTUAL_ENV', 'NODE_PATH'].includes(key)) delete env[key]
  }
  if (store === 'postgres') env.JOBLOOM_DEMO_PG_DSN = process.env.JOBLOOM_TEST_PG_DSN
  if (store === 'redis') env.JOBLOOM_DEMO_REDIS_URL = process.env.JOBLOOM_TEST_REDIS_URL
  // These are local build artifacts only, never remotely provided shell code.
  try {
    const { stdout } = await exec('/bin/sh', ['-ec', command], { cwd, env, timeout: 600_000 })
    return stdout.trim().split('\n').at(-1)
  } catch (error) {
    const diagnostic = String(error.stderr || '').replace(/\w+:\/\/\S+/g, '[redacted]').slice(-1400)
    throw new Error(`Failed: ${command}\n${diagnostic}`)
  }
}

function job(cwd, file) {
  const db = new DatabaseSync(join(cwd, file), { readOnly: true })
  try {
    const rows = db.prepare('SELECT id, status, attempts, result_json FROM jobloom_jobs').all()
    assert.equal(rows.length, 1)
    return rows[0]
  } finally { db.close() }
}

async function verify(host) {
  for (const store of services ? stores : ['memory', 'sqlite']) {
    const { cwd, commands } = await download(host, 'examples/' + host + '/' + store + '/')
    // The preceding optional hidden prompt supplies only the environment; test
    // secrets are delivered directly, never through argv, stdout or the site.
    assert.equal(await run(cwd, commands.at(-1), store), 'completed | 海边散步 | 5 s')
    if (store === 'sqlite') {
      const row = job(cwd, 'reading.db')
      assert.equal(row.status, 'completed')
      assert.deepEqual(JSON.parse(row.result_json), { title: '海边散步', seconds: 5 })
    }
    console.log(host, store, 'OK')
  }
  const { cwd, commands } = await download(host, 'guide/' + host + '/')
  if (host === 'python') await run(cwd, commands.shift())
  assert.equal(commands.length, 4)
  const [publish, worker, inspect, install] = commands
  const receipt = await run(cwd, publish)
  const pending = job(cwd, 'articles.db')
  assert.equal(receipt, 'queued: ' + pending.id)
  assert.equal(pending.status, 'pending')
  assert.equal(await run(cwd, worker), 'indexed: ' + pending.id)
  const completed = job(cwd, 'articles.db')
  assert.equal(completed.id, pending.id)
  assert.equal(completed.status, 'completed')
  assert.equal(completed.attempts, 1)
  assert.deepEqual(JSON.parse(await run(cwd, inspect)), {
    slug: 'seaside', title: '海边散步', excerpt: '清晨的海风吹过松林',
  })
  assert.equal(await run(cwd, worker), '')
  assert.equal(job(cwd, 'articles.db').attempts, 1)
  console.log(host, 'publish → pending → indexed → completed OK')
  await verifyHost(host, install)
}

async function verifyHost(host, install) {
  // A package resolving its own imports is not evidence a consumer can import it.
  const dir = dirname((await download(host, 'guide/' + host + '/')).cwd)
  const [prepare, start] = {
    typescript: ['npm init -y && cp jobloom-typescript/examples/publish.mjs .', 'node publish.mjs'],
    python: ['python3 -m venv .venv && . .venv/bin/activate && cp jobloom-python/examples/publish.py .', 'python publish.py'],
    go: ['go mod init example.org/host && cp jobloom-go/examples/publish/main.go .', 'go run .'],
    rust: ['cargo init --bin --name host --vcs none && cp jobloom-rust/examples/publish.rs src/main.rs', 'cargo run'],
  }[host]
  const result = await run(dir, [prepare, install, start].join(' &&\n'))
  assert.equal(result, 'queued: ' + job(dir, 'articles.db').id)
  console.log(host, 'external host OK')
}

async function verifyPolyglot() {
  const dir = mkdtempSync(join(root, 'polyglot-'))
  const { cwd } = await download('go', 'guide/go/', dir)
  await download('typescript', 'guide/typescript/', dir)
  const { commands } = page('guide/')
  const record = JSON.parse(await run(cwd, commands[0]))
  assert.equal(record.title, '海边散步')
  const row = job(cwd, 'articles.db')
  assert.equal(row.status, 'completed')
  assert.equal(row.attempts, 1)
  console.log('Go publisher → SQLite → TypeScript worker OK')
}

async function verifyHttp() {
  const { cwd, commands } = await download('typescript', 'guide/http/')
  const [start, worker] = commands
  assert.equal(start, 'node examples/publish_server.mjs')
  const proc = spawn(process.execPath, ['examples/publish_server.mjs'], { cwd, timeout: 30_000 })
  const exit = once(proc, 'exit')
  try {
    const [line] = await once(proc.stdout, 'data', { signal: AbortSignal.timeout(10_000) })
    const url = line.toString().trim()
    assert.match(url, /^http:\/\/127[.]0[.]0[.]1:\d+$/)
    assert.equal((await fetch(url)).status, 200)
    const payload = new URLSearchParams({ title: 'Winter', body: 'Quiet snow falls.' })
    const submit = (origin, body) => fetch(url + '/publish', { method: 'POST', headers: { origin }, body })
    assert.equal((await submit('https://example.org', payload)).status, 403)
    assert.equal((await submit(url, new URLSearchParams())).status, 400)
    const receipt = await submit(url, payload)
    assert.equal(receipt.status, 202)
    const location = receipt.headers.get('location')
    assert.match(location, /^\/jobs\/job_[a-f0-9]{32}$/)
    const status = async path => (await fetch(url + path)).json()
    assert.deepEqual(await status(location), { id: location.slice(6), status: 'pending', attempts: 0 })
    assert.equal(worker, 'node examples/index_worker.mjs')
    const consumer = spawn(process.execPath, ['examples/index_worker.mjs'], { cwd, timeout: 30_000 })
    const stopped = once(consumer, 'exit')
    try {
      // Observing the database after the write also checks the acknowledgement.
      async function completed(path) {
        for (let n = 0; n < 100; n++) {
          const row = await status(path)
          if (row.status === 'completed') {
            assert.deepEqual(row, { id: path.slice(6), status: 'completed', attempts: 1 })
            return JSON.parse(readFileSync(join(cwd, 'search-index.json'), 'utf8'))
          }
          await delay(50)
        }
        throw new Error('Timed out waiting for acknowledgement')
      }
      const index = await completed(location)
      assert.equal(index.title, 'Winter')
      assert.equal(index.excerpt, 'Quiet sno')
      const next = await submit(url, new URLSearchParams({ title: 'Spring', body: 'Birdsong.' }))
      assert.equal(next.status, 202)
      const other = next.headers.get('location')
      assert.notEqual(other, location)
      assert.equal((await completed(other)).title, 'Spring')
    } finally {
      consumer.kill('SIGINT')
      const [code] = await stopped
      assert.equal(code, 0, 'worker did not drain on SIGINT')
    }
    console.log('HTTP publish → 202 → pending → persistent worker → two completions and clean shutdown OK')
  } finally {
    proc.kill()
    await exit
  }
}

try {
  await verifyHttp()
  await verifyPolyglot()
  for (const host of hosts) await verify(host)
} finally {
  server.close()
  rmSync(root, { recursive: true, force: true })
}
