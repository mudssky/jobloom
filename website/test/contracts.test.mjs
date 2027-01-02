import assert from 'node:assert/strict'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { join, relative } from 'node:path'
import test from 'node:test'
import { strFromU8, unzipSync } from 'fflate'
import { base, hosts, out, page, read, routes, stores, text } from './site-output.mjs'
import { parse as yaml } from 'yaml'

const pages = new Map()
for (const locale of ['', 'en/']) {
  for (const route of routes) pages.set(locale + route, page(locale + route))
}

test('links stay within the configured base and assets need no third-party host', () => {
  const origin = 'https://example.org'
  for (const [path, page] of pages) {
    for (const { attrs, name } of page.tags) {
      const srcset = attrs.srcset?.split(',').map(entry => entry.trim().split(/\s+/)[0]) ?? []
      for (const link of [attrs.href, attrs.src, attrs.poster, ...srcset].filter(Boolean)) {
        const destination = new URL(link, origin + base + path)
        if (destination.origin !== origin) {
          assert.equal(name, 'a', 'unexpected external resource: ' + link)
          assert.match(link, /^https:\/\/github\.com\/mudssky\/jobloom(?:\/|$)/)
          continue
        }
        assert.ok(destination.pathname.startsWith(base), path + ' escapes base: ' + link)
        const local = decodeURIComponent(destination.pathname.slice(base.length))
        const file = join(out, local)
        assert.ok(!relative(out, file).startsWith('..'))
        if (destination.pathname.endsWith('/')) {
          assert.ok(pages.has(local), 'missing route: ' + local)
          if (destination.hash) assert.ok(pages.get(local).ids.includes(destination.hash.slice(1)), link)
        } else {
          assert.ok(statSync(file).isFile(), 'missing file: ' + local)
        }
      }
    }
  }
})

test('each download supplies exactly the standalone sources shown, in both languages', () => {
  for (const host of hosts) {
    const name = 'jobloom-' + host
    const archive = unzipSync(readFileSync(join(out, 'files', name + '.zip')))
    for (const file of Object.keys(archive)) {
      assert.ok(file.startsWith(name + '/'))
      // Exclude build directories by path segment, not source names such as target.go.
      assert.doesNotMatch(file, /(?:^|\/)(?:\.|(?:node_modules|target|__pycache__)(?:\/|$))|\.(?:db|sqlite|log|pem|key)$|\\/)
    }
    const bundled = file => strFromU8(archive[name + '/' + file]).trimEnd()
    assert.equal(bundled('LICENSE'), read('../LICENSE').trimEnd())
    const start = bundled('START-HERE.md')
    const check = (path, program) => {
      const file = 'examples/' + program + { go:'/main.go', rust:'.rs', python:'.py', typescript:'.mjs' }[host]
      const code = read('../' + (host === 'typescript' ? 'ts' : host) + '/' + file).trimEnd()
      assert.equal(bundled(file), code)
      for (const locale of ['', 'en/']) {
        const current = pages.get(locale + path)
        assert.ok(current.archives.includes(base + 'files/' + name + '.zip'))
        assert.deepEqual(current.commands, pages.get(path).commands)
        assert.ok(current.snippets.includes(code), 'source mismatch: ' + locale + path)
        assert.ok(current.commands.length)
      }
    }
    for (const store of stores) {
      const path = 'examples/' + host + '/' + store + '/'
      check(path, store === 'memory' ? 'basic' : 'reading_' + store)
      const command = pages.get(path).commands.at(-1)
      assert.ok(start.includes(command))
      if (store === 'sqlite') {
        for (const lang of ['', 'en/']) assert.ok(pages.get(lang).commands.includes(command))
      }
    }
    check('guide/' + host + '/', 'publish')
    check('guide/' + host + '/', 'index_article')
  }
})

test('downloads include the current SDK sources, entrypoints and build inputs', () => {
  const inputs = {
    go: ['go.mod', 'go.sum'],
    rust: ['Cargo.toml', 'Cargo.lock'],
    python: ['pyproject.toml', 'README.md'],
    typescript: [],
  }
  for (const host of hosts) {
    const name = 'jobloom-' + host
    const root = '../' + (host === 'typescript' ? 'ts' : host)
    const archive = unzipSync(readFileSync(join(out, 'files', name + '.zip')))
    const paths = readdirSync(join(root, host === 'go' ? '.' : 'src'), { recursive: true })
      .map(file => file.replaceAll('\\', '/'))
    const expected = [...inputs[host]]
    if (host === 'typescript') {
      const pkg = JSON.parse(read(root + '/package.json'))
      delete pkg.scripts
      delete pkg.devDependencies
      assert.deepEqual(JSON.parse(strFromU8(archive[name + '/package.json'])), pkg)
      for (const file of paths.filter(file => file.endsWith('.ts'))) {
        const stem = 'dist/' + file.slice(0, -3)
        expected.push(stem + '.js', stem + '.d.ts')
      }
    } else if (host === 'go') {
      expected.push(...paths.filter(file => file.endsWith('.go') && !file.endsWith('_test.go') &&
        !file.startsWith('examples/') && !file.startsWith('internal/conformance/')))
    } else {
      const suffix = host === 'rust' ? '.rs' : '.py'
      expected.push(...paths.filter(file => file.endsWith(suffix)).map(file => 'src/' + file))
    }
    for (const file of expected) {
      const key = name + '/' + file
      assert.ok(archive[key] && readFileSync(join(root, file)).equals(archive[key]), key)
    }
  }
})

test('downloads match canonical migrations, Redis script, calendar data and embedded console', () => {
  const schema = '../spec/v1/schema'
  const sql = readdirSync(schema).filter(file => file.endsWith('.sql'))
  const calendar = '../spec/v1/timezone'
  const zones = readdirSync(calendar).filter(file => file.endsWith('.json'))
  const consoleRoot = '../rust/webui'
  const assets = readdirSync(consoleRoot, { recursive: true })
    .filter(file => statSync(join(consoleRoot, file)).isFile())
  for (const host of hosts) {
    const name = 'jobloom-' + host
    const archive = unzipSync(readFileSync(join(out, 'files', name + '.zip')))
    const contracts = { go: 'internal/contracts', python: 'src/jobloom/assets' }[host] ?? 'contracts'
    const prefix = name + '/' + contracts + '/'
    const expected = new Map(sql.map(file => [prefix + file, join(schema, file)]))
    expected.set(prefix + 'dispatch.lua', '../spec/v1/redis/dispatch.lua')
    for (const file of zones) expected.set(prefix + file, join(calendar, file))
    const ui = name + (host === 'go' ? '/webui/assets/' : '/webui/')
    if (host === 'go' || host === 'rust') {
      for (const file of assets) expected.set(ui + file.replaceAll('\\', '/'), join(consoleRoot, file))
    }
    const files = Object.keys(archive).filter(file =>
      /\.(sql|lua)$/.test(file) || (file.startsWith(prefix) && file.endsWith('.json')) || file.startsWith(ui))
    assert.deepEqual(files.sort(), [...expected.keys()].sort())
    for (const [file, source] of expected) assert.ok(readFileSync(source).equals(archive[file]), file)
  }
})

test('the HTTP guide uses the same host and long-running worker in the archive and both locales', () => {
  const archive = unzipSync(readFileSync(join(out, 'files/jobloom-typescript.zip')))
  for (const file of ['publish_server.mjs', 'index_worker.mjs']) {
    const script = 'examples/' + file
    const code = read('../ts/' + script).trimEnd()
    assert.equal(strFromU8(archive['jobloom-typescript/' + script]).trimEnd(), code)
    for (const prefix of ['', 'en/']) {
      const guide = pages.get(prefix + 'guide/http/')
      assert.ok(guide.snippets.includes(code))
      assert.ok(guide.commands.includes('node ' + script))
    }
  }
})

test('site downloads and Ops method, path and permission inventory match spec/v1', () => {
  for (const [name, file] of Object.entries({
    'openapi.yaml': 'spec/v1/openapi.yaml',
    'ops-extensions.yaml': 'spec/v1/ops-extensions.yaml',
    'loom.svg': 'webui/public/loom.svg',
    'LICENSE.txt': 'LICENSE',
    'OFL.txt': 'webui/public/OFL.txt',
  })) {
    assert.equal(read(join(out, 'files', name)), read('../' + file))
  }
  const spec = yaml(read('../spec/v1/openapi.yaml'))
  const expected = Object.entries(spec.paths).flatMap(([path, verbs]) =>
    Object.entries(verbs).flatMap(([verb, op]) => [verb.toUpperCase() + ' ' + path, op['x-permission']]),
  )
  for (const prefix of ['', 'en/']) {
    const actual = pages.get(prefix + 'guide/console/').tags
      .filter(t => t.name === 'code')
      .map(t => text(t.node))
      .filter(s => /^(?:[A-Z]+ \/api\/v1\/|ops:)/.test(s))
    assert.deepEqual(actual, expected)
  }
})

test('both READMEs and both locales give consumers the same install path, separate from ZIP commands', () => {
  const readmes = ['../README.md', '../README.zh-CN.md'].map(read)
  const nodeExample = read('../ts/examples/reading_sqlite.mjs').trimEnd()
  for (const doc of [...readmes, read('../ts/README.md')]) assert.ok(doc.includes(nodeExample))
  for (const host of hosts) {
    const command = pages.get('').installs[host]
    assert.ok(command)
    const sdk = read('../' + (host === 'typescript' ? 'ts' : host) + '/README.md')
    for (const doc of [...readmes, sdk]) assert.ok(doc.includes(command), host + ' install drift')
    for (const prefix of ['', 'en/']) {
      assert.equal(pages.get(prefix).installs[host], command)
      assert.equal(pages.get(prefix + 'guide/' + host + '/').installs[host], command)
      assert.equal(pages.get(prefix + 'examples/' + host + '/sqlite/').installs[host], command)
      for (const store of stores) {
        const path = 'examples/' + host + '/' + store + '/'
        const install = pages.get(prefix + path).installs[host]
        assert.ok(install)
        assert.equal(install, pages.get(path).installs[host])
        assert.ok(!pages.get(prefix + path).commands.includes(install))
      }
    }
  }
})
