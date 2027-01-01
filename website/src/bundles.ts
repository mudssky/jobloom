import { lstatSync, readFileSync, readdirSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { strToU8, zipSync } from 'fflate'
import { programs, program, quickstart, setup, sourceFile } from './examples'
import { expected, sdk, stores, storeNames, type Host } from './site'

/** Ship runnable examples, not a repository snapshot or the developer's build tree. */
export function bundle(host: Host) {
  const root = resolve('..', sdk[host].dir)
  const entries = new Map<string, Uint8Array>()
  function add(path: string) {
    const location = join(root, path)
    if (!lstatSync(location).isFile()) throw new Error('Expected regular SDK file: ' + path)
    entries.set(path, readFileSync(location))
  }
  function include(dir: string, allow: RegExp, take = add) {
    if (!lstatSync(join(root, dir)).isDirectory()) throw new Error('Expected SDK directory: ' + dir)
    for (const file of readdirSync(join(root, dir), { withFileTypes: true })) {
      const path = dir ? dir + '/' + file.name : file.name
      if (file.name.startsWith('.') || file.name === '__pycache__') continue
      if (file.isDirectory()) {
        if (!['node_modules', 'target', 'dist', 'tests', 'test', 'examples', 'conformance'].includes(file.name)) {
          include(path, allow, take)
        }
      } else if (file.isFile() && allow.test(path)) take(path)
    }
  }

  entries.set('LICENSE', readFileSync('../LICENSE'))
  for (const name of programs) add(sourceFile(host, name))
  const contracts = host === 'go' ? 'internal/contracts' : host === 'python' ? 'src/jobloom/assets' : 'contracts'
  include(contracts, /\.(lua|sql)$/)
  add(contracts + '/timezone-names.json')
  add(contracts + '/timezone-rules.json')
  if (host === 'python') {
    add('pyproject.toml')
    add('README.md')
    include('src/jobloom', /\.py$/)
  } else if (host === 'go') {
    add('go.mod')
    add('go.sum')
    include('', /^(?:(?:backend|cmd|internal|webui)\/.*|[^/]+)(?<!_test)\.go$/)
  } else {
    if (host === 'rust') {
      add('Cargo.toml')
      add('Cargo.lock')
      add('examples/c30.rs')
      add('examples/webui.rs')
      include('src', /\.rs$/)
    } else {
      add('examples/publish_server.mjs')
      add('examples/index_worker.mjs')
      // Preserve package self-references (jobloom/worker etc.) without implicit
      // build scripts or installing all of the SDK's optional test drivers.
      const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
      delete pkg.scripts
      delete pkg.devDependencies
      entries.set('package.json', strToU8(JSON.stringify(pkg, null, 2) + '\n'))
      // Derive the list from source to omit stale files left in dist.
      include('src', /\.ts$/, source => {
        const output = 'dist/' + source.slice(4, -3)
        add(output + '.js')
        add(output + '.d.ts')
      })
    }
  }
  if (host === 'go' || host === 'rust') {
    const assets = host === 'go' ? 'webui/assets' : 'webui'
    for (const file of ['index.html', 'loom.svg', 'jobloom-config.json', 'NOTICE.txt', 'OFL.txt', 'shadcn-LICENSE.txt']) {
      add(assets + '/' + file)
    }
    include(assets + '/assets', /\.(css|woff2|js)$/)
  }

  const lines = [
    '# JobLoom · ' + sdk[host].name, '',
    sdk[host].requires.zh + ' / ' + sdk[host].requires.en,
    '在此目录运行以下命令。选择一种后端即可，默认推荐 SQLite。',
    'Run here in a POSIX shell. Pick just one backend. Start with SQLite.', '',
    '预期输出 / Expected: `' + expected + '`', '',
    ...stores.flatMap(store => {
      const env = store === 'postgres' ? 'JOBLOOM_DEMO_PG_DSN' : store === 'redis' ? 'JOBLOOM_DEMO_REDIS_URL' : ''
      return [
        '## ' + storeNames[store], '',
        ...(env ? ['仅用独立测试库 / Set this variable for a dedicated test store only: `' + env + '`', ''] : []),
        '```sh', quickstart(host, store).command, '```', '',
      ]
    }),
    '## 文章发布后生成索引 / Index an article after publication', '',
    '依次执行，两进程共用 articles.db。检查 search-index.json。',
    'Run the two processes in order, sharing articles.db. Check search-index.json.', '',
    '```sh', ...[setup(host, 'sqlite'), program(host, 'publish').command, program(host, 'index_article').command].filter(Boolean),
    'cat search-index.json', '```', '',
  ]
  if (host === 'typescript') {
    lines.push('## HTTP · SQLite', '', '终端 1 / Terminal 1: `node examples/publish_server.mjs`', '',
      '在浏览器打开打印的地址，提交文章。 / Open the printed address and submit the article.', '',
      '终端 2 / Terminal 2: `node examples/index_worker.mjs`', '',
      '两个终端都用 Ctrl+C 停止。 / Stop both processes with Ctrl+C.', '')
  }
  entries.set('START-HERE.md', strToU8(lines.join('\n')))
  const files = Object.fromEntries([...entries].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
    .map(([path, data]) => ['jobloom-' + host + '/' + path, data]))
  return zipSync(files, { level: 6, mtime: new Date(2025, 0, 1) })
}
