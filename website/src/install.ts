import type { Host, Locale, Store } from './site'

const pythonRevision = '8fadd832c84e604759e10292212b689aa6a68ecf'

/** Commands for a consumer project, not for the SDK checkout or the ZIP. */
export function install(host: Host, store: Store = 'sqlite') {
  switch (host) {
    case 'typescript': {
      const peer = store === 'postgres' ? ' pg@^8.23.1' : store === 'redis' ? ' @redis/client@^5.12.5' : ''
      return 'npm install jobloom@0.8.0' + peer
    }
    case 'rust': {
      const feature = store === 'memory' ? '' : ' --features ' + store
      return 'cargo add jobloom@0.8.0' + feature + ' && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json'
    }
    case 'go': {
      const backend = store === 'memory' ? '' : '/backend/' + store
      return 'go get github.com/mudssky/jobloom/go' + backend + '@v0.8.0'
    }
    case 'python': {
      const extra = store === 'memory' ? '' : '[' + store + ']'
      return `python -m pip install "jobloom${extra} @ git+https://github.com/mudssky/jobloom.git@${pythonRevision}#subdirectory=python"`
    }
  }
}

export function installLabel(host: Host, locale: Locale) {
  const zh = locale === 'zh'
  return {
    typescript: zh ? 'npm · 在项目目录执行' : 'npm · in your project',
    python: zh ? 'GitHub · 已激活虚拟环境，需 Git' : 'GitHub · active virtual environment and Git',
    go: zh ? 'Go · 在 go.mod 同级目录执行' : 'Go · next to go.mod',
    rust: zh ? 'crates.io · 在 Cargo 项目中执行' : 'crates.io · in your Cargo project',
  }[host]
}

/** Where the complete standalone example belongs in a new host project. */
export const entry = {
  typescript: { file: 'reading.mjs', command: 'node reading.mjs' },
  python: { file: 'reading.py', command: 'python reading.py' },
  go: { file: 'main.go', command: 'go run main.go' },
  rust: { file: 'src/main.rs', command: 'cargo run' },
}
