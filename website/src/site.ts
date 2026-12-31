/** Paths are site-relative even when the static build is served at a prefix. */
export const base = import.meta.env.BASE_URL.replace(/\/?$/, '/')
export const repository = 'https://github.com/mudssky/jobloom'
export const locales = ['zh', 'en'] as const
export type Locale = (typeof locales)[number]
export const language = { zh: 'zh-CN', en: 'en' }

export function home(locale: Locale) {
  return base + (locale === 'zh' ? '' : 'en/')
}

export const hosts = ['typescript', 'python', 'go', 'rust'] as const
export type Host = (typeof hosts)[number]
export const topics = [...hosts, 'storage', 'console', 'http'] as const
export type Topic = (typeof topics)[number]

export function guide(locale: Locale, name?: Topic) {
  return home(locale) + 'guide/' + (name ? name + '/' : '')
}

export const sdk = {
  python: {
    name: 'Python', dir: 'python', syntax: 'python',
    requires: { zh: 'Python 3.10+，含 venv 和 pip', en: 'Python 3.10+ with venv and pip' },
    tip: {
      zh: '用虚拟环境安装包内的 SDK 和 aiosqlite。首次安装需要联网。',
      en: 'Install the included SDK and aiosqlite in a virtual environment. The first install needs a network connection.',
    },
    integration: {
      zh: '在已有的异步请求中直接 await app.enqueue(...)，不要再启动事件循环。Worker 在独立进程中注册 @app.task。app.asgi() 只提供运维接口。',
      en: 'Await app.enqueue(...) inside the existing request loop. Register @app.task in the worker process. app.asgi() only exposes Ops.',
    },
  },
  go: {
    name: 'Go', dir: 'go', syntax: 'go',
    requires: { zh: 'Go 1.24+', en: 'Go 1.24+' },
    tip: {
      zh: '使用压缩包内的 go.mod，首次编译会下载依赖。不需要 C 编译器。',
      en: 'Use the bundled go.mod. Go downloads dependencies on the first run. No C compiler required.',
    },
    integration: {
      zh: '在服务启动时打开一次数据库。在请求里把 r.Context() 传给 loom.Enqueue。独立 Worker 用自己的 context 管理取消，退出时再关闭数据库。',
      en: 'Open the store at service startup. Pass r.Context() to loom.Enqueue from the request. Give the separate worker its own context and close the store after it drains.',
    },
  },
  rust: {
    name: 'Rust', dir: 'rust', syntax: 'rust',
    requires: { zh: '当前稳定版 Rust 和 Cargo', en: 'Current stable Rust and Cargo' },
    tip: {
      zh: '首次运行由 Cargo 下载并编译依赖。SQLite 使用随驱动编译的库，需要系统 C 工具链。',
      en: 'Cargo downloads and compiles dependencies on first use. The bundled SQLite build requires a system C toolchain.',
    },
    integration: {
      zh: '把初始化好的 JobLoom 放进宿主状态。请求中执行 enqueue(...).send().await，Worker 独立注册处理器。常驻运行时用 CancellationToken 控制关闭。',
      en: 'Keep a JobLoom instance in application state. Call enqueue(...).send().await in the request and register handlers in a separate worker. Use a CancellationToken for shutdown.',
    },
  },
  typescript: {
    name: 'TypeScript', dir: 'ts', syntax: 'typescript',
    requires: { zh: 'Node.js 22.16+，推荐 24 LTS', en: 'Node.js 22.16+ (24 LTS recommended)' },
    tip: {
      zh: '压缩包内含已编译的 TypeScript SDK。示例使用 Node.js ESM，SQLite 由 Node 内置，无需 npm install。',
      en: 'The ZIP includes the compiled TypeScript SDK. The examples use Node ESM. SQLite is built in, so no npm install is needed.',
    },
    integration: {
      zh: '服务启动时初始化一次 app。在已有 HTTP 路由里 await app.enqueue(...)。独立 Node 进程运行 Worker，不要把数据库驱动或连接串打进前端包。',
      en: 'Initialize app once on startup. Await app.enqueue(...) in an existing HTTP route. Run the worker in a separate Node process. Keep drivers and connection strings out of the browser bundle.',
    },
  },
} as const

export function topicName(locale: Locale, topic: Topic) {
  if (topic === 'http') return locale === 'zh' ? '从 HTTP 请求提交后台任务' : 'Enqueue from an HTTP request'
  if (topic === 'storage') return locale === 'zh' ? '选择后端' : 'Storage'
  if (topic === 'console') return locale === 'zh' ? '控制台与 API' : 'Console & API'
  return sdk[topic].name
}

export const stores = ['sqlite', 'memory', 'postgres', 'redis'] as const
export type Store = (typeof stores)[number]
export const storeNames = { sqlite: 'SQLite', memory: 'Memory', postgres: 'PostgreSQL', redis: 'Redis' }

export function example(locale: Locale, host: Host, store: Store = 'sqlite') {
  return home(locale) + 'examples/' + host + '/' + store + '/'
}

export function download(host: Host) {
  return base + 'files/jobloom-' + host + '.zip'
}

export const previewCommand = 'go run ./webui/example'
export const expected = 'completed | 海边散步 | 5 s'
