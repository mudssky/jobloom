# JobLoom

[English README](./README.md) · [部署拓扑与最佳实践](./docs/best-practices.md) · [Spec v1 规范](./spec/v1/README.md)

[npm](https://www.npmjs.com/package/jobloom) · [crates.io](https://crates.io/crates/jobloom) · [Go](https://pkg.go.dev/github.com/mudssky/jobloom/go) · [CLI](https://github.com/mudssky/jobloom/releases/tag/go/v0.1.0)

JobLoom 把耗时操作移到后台。比如，发布接口先把文章交给队列并返回任务 ID，Worker 再生成搜索索引。你可以把它嵌入现有应用，也可以分开部署生产者和 Worker，不必更换 Web 框架。

同机运行可以只用一个 SQLite 文件。多实例可以共享 PostgreSQL 或独立 Redis。只想测试处理器时，用进程内的 Memory 即可。

## 在自己的项目里安装

下面四种方式**任选一种**，不需要克隆 JobLoom。每个示例只用 SQLite。前三种使用正式包；Python 暂未发布到 PyPI，使用固定提交的 GitHub 源码。命令假设已进入对应的项目目录。

**TypeScript**

```sh
npm install jobloom
```

**Rust**

```sh
cargo add jobloom --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
```

**Go**

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite@v0.1.0
```

**Python** · GitHub

```sh
python -m pip install "jobloom[sqlite] @ git+https://github.com/mudssky/jobloom.git@1a8d478010414530b27d93783ea547a065ff2728#subdirectory=python"
```

## 跑通一个 SQLite 任务

安装后，把下表对应的示例保存到**新的测试项目**中，再运行最后一列的命令。别覆盖已有的入口文件。

| SDK | 环境 | 示例文件 → 放到项目中 | 运行 |
| --- | --- | --- | --- |
| [TypeScript](ts/README.md) | Node.js 22.16+ | [`reading.mjs`](ts/examples/reading_sqlite.mjs) | `node reading.mjs` |
| [Rust](rust/README.md) | Cargo 项目、稳定版 Rust、C 工具链 | [`src/main.rs`](rust/examples/reading_sqlite.rs) | `cargo run` |
| [Go](go/README.md) | Go 1.24+，已有 go.mod，零 CGO | [`main.go`](go/examples/reading_sqlite/main.go) | `go run main.go` |
| [Python](python/README.md) | Python 3.10+、已激活虚拟环境、Git | [`reading.py`](python/examples/reading_sqlite.py) | `python reading.py` |

以 Node.js 为例，以下是完整的 `reading.mjs`。正文有 24 个字符，每秒读 5 个字符，向上取整得到 5 秒。

```js
import { JobLoom } from 'jobloom/worker'
import { SQLiteBackend } from 'jobloom/sqlite'

const backend = await SQLiteBackend.open({ path: 'reading.db', autoMigrate: true })
try {
  const app = new JobLoom({ backend })
  app.registerJob('article.reading_time', ({ payload }) => {
    const characters = Array.from(payload.body).length
    return { title: payload.title, seconds: Math.ceil(characters / 5) }
  })

  const { job } = await app.enqueue('article.reading_time', {
    title: '海边散步',
    body: '清晨的海风吹过松林，小路的尽头是一片蓝色的大海。',
  })
  await app.runOnce()

  const saved = await app.backend.getJob(job.id)
  if (saved.status !== 'completed') throw new Error('Job did not complete')
  console.log(`${saved.status} | ${saved.result.title} | ${saved.result.seconds} s`)
} finally {
  await backend.close()
}
```

四种语言都应输出 **`completed | 海边散步 | 5 s`**。程序会在当前目录初始化 `reading.db`，入队、执行一次，再按 ID 回查结果。入队成功不等于任务完成。示例假设队列为空，且没有其他消费者。

## 在控制台查看刚才的任务

[下载 CLI](https://github.com/mudssky/jobloom/releases/tag/go/v0.1.0) 并将 `jobloom` 加入 PATH，或者使用 Go 安装：

```sh
go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.1.0
```

在生成 `reading.db` 的目录执行（macOS / Linux）。打开终端打印的本机地址，在「任务队列」查看 `article.reading_time`。CLI 只读连接数据库，不会启动 Worker。按 Ctrl+C 退出。

```sh
JOBLOOM_DSN=sqlite:reading.db jobloom ui --addr 127.0.0.1:0
```

## 嵌入已有后台

已有管理后台可以挂载 `/_jobloom/?layout=embed&theme=auto&lang=zh-CN`，保留宿主侧栏。详见[控制台接入](webui/README.md)和[联邦授权](docs/go.md#本地查看与联邦)。

前端是独立的 pnpm、React、Vite、TypeScript 工程，使用 Tailwind、shadcn/ui、TanStack Router 与 Query、i18next，支持中英文和自动、浅色、暗色主题。Go CLI 用 Cobra，内置同一份静态资源。控制台复用 19 项 Ops，不另建业务 WebAPI，接入 SDK 不需要引入 CLI 或前端框架。

## 接入场景：发布文章后更新索引

下面是**仓库内**的完整 HTTP 示例，不是 npm 安装后自动生成的文件。打开 [ts/](ts/) 目录，执行：

```sh
npm ci --ignore-scripts && npm run build && node examples/publish_server.mjs
```

打开终端打印的地址提交文章，进入状态链接，确认任务为 `pending`。另开终端，在同一 `ts/` 目录执行 `node examples/index_worker.mjs`。刷新链接，核对同一 ID 变为 `completed`，再打开 `search-index.json` 查看摘要。后续提交由常驻 Worker 自动处理。两个终端分别按 Ctrl+C 退出。

示例会覆盖 `article.json` 和 `search-index.json`。生产环境中，文件写入与入队并非原子操作；重试可能重复执行。请使用事务入队或 Outbox，并按文章 ID 和版本幂等更新索引。详见[最佳实践](docs/best-practices.md)。

## 四种可选后端

| 后端 | 外部依赖 | 适用场景 | 关键特性 |
| --- | --- | --- | --- |
| **Memory** | 无 | 尝鲜、单测、临时脚本、Redis 降级回退 | 零配置、进程内执行（进程重启不持久） |
| **SQLite** | 单 `.db` 文件 | 单机持久化、桌面端、轻量自托管 | 事务内入队、重启恢复、长期历史审计 |
| **PostgreSQL** | PG | 多实例分布式、多副本服务 | `SKIP LOCKED`、`LISTEN/NOTIFY`、CAS/Leader 选主、事务入队 |
| **Redis** | Redis | 无库微服务、高吞吐低延迟 | `ZSET`+Lua 原子抢占/租约、历史滚动保留、可选 `FallbackMemory` 自动降级 |

## 核心运维与防坑原语

- **去重与原地提权插队**：同一队列中，待执行或等待重试的任务可按 `dedup_key` 原地提高优先级；不提前重试、不改写执行中的任务。
- **Lease 续租 + Fencing Token**：Worker 持有带单调递增 `fencing_token` 的执行租约；崩溃超时由 Reconciler 回收重派；迟到的旧 Worker 回写状态时因 token 过期被安全拒绝。
- **批任务（Run）控制面**：汇总各状态计数，供控制台计算进度、吞吐和预计完成时间，支持 `pause`、`resume`、`cancel`、`rerun-failed`（一键只重跑失败项，爬虫/批量刮削利器）与 `clone`。
- **定时任务一等公民**：Cron / 固定间隔、**手动立即执行（Run Now）**、启停控制、防并发重入、运行历史；可按服务时钟与下次执行时间计算延迟。
- **精细化策略**：`RetryPolicy`（固定/指数退避 + jitter，且支持 handler 返回显式 `Retry-After` 覆盖）、`RateLimitPolicy`（进程内并发与 pacing）、**跨进程 `concurrency_key` 共享并发与间隔配额**、`CachePolicy`（同 key 结果缓存）、`DatabaseNamingConfig`（`schema` / `table_prefix` 宿主库隔离）。
- **[跨语言 Worker 发现与 Handler 易用性](docs/polyglot-workers.md)**：独立多语言 Worker 自动上报在线心跳、消费队列、支持任务类型与非敏感能力元数据，支持只读 `GET /api/v1/workers`、`jobloom worker list` 与 WebUI「工作节点」视图；四语言统一提供受租约保护的 `set_phase` 进度更新与自定义低基数永久错误码。
- **跨语言动词一致 & 零 Web 框架绑定**：Rust / Go / Python / TS 共用统一动词表（`register_job` / `enqueue` / `submit_run` / `trigger_schedule_now` / `rerun_failed` 等）；宿主自行挂载 Go `net/http`、Rust `OpsService` + `http`/`tower`（可选 `axum`）、Python ASGI 3.0 或 TS Fetch 适配器。
- **按需启用[吞吐与留存策略](spec/v1/retention.md)**：多队列轮询、按块原子入队、进程内合并缓存填充、终态整组清理。默认不按 TTL 清理；删除回执后，原提交不再具备幂等保护。
- **独立的[监控扩展](spec/v1/observability.md)**：七组指标和 SSE 要求宿主单独授予 `ops:read`，不会由联邦代理自动转发；异常 Webhook 需显式开启，不保证送达。默认不导出业务载荷和链路标头。

## 设计参照与边界

- **SQL 优先持久化与事务内入队**：参考 River（Go）与 Oban（Elixir）；
- **纯 Redis 原子 ZSET/Lua 队列**：参考 BullMQ 与 Asynq，并补齐显式 `FallbackMemory` 降级能力；
- **定时任务控制面（Run Now / 历史 / 防重入）**：参考 Hangfire 与 Jellyfin Scheduled Tasks；
- **批处理 `Run → Job → Attempt`（`rerun-failed` / `clone`）+ Fencing Token 防脑裂**：覆盖爬虫、批量刮削与数据管道；
- **v1 明确不做**：不做复杂 DAG 编排、不做任意脚本沙盒、不强迫常驻独立中心 Broker。

## 目录结构

- [spec/v1](spec/v1/README.md)：跨语言契约、DDL、Lua、OpenAPI 与一致性场景。
- [rust](rust/README.md)：原生实现、可选后端、Tower 和 Axum 适配器。
- [go](go/README.md)：零 CGO 模块，导入路径 `github.com/mudssky/jobloom/go`，CLI 位于 [go/cmd/jobloom](go/cmd/jobloom/)。
- [python](python/README.md)、[ts](ts/README.md)：异步 SDK、可选存储驱动、ASGI / Fetch 接口。
- [website](website/README.md)：双语静态官网、浏览器试跑和可下载示例。
- [webui](webui/)：共享与联邦运维界面。
- [验证与发布检查](docs/verification.md)：隔离测试、本地门禁、包资源及标签规则。

## 开源协议

[MIT](./LICENSE)
