# JobLoom

[English README](./README.md) · [跨语言 Worker 指南](./docs/polyglot-workers.md) · [部署拓扑与最佳实践](./docs/best-practices.md) · [Spec v1 规范](./spec/v1/README.md)

[npm](https://www.npmjs.com/package/jobloom) · [crates.io](https://crates.io/crates/jobloom) · [Go](https://pkg.go.dev/github.com/mudssky/jobloom/go) · [Releases](https://github.com/mudssky/jobloom/releases)

**零额外中间件。共享一张现有数据库。一套协议驱动 Rust / Go / Python / TypeScript 四语言多进程协同。**

JobLoom 是一个 MIT 开源的嵌入式多语言任务队列、批处理（`Run`）、定时调度与轻量动态配置框架。直接复用你已有的 **PostgreSQL**、**SQLite** 或独立 **Redis**（单测用 **Memory**），就能让不同语言的进程共享同一条持久化队列——比如 **Go 控制面 + Python 爬虫/AI Worker + TypeScript 服务**——无需额外部署 RabbitMQ、Kafka、Temporal 或独立配置中心。

> **升级到 0.9.0**：可选 Monitor 新增[两个调度扫描指标](./docs/best-practices.md#先区分采集故障和调度落后)。若采集器只允许旧七组指标，请先更新白名单。
> 可用[启动通知](./spec/v1/sdk.md#managed-startup-notification)控制何时接收请求。[回调版本不匹配时启动直接失败](./docs/best-practices.md#回调版本与启动检查)。
> 沿用 0.6.0 的 SQL `0006` 或 Redis `0004`，无需新增迁移。从更早的存储版本升级时，
> 请[先排空、备份，再升级整个命名空间](./docs/best-practices.md#6-启用队列治理与回滚)，不要混跑新旧进程。
> 切换前按[可移植 Cron 规则](./docs/best-practices.md#选择可移植的时间表达式)核对已有计划。

## 为什么选择 JobLoom？

很多框架放在商业版 Pro 或需要外挂多套中间件才能获得的能力，在 JobLoom 中以 MIT 开源开箱即用：

- **跨语言多进程协同**：四种 SDK 遵循同一份 `spec/v1`。PostgreSQL 上 Go、Rust 和 TypeScript 可显式开启 `LISTEN`，Python 可写连接默认开启。四端都发送提交后的唤醒提示，也都保留轮询。
- **Worker 自动发现**：在 Workers 视图查看在线状态、队列、任务类型和并发槽位，不暴露 Worker 原始元数据。
- **全局 `global_limit` + 单节点 `local_limit` 并发双上限热控**：无需重启容器，通过 SDK 或已授权的 Ops WebUI 在线热调集群总并发上限、单进程并发槽位上限、`draining` 优雅停接新活与轮询间隔（严格上限语义：在线容器不足上限时正常接活，不越权启停容器）。
- **队列治理与共享限流**：暂停整条队列或其中一个类型，不打断在途任务。按 `concurrency_key` 限制并发与启动间隔，收到 429 后可显式延长共享冷却。同一受限资源的稳定积压[不会永久挡住后面的任务](./docs/polyglot-workers.md#2-cross-process-shared-concurrency-and-pacing-concurrency_key)。
- **[定时入队与批次收尾](./docs/best-practices.md#7-从本地回调切换到定时入队)**：调度器不必注册本地回调，可将任务投递给另一种语言的 Worker。派发回执与执行状态分开查看。批次每次进入符合条件的终态，可独立入队一个收尾任务。
- **多队列领取**：一个 Worker 可选严格优先、轮转或加权策略。每次领取仍受暂停、类型和资源配额约束。
- **[跨语言断点续跑](./docs/best-practices.md#同一任务内的步骤存档)**：在同一 Job 内按版本键保存小型 JSON 结果。另一种语言接管后可跳过已提交的计算。控制台只展示提交和复用记录，不展示步骤键或结果。
- **超时与恢复**：单次执行超时和最晚开始时间分别设置。独立死信先预览，按原令牌限速重放。外部副作用仍需宿主保证幂等。
- **轻量 DB 驱动动态配置 + Schema 注册校验**：内置 `global < service < queue < worker` 四层继承（RFC 7396 合并），支持非敏感业务默认配置热重载；写入时框架强制拦截疑似 `password` / `secret` / `cookie` / `token` / `api_key` 等凭据键，并按已注册 JSON Schema 自动校验 + 驱动 WebUI 自动渲染表单。
- **按存储后端区分的合理默认频率**：PostgreSQL 开启 `LISTEN/NOTIFY` 时兜底轮询自动放宽至 `2s`；SQLite 采用同进程提交即唤醒 + `750ms` 温和兜底轮询避免写锁竞争；用户显式传参始终优先。
- **批任务 `Run` 控制面与差异化留存清理**：支持暂停/恢复/取消批次、一键 `rerun_failed` 只重跑失败项、`clone` 复制；按需开启的分级留存清理允许给成功任务与死信报错设置不同保留窗口（如成功保留 1 天、报错死信保留 7 天便于排查），防止大业务表无限膨胀。
- **内嵌与联邦 Ops WebUI**：内置中英文控制台，可通过 `jobloom ui` 启动或嵌入宿主。读取、控制、重放、维护和派发分别授权。

## 诚实清晰的同类框架对比

| 框架 | 支持语言 | 额外中间件 | 跨进程全局并发与热调 | 内置动态配置 & Schema 表单 | 核心甜点区 |
| --- | --- | --- | --- | --- | --- |
| **JobLoom（MIT）** | **Rust / Go / Python / TS** | **无**（SQLite / PG / Redis） | **开源内置**（`global_limit`、`local_limit`、`concurrency_key`、`draining`） | **开源内置**（DB 驱动 + 防凭据泄露 + 自动表单） | 混合技术栈协同、多源爬虫调度、AI/媒体流水线、日均几十万级异步任务与自托管平台 |
| River / River Pro | 仅 Go | PostgreSQL | 商业版 Pro 提供全局/分区并发 | 无 | 纯 Go + PG 服务 |
| Oban / Oban Pro | 仅 Elixir | PostgreSQL | 商业版 Pro `DynamicQueues` + Smart Engine | 仅队列运行参数 | Elixir / Phoenix 生态 |
| Asynq | 仅 Go | Redis | 单进程并发，跨节点配额需手写 | 无 | 纯 Go + Redis 轻量队列 |
| Celery / Dramatiq | 仅 Python | Broker + Backend | 依赖外部 Broker 手动控制 | 无 | 纯 Python 异步任务集群 |
| Temporal | 多语言 | 独立 Temporal 集群 + DB | 任务队列限流 | 集群级配置 | 金融账务等超长周期、确定性事件重放工作流 |

**适用边界声明**：JobLoom v1 专注做**轻量高可靠的任务队列、批处理、定时调度与运行态热控**，刻意不做 Temporal 式的重型确定性事件重放引擎。任务提供重试预算内的至少一次投递（At-Least-Once）与单调递增 `fencing_token` 防脑裂，建议业务处理器保持外部副作用幂等。

## 跨语言实战：Go 控制面 + Python 外部 Worker

Go 控制面先设置 `default` 队列的并发上限，再入队。Python Worker 监听同一个 PostgreSQL 命名空间。`global_limit` 写在 `global/default` 时限制整个命名空间，写在 `queue/<名称>` 时只限制该队列；两者同时生效。

两端都需要 SQL `0006`。下方安装命令用于 SQLite 入门。

```text
Go 控制面 ── 写配置、入队 ──► PostgreSQL ◄── 领取任务、心跳 ── Python Worker
                                  └──── 提交后 NOTIFY ─────► Worker
```

**Go 控制面**（使用 `github.com/mudssky/jobloom/go` 及其 `backend/postgres` 包）

```go
func submit(ctx context.Context, dsn string) error {
    db, err := postgres.Open(ctx, postgres.Config{DSN: dsn, EnableListenNotify: true})
    if err != nil {
        return err
    }
    defer db.Close()
    loom := jobloom.New(jobloom.WithBackend(db))
    _, err = loom.UpsertConfig(ctx, jobloom.UpsertConfigRequest{
        ScopeType: jobloom.ConfigScopeQueue,
        ScopeID:   "default",
        Namespace: jobloom.ConfigNamespaceRuntime,
        Config:    json.RawMessage(`{"global_limit": 4, "local_limit": 2}`),
    })
    if err != nil {
        return err
    }
    _, err = loom.Enqueue(ctx, "crawl.feed", map[string]any{"source_id": "news"},
        jobloom.WithConcurrencyKey("site:news"))
    return err
}
```

**Python Worker（同一个 PostgreSQL 命名空间）**

```python
from jobloom import JobLoom, set_phase
from jobloom.postgres import PostgresBackend

async def work(dsn):
    async with await PostgresBackend.open(dsn) as backend:
        app = JobLoom(backend, service_name="crawler-worker", concurrency=2)

        @app.task("crawl.feed")
        async def crawl(job):
            await set_phase("fetching")
            return {"source_id": job.payload_json["source_id"]}

        app.on_config_change("runtime", lambda cfg: print("runtime revision:", cfg.revision))
        await app.start()
```

## 在自己的项目里安装

下面四种 SDK **任选一种**，无需克隆仓库。

**TypeScript**

```sh
npm install jobloom@0.9.0
```

**Rust**

```sh
cargo add jobloom@0.9.0 --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
```

**Go**（纯 Go，零 CGO）

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite@v0.9.0
```

**Python**

```sh
python -m pip install "jobloom[sqlite] @ git+https://github.com/mudssky/jobloom.git@e98d06a485414d32da704bb867dfe45fc5144a84#subdirectory=python"
```

## 一分钟跑通 SQLite 任务

| SDK | 环境要求 | 示例文件 | 运行 |
| --- | --- | --- | --- |
| [TypeScript](ts/README.md) | Node.js 22.16+ | [`reading_sqlite.mjs`](ts/examples/reading_sqlite.mjs) | `node reading.mjs` |
| [Rust](rust/README.md) | 稳定版 Rust / Cargo | [`reading_sqlite.rs`](rust/examples/reading_sqlite.rs) | `cargo run` |
| [Go](go/README.md) | Go 1.24+，零 CGO | [`reading_sqlite/main.go`](go/examples/reading_sqlite/main.go) | `go run main.go` |
| [Python](python/README.md) | Python 3.10+，venv | [`reading_sqlite.py`](python/examples/reading_sqlite.py) | `python reading.py` |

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

## 在控制台查看与热调配置

从 [Releases](https://github.com/mudssky/jobloom/releases) 下载或用 Go 安装独立 CLI：

```sh
go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.9.0
JOBLOOM_DSN=sqlite:reading.db jobloom ui --addr 127.0.0.1:0
```

也可以将同一份 [WebUI](webui/README.md) 直接嵌入宿主后台（`/_jobloom/?layout=embed&theme=auto&lang=zh-CN`）。CLI 直连查看器只读，宿主默认挂载也**只读**（`ops:read`）。队列控制与配置编辑（`ops:control`）、死信重放（`ops:replay`）、单次限量作废过期任务（`ops:maintenance`）和定时派发（`ops:dispatch`）分别授权，均不允许物理删除。派发还需宿主批准具体动作与目标。

## 四种存储后端与默认运行频率

| 后端 | 外部依赖 | 适用场景 | 默认轮询 / 调度间隔 | 唤醒机制 |
| --- | --- | --- | --- | --- |
| **Memory** | 无 | 单测、尝鲜、Redis 降级回退 | `250ms` / `1s` | 进程内内存 |
| **SQLite** | 单 `.db` 文件 | 单机持久化、桌面端、轻量自托管 | `750ms` / `2s` | 同进程提交即唤醒 + 温和兜底轮询 |
| **PostgreSQL** | PostgreSQL | 多实例分布式、跨语言协同集群 | `2s`（无 NOTIFY 时 `1s`）/ `2s` | 跨语言 `LISTEN/NOTIFY` + 兜底轮询 |
| **Redis** | 独立 Redis 7+ | 低延迟队列 | `500ms` / `2s` | 原子 Lua；治理前缀必须 `FailClosed`，可丢弃任务的本机回退另用独立前缀 |

## 延伸文档

- [Spec v1 规范](./spec/v1/README.md) — 领域模型、Fencing Token、增量迁移（`0001`–`0006`）、动态配置与多语言动词表
- [跨语言 Worker 与共享限流](./docs/polyglot-workers.md) — Worker 自动发现、`concurrency_key`、`set_phase` 与自定义永久错误码
- [吞吐优化与差异化留存清理](./spec/v1/retention.md) — 按类分窗口清理、多队列领取策略、按块原子入队与缓存合并
- [监控扩展](./spec/v1/observability.md) — Prometheus 指标、SSE 事件流与异常 Webhook
- [部署拓扑与最佳实践](./docs/best-practices.md) — 单机 / 分布式 / 联邦部署建议
