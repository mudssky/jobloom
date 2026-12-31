# JobLoom

[English README](./README.md) · [部署拓扑与最佳实践](./docs/best-practices.md) · [Spec v1 规范](./spec/v1/README.md)

**JobLoom** 是一套基于统一开放规范（`spec/v1`）的**轻量级多语言任务队列、批任务引擎、定时调度控制面与联邦监控 UI**。

Rust、Go、Python、TypeScript 均提供四种后端、Worker、调度器和框架无关的运维接口。独立 Go CLI 支持迁移、运维命令和本机联邦代理。开发分支的能力不等于已发布版本，阶段安排见[路线图](.fernflow/roadmaps/v0-polyglot-release/roadmap.md)。

第一次接入可在 `rust/` 执行 `cargo run --example basic`，再看 [Rust 接入说明](docs/rust.md)；Go 从[独立示例](go/README.md)和 [Go 接入与 CLI](docs/go.md) 开始。[Python 3.10+](python/README.md) 可用装饰器声明任务，[TypeScript](ts/README.md) 从 `jobloom/worker` 引入运行时，浏览器只需包根的运维客户端。同一条逻辑队列只使用一个权威后端。切换配置不会自动迁移任务；重试预算内按至少一次投递设计，外部副作用须由业务保证幂等。

- **单作业 + 批任务 + 定时调度一体化**：统一 `Run（批次）→ Job（条目）→ Attempt（尝试）` 与 `Schedule（定时任务）→ ScheduleRun（运行历史）` 模型，天然适用于音乐刮削、媒体下载、爬虫采集、定时运维巡检等全场景。
- **跨语言接入与联邦监控**：原生 Rust crate、零 CGO Go module、Python / TypeScript SDK、独立 CLI 与共享 React 监控面板。控制台按服务切换和授权，不混用不同服务的同名资源。

## 打开控制台

在 `go/` 运行 `go run ./webui/example`，或在 `rust/` 执行 `cargo run --features webui,axum --example webui`。打开终端打印的本机地址即可查看真实内存任务，按回车退出。两种示例默认只读，不需要 Node 或外部数据库。

已有队列可用 `jobloom ui` 直连已初始化的 `JOBLOOM_DSN`（只读），或用 `jobloom ui --endpoints "catalog=$CATALOG_BASE,media=$MEDIA_BASE"` 查看多个服务。已有管理后台则挂载 `/_jobloom/?layout=embed&theme=auto&lang=zh-CN`，保留宿主侧栏。详见[控制台接入](webui/README.md)和[联邦授权](docs/go.md#本地查看与联邦)。

前端是独立的 pnpm、React、Vite、TypeScript 工程，使用 Tailwind、shadcn/ui、TanStack Router 与 Query、i18next，支持中英文和自动、浅色、暗色主题。Go CLI 用 Cobra，内置同一份静态资源。控制台复用 18 项 Ops，不另建业务 WebAPI，接入 SDK 不需要引入 CLI 或前端框架。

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
- **精细化策略**：`RetryPolicy`（固定/指数退避 + jitter，且支持 handler 返回显式 `Retry-After` 覆盖）、`RateLimitPolicy`（并发上限 + 错峰 pacing）、`CachePolicy`（同 key 结果缓存）、`DatabaseNamingConfig`（`schema` / `table_prefix` 宿主库隔离）。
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
- [webui](webui/)：共享与联邦运维界面。
- [验证与发布检查](docs/verification.md)：隔离测试、本地门禁、包资源及标签规则。

## 开源协议

[MIT](./LICENSE)
