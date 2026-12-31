# JobLoom

[English README](./README.md) · [官方推荐拓扑与最佳实践](./docs/best-practices.md) · [Spec v1 规范](./spec/v1/README.md)

**JobLoom** 是一套基于统一开放规范（`spec/v1`）的**轻量级多语言任务队列、批任务引擎、定时调度控制面与联邦监控 UI**。

- **零门槛起步**：5 行代码跑起纯内存模式（`Memory`），一行切到单文件持久化（`SQLite`），再一行切到多实例分布式（`PostgreSQL` `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY` + Leader 选主），或者独立使用 `Redis`（支持连接异常时显式配置自动回退到本机 `Memory`），业务代码零改动。
- **单作业 + 批任务 + 定时调度一体化**：统一 `Run（批次）→ Job（条目）→ Attempt（尝试）` 与 `Schedule（定时任务）→ ScheduleRun（运行历史）` 模型，天然适用于音乐刮削、媒体下载、爬虫采集、定时运维巡检等全场景。
- **纯语言零 CGO & 跨服务联邦监控**：纯 Rust crate、纯 Go module（零 CGO）、Python / TypeScript SDK、单二进制配套 CLI 与共享 React 监控面板，支持在一个总控台统一查看并操作多个服务的任务。

## 4 种独立后端光谱

| 后端 | 外部依赖 | 适用场景 | 关键特性 |
| --- | --- | --- | --- |
| **Memory** | 无 | 尝鲜、单测、临时脚本、Redis 降级回退 | 零配置、微秒级响应（进程重启不持久） |
| **SQLite** | 单 `.db` 文件 | 单机持久化、桌面端、轻量自托管 | 事务内入队、重启恢复、长期历史审计 |
| **PostgreSQL** | PG | 多实例分布式、高可用生产服务 | `SKIP LOCKED`、`LISTEN/NOTIFY`、CAS/Leader 选主、事务入队 |
| **Redis** | Redis | 无库微服务、高吞吐低延迟 | `ZSET`+Lua 原子抢占/租约、历史滚动保留、可选 `FallbackMemory` 自动降级 |

## 核心运维与防坑原语

- **去重与原地提权插队**：同一 `dedup_key` 在队列中未执行时重复入队，若新优先级更高则原地提权并唤醒 Worker（例如播放器切歌时立刻把该曲目的刮削任务提至最高优）。
- **Lease 续租 + Fencing Token**：Worker 持有带单调递增 `fencing_token` 的执行租约；崩溃超时由 Reconciler 回收重派；迟到的旧 Worker 回写状态时因 token 过期被安全拒绝。
- **批任务（Run）控制面**：自动汇总进度/吞吐/ETA，支持 `pause`、`resume`、`cancel`、`rerun-failed`（一键只重跑失败项，爬虫/批量刮削利器）与 `clone`。
- **定时任务一等公民**：Cron / 固定间隔、**手动立即执行（Run Now）**、启停控制、防并发重入、运行历史与 `lag` 健康指标。
- **精细化策略**：`RetryPolicy`（固定/指数退避 + jitter，且支持 handler 返回显式 `Retry-After` 覆盖）、`RateLimitPolicy`（并发上限 + 错峰 pacing）、`CachePolicy`（同 key 结果缓存）、`DatabaseNamingConfig`（`schema` / `table_prefix` 宿主库隔离）。
- **跨语言动词一致 & 零 Web 框架绑定**：Rust / Go / Python / TS 共用统一动词表（`register_job` / `enqueue` / `submit_run` / `trigger_schedule_now` / `rerun_failed` 等）；HTTP 层基于各语言标准协议（Go `net/http`、Rust 无框架 `OpsService` + `http`/`tower` 与可选薄 `axum` 胶水、Python ASGI 3.0、TS Fetch API）。

## 设计参照与边界

- **SQL 优先持久化与事务内入队**：参考 River（Go）与 Oban（Elixir）；
- **纯 Redis 原子 ZSET/Lua 队列**：参考 BullMQ 与 Asynq，并补齐显式 `FallbackMemory` 降级能力；
- **定时任务控制面（Run Now / 历史 / 防重入）**：参考 Hangfire 与 Jellyfin Scheduled Tasks；
- **批处理 `Run → Job → Attempt`（`rerun-failed` / `clone`）+ Fencing Token 防脑裂**：覆盖爬虫、批量刮削与数据管道；
- **v1 明确不做**：不做复杂 DAG 编排、不做任意脚本沙盒、不强迫常驻独立中心 Broker。

## 目录结构

```text
jobloom/
├── spec/v1/              # 跨语言唯一真源：SQLite/PG Schema、Redis 模型、OpenAPI、一致性测试集
├── rust/                 # 纯 Rust crate（含可运行的 Memory 后端与契约测试）
├── go/                   # 纯 Go 零 CGO module（含 Memory 后端、net/http Ops API 与测试）
├── cmd/jobloom/          # 轻量配套 CLI（ui / schedule / run / job / db）
├── python/               # Python 3.10+ SDK 骨架（融合 @app.task 极简入口）
├── ts/                   # TypeScript SDK 与强类型 Ops API Client 骨架
├── webui/                  # 共享可嵌入 / 多服务联邦监控 React UI 骨架
├── docs/best-practices.md  # 官方推荐部署拓扑、后端选型与常见反模式指南
└── docs/codex-handoff.md   # 分阶段实现与验收交付手册
```

## 开源协议

[MIT](./LICENSE)
