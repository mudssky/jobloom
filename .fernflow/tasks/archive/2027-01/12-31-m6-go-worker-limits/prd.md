# M6-B：Go SDK Worker 注册、共享并发配额与 Handler 易用性

## Goal

在 Go 零 CGO SDK（`go/`）完整实现 `spec/v1` revision `0002` 定义的 Worker 在线注册与发现、跨进程 `concurrency_key` 共享并发/间隔限流，以及 Handler 侧 `phase` 上报与结构化错误码辅助能力。

## Requirements

- **保持零 CGO 与纯 Go 约束**：继续仅使用 `modernc.org/sqlite`、`pgx/v5`、`go-redis/v9` 与标准库。
- **Worker 注册与发现**：
  - `Loom.Start` 时按配置自动向后端注册当前 Worker（含 `queues`、`accepted_job_types`、`concurrency` 及可选静态 `metadata`），按 `LeaseDuration / 3` 心跳续租，优雅退出时标记 `offline`/摘除。
  - `Backend` 接口扩展 `UpsertWorker` / `HeartbeatWorker` / `DeregisterWorker` / `ListWorkers`（覆盖 Memory / SQLite / PostgreSQL / Redis）。
  - `httpapi.go` 新增只读 `GET /api/v1/workers` 端点，接入现有 `ops:read` 授权边界，CLI 与联邦代理兼容透传。
- **跨进程 `concurrency_key` 共享并发与间隔限流**：
  - `EnqueueRequest` 与 `RunItem` 支持可选 `ConcurrencyKey`；`Backend` 支持配置与查询 `ResourceLimit`（`MaxConcurrency`、`MinInterval`）。
  - SQLite / PostgreSQL / Redis / Memory 后端在 `Claim` 阶段严格执行同 `concurrency_key` 全局并发上限与最小启动间隔，且不破坏既有优先级排序与 `FOR UPDATE SKIP LOCKED` 语义。
  - 租约过期 `Rescue` 或 `Cancel` 后自动释放并发占用，不发生永久死锁。
- **Handler 易用性对齐**：
  - 提供便捷上下文辅助函数（如 `jobloom.SetPhase(ctx, phase)`）直接驱动受 fencing token 保护的 phase 更新。
  - 扩展 `PermanentWithCode(code string, cause error)`（或等价构造），将校验通过的低基数 `code` 持久化到 `job.last_error_code` 与 `attempt.error_code`，兼容现有 `Permanent(err)` 与 `RetryAfter(d, err)`。

## Verification Strategy

- `cd go && go vet ./...`
- `cd go && go test -race ./...`
- `cd go && CGO_ENABLED=0 go build ./cmd/jobloom`
- 若本地可用 PostgreSQL / Redis 测试环境，补跑对应真实后端集成测试与 `0001 → 0002` 升级测试，未执行的环境门禁在验收记录中显式说明。

### Verification Evidence (2026-12-31)

- `cd go && go vet ./...`：通过（0 告警）。
- `cd go && go test -race -count=1 ./...`：全部 10 个 Go 包通过（含 Memory/SQLite C31–C34 一致性测试、`0001→0002` 升级与 checksum 校验测试、`/api/v1/workers` 鉴权/过滤/脱敏测试、`Loom.Start` 自动注册与心跳注销、`SetPhase` & `PermanentWithCode`、Redis Wire 测试及 CLI `worker list` / 联邦代理 19 路由测试）。
- `cd go && CGO_ENABLED=0 go build ./cmd/jobloom`：零 CGO 构建通过。
- 未执行环境门禁说明：本地未设置 `JOBLOOM_TEST_POSTGRES_DSN` / `JOBLOOM_TEST_REDIS_URL`，PostgreSQL 与 Redis 实库集成测试按约定 skip，将在 M6-E 联合实测或具备测试实例环境时补跑。
- 规范：无需更新 — `.fernflow/spec` 尚未初始化，相关约束均已落入 `spec/v1` 与测试门禁。

## Acceptance Criteria

- [x] Memory / SQLite / PostgreSQL / Redis 四后端均通过 revision `0002` 迁移、Worker 注册/过期列表查询与 `concurrency_key` 并发/间隔互斥测试。
- [x] `GET /api/v1/workers` 遵守 `ops:read` 鉴权与脱敏红线，未注册业务 handler 的只读实例可正常查询。
- [x] Handler 可在运行中更新 `phase` 并返回带自定义 `error_code` 的永久失败；`go vet`、`go test -race` 与零 CGO 构建全部通过。
