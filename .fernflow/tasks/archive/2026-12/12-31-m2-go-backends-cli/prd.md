# M2: Go 零 CGO SQLite/PostgreSQL/Redis 后端、Leader 选主与 jobloom CLI

## Goal

在现有 `go/` 零 CGO 核心模块、标准 `net/http` Ops API 与 CLI 骨架基础上，补齐纯 Go `SQLite` / `PostgreSQL` / `Redis`（含本地内存回退）后端、`PostgresLeaderLock`、后台 Worker/Scheduler 运行时以及完整 `jobloom` 单二进制 CLI。

## Scope

1. **可复用 Go Conformance 测试框架**：
   - 将 `go/jobloom_test.go` 抽象为 `RunBackendConformance(t, factory)`，覆盖 `spec/v1/conformance/scenarios.yaml` C01–C30（共用后端套件与专项门禁）。
2. **纯 Go 零 CGO SQLite 后端（`go/backend/sqlite`）**：
   - 基于 `modernc.org/sqlite` + `database/sql` 实现 `spec/v1/schema/sqlite.sql`，支持 `DatabaseNamingConfig.table_prefix`、WAL + `busy_timeout`、事务内入队与离线 SQL 导出。
3. **PostgreSQL 后端与 Leader 选主（`go/backend/postgres`）**：
   - 基于 `github.com/jackc/pgx/v5/pgxpool` 实现 `FOR UPDATE SKIP LOCKED`、`LISTEN/NOTIFY`、`schema` + `table_prefix` 隔离及 `PostgresLeaderLock`（PG Advisory Lock + 断连 `Lost()` 语义）。
4. **Redis 独立与回退后端（`go/backend/redis`）**：
   - 基于 `github.com/redis/go-redis/v9` 实现 `spec/v1/redis-model.md` 规定的完整原子 Lua 协议与 `FallbackPolicy`（`FailClosed` / `FallbackMemory`）。
5. **后台运行时（`Loom.Start(ctx)`）**：
   - 集成 `robfig/cron/v3` 调度、`CAS`/`Leader` 双模式、Worker 并发/心跳续租/租约回收、`RateLimit`（并发 + pacing）、`Cache` 与优雅停机。
6. **配套单二进制 CLI（`go/cmd/jobloom`）**：
   - 实现 `ui`（支持 `--dsn` 直连或 `--endpoints` 多服务联邦）、`schedule`（`list/run/pause/resume/runs`）、`run`（`list/pause/resume/cancel/rerun-failed/clone`）、`job`（`list/retry/cancel`）、`db`（`upgrade` / `upgrade-sql`），全命令支持 `--json` 输出。

## Acceptance Criteria

- [x] `CGO_ENABLED=0` 下全量编译与测试通过，严禁引入任何 CGO 依赖。
- [x] `Memory` 与 `SQLite` 后端通过全部 `C01`–`C15` 一致性测试；`PostgreSQL` 与 `Redis` 提供集成测试与 `C16` 降级单测。
- [x] `PostgresLeaderLock` 含租约失效与多实例 failover 测试。
- [x] `jobloom` CLI 全部子命令支持人类可读输出与 `--json` 机器输出并有单测覆盖。
- [x] `cd go && CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go test ./... && CGO_ENABLED=1 go test -race ./... && CGO_ENABLED=0 go build ./cmd/jobloom` 全绿。

## 评审后拆分与边界

M2-A~D 分批验证，M2 父项收口 Rust/Go 双向共享数据库与 CLI；正式静态 UI 嵌入归 M3。

### 集成证据

- [x] 实际连接独立 PostgreSQL 与 Redis，记录未执行的能力；验证版本、事务与故障行为。
- [x] 验证默认依赖和可选能力，不以 build 成功替代后端行为。
- [x] SQLite / PostgreSQL / Redis 分别验证两个方向生产与消费，受控凭据不写入仓库。

## 跨语言验收细化

C30 以独立进程做两个方向的生产、提前领取拒绝、到期后接管、结果及投影读取；选择 SQLite、PostgreSQL 和 Redis 三种真实共享存储，并检查 CLI 独立只读视图。只在测试专用命名空间注入大于 JS 安全整数范围的 token，不在 SDK 或 CLI 暴露测试命令。迁移、分发和双向矩阵在 CI 与本机有相同的可执行入口。

## 验收记录

真实集成：独立 PostgreSQL 17、Redis 8.2.9、临时 SQLite 各跑 Rust→Go 和 Go→Rust，六个方向均通过两轮 C30（重开进程、早到拒绝、Unicode/null、trace、回执、9007199254740993、续租、完成、HTTP 与独立 CLI 读取）。实际执行 Rust、Go 零 CGO、Go race 各 102 个 C01–C29 适用组合，均无跳过；原生 + 互操作共 54 份独立临时证据通过校验。Go 1.24.13 vet、mod tidy -diff、mod verify、零 CGO 静态构建与独立 consumer 验证通过。Rust 全特性 clippy、sqlite/axum -D warnings、53 文件打包复核通过；actionlint、本地 schema、资源同步、文档链接均通过。CI 工作流仅本地验证，未推送或发布。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
