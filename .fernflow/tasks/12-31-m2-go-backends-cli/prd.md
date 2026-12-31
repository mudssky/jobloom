# M2: Go 零 CGO SQLite/PostgreSQL/Redis 后端、Leader 选主与 jobloom CLI

## Goal

在现有 `go/` 零 CGO 核心模块、标准 `net/http` Ops API 与 CLI 骨架基础上，补齐纯 Go `SQLite` / `PostgreSQL` / `Redis`（含本地内存回退）后端、`PostgresLeaderLock`、后台 Worker/Scheduler 运行时以及完整 `jobloom` 单二进制 CLI。

## Scope

1. **可复用 Go Conformance 测试框架**：
   - 将 `go/jobloom_test.go` 抽象为 `RunBackendConformance(t, factory)`，覆盖 `spec/v1/conformance/scenarios.yaml` 全部 16 条场景。
2. **纯 Go 零 CGO SQLite 后端（`go/backend/sqlite`）**：
   - 基于 `modernc.org/sqlite` + `database/sql` 实现 `spec/v1/schema/sqlite.sql`，支持 `DatabaseNamingConfig.table_prefix`、WAL + `busy_timeout`、事务内入队与离线 SQL 导出。
3. **PostgreSQL 后端与 Leader 选主（`go/backend/postgres`）**：
   - 基于 `github.com/jackc/pgx/v5/pgxpool` 实现 `FOR UPDATE SKIP LOCKED`、`LISTEN/NOTIFY`、`schema` + `table_prefix` 隔离及 `PostgresLeaderLock`（PG Advisory Lock + 断连 `Lost()` 语义）。
4. **Redis 独立与回退后端（`go/backend/redis`）**：
   - 基于 `github.com/redis/go-redis/v9` 实现 `spec/v1/redis-model.md` 规定的 5 个原子 Lua 脚本与 `FallbackPolicy`（`FailClosed` / `FallbackMemory`）。
5. **后台运行时（`Loom.Start(ctx)`）**：
   - 集成 `robfig/cron/v3` 调度、`CAS`/`Leader` 双模式、Worker 并发/心跳续租/租约回收、`RateLimit`（并发 + pacing）、`Cache` 与优雅停机。
6. **配套单二进制 CLI（`go/cmd/jobloom`）**：
   - 实现 `ui`（支持 `--dsn` 直连或 `--endpoints` 多服务联邦）、`schedule`（`list/run/pause/resume/runs`）、`run`（`list/pause/resume/cancel/rerun-failed/clone`）、`job`（`list/retry/cancel`）、`db`（`upgrade` / `upgrade-sql`），全命令支持 `--json` 输出。

## Acceptance Criteria

- [ ] `CGO_ENABLED=0` 下全量编译与测试通过，严禁引入任何 CGO 依赖。
- [ ] `Memory` 与 `SQLite` 后端通过全部 `C01`–`C15` 一致性测试；`PostgreSQL` 与 `Redis` 提供集成测试与 `C16` 降级单测。
- [ ] `PostgresLeaderLock` 含租约失效与多实例 failover 测试。
- [ ] `jobloom` CLI 全部子命令支持人类可读输出与 `--json` 机器输出并有单测覆盖。
- [ ] `cd go && CGO_ENABLED=0 go vet ./... && go test -race ./... && CGO_ENABLED=0 go build ./cmd/jobloom` 全绿。
