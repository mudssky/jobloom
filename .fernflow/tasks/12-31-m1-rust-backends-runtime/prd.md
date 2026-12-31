# M1: Rust SQLite/PostgreSQL/Redis 后端、Cron 调度运行时与 Axum Ops API

## Goal

在现有 `rust/` 核心骨架与 `MemoryBackend` 基础上，完成生产级 Rust 后端矩阵（`sqlite` / `postgres` / `redis` + 可选 `FallbackMemory`）、后台调度与 Worker 运行时、以及遵循 `spec/v1/openapi.yaml` 的 Axum Ops 路由。

## Scope

1. **可复用 Conformance 测试框架**：
   - 将 `rust/tests/conformance_memory.rs` 抽为通用测试函数 `run_conformance_suite(backend: Arc<dyn Backend>)`，覆盖 `spec/v1/conformance/scenarios.yaml` 全部 16 条场景（`C01`–`C16`）。
2. **SQLite 后端（`--features sqlite`）**：
   - 基于 `sqlx 0.9`（`sqlite`）实现 `SqliteBackend`，执行 `spec/v1/schema/sqlite.sql` 并支持 `DatabaseNamingConfig.table_prefix`。
   - 启用 `WAL` 与 `busy_timeout = 5000`，支持原子 `claim`、去重原地提权、Fencing Token 校验、过期租约回收与 `enqueue_in_tx` 事务内入队。
3. **PostgreSQL 后端与 Leader 选主（`--features postgres`）**：
   - 基于 `sqlx 0.9`（`postgres`）实现 `PostgresBackend` 与 `PostgresLeaderLock`（PG Advisory Lock / Lease 表）。
   - 使用 `FOR UPDATE SKIP LOCKED`、可选 `LISTEN/NOTIFY` 瞬时唤醒、`schema` + `table_prefix` 隔离与事务内入队。
4. **Redis 独立与回退后端（`--features redis`）**：
   - 按 `spec/v1/redis-model.md` 实现 5 个原子 Lua 脚本（`enqueue_dedup`、`promote_and_claim`、`complete_or_fail_fenced`、`rescue_expired_leases`、`claim_schedule_cas`）。
   - 实现 `FallbackPolicy`：默认 `FailClosed`；显式 `FallbackMemory` 时断连自动切换至 `MemoryBackend::as_redis_fallback(...)` 并支持后台探活恢复。
5. **后台运行时（Worker + Scheduler + Reconciler）**：
   - 集成 `croner` 计算 Cron 下次触发时间（支持时区）；支持 `CAS` 与 `Leader` 两种调度模式。
   - 支持并发上限、`RateLimitPolicy`（并发 + pacing 错峰）、`CachePolicy`、心跳续租、租约回收协程与优雅停机。
6. **框架无关 Ops 服务层与可选薄 Axum 胶水（`OpsService` + `http`/`tower` + `--features axum`）**：
   - 先实现完全不依赖具体 Web 框架的 `OpsService` 与标准 `http`/`tower::Service` 适配器，完整覆盖 `spec/v1/openapi.yaml`。
   - `--features axum` 仅作为约 50 行转发胶水层，默认不开启时不拉入 Axum 依赖。

## Acceptance Criteria

- [ ] `Memory` 与 `SQLite` 后端完整通过 `C01`–`C15` 一致性测试。
- [ ] `PostgreSQL` 与 `Redis` 后端实现完备，提供环境变量门控集成测试（`JOBLOOM_TEST_PG_DSN` / `JOBLOOM_TEST_REDIS_URL`），且 `C16`（`FailClosed` vs `FallbackMemory` 健康降级上报）有确定性单测覆盖。
- [ ] `RateLimitPolicy`（并发 + pacing）、`CachePolicy` 与 `croner` 调度、优雅停机均有单测通过。
- [ ] 框架无关 `OpsService` 与可选 Axum 胶水路由严格对齐 `spec/v1/openapi.yaml` 及 `spec/v1/README.md` §5 动词规范。
- [ ] `cd rust && RUSTFLAGS="-D warnings" cargo test --all-targets --features sqlite,axum` 全绿无警告。
