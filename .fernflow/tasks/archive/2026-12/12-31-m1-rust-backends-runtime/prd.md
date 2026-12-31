# M1: Rust SQLite/PostgreSQL/Redis 后端、Cron 调度运行时与 Axum Ops API

## Goal

在现有 `rust/` 核心骨架与 `MemoryBackend` 基础上，完成生产级 Rust 后端矩阵（`sqlite` / `postgres` / `redis` + 可选 `FallbackMemory`）、后台调度与 Worker 运行时、以及遵循 `spec/v1/openapi.yaml` 的 Axum Ops 路由。

## Scope

1. **可复用 Conformance 测试框架**：
   - 将 `rust/tests/conformance_memory.rs` 抽为通用测试函数 `run_conformance_suite(backend: Arc<dyn Backend>)`，覆盖 `spec/v1/conformance/scenarios.yaml` C01–C30（后端通用套件 + 运行时与专项门禁）。
2. **SQLite 后端（`--features sqlite`）**：
   - 基于 `sqlx 0.9`（`sqlite`）实现 `SqliteBackend`，执行 `spec/v1/schema/sqlite.sql` 并支持 `DatabaseNamingConfig.table_prefix`。
   - 启用 `WAL` 与 `busy_timeout = 5000`，支持原子 `claim`、去重原地提权、Fencing Token 校验、过期租约回收与 `enqueue_in_tx` 事务内入队。
3. **PostgreSQL 后端与 Leader 选主（`--features postgres`）**：
   - 基于 `sqlx 0.9`（`postgres`）实现 `PostgresBackend` 与 `PostgresLeaderLock`（PG Advisory Lock / Lease 表）。
   - 使用 `FOR UPDATE SKIP LOCKED`、可选 `LISTEN/NOTIFY` 瞬时唤醒、`schema` + `table_prefix` 隔离与事务内入队。
4. **Redis 独立与回退后端（`--features redis`）**：
   - 按 `spec/v1/redis-model.md` 复用版本化 Lua 调度脚本，覆盖入队、领取、终态、回收、调度 CAS、续租、批次、读投影与选主；不再按脚本文件数验收。
   - 实现 `FallbackPolicy`：默认 `FailClosed`；显式 `FallbackMemory` 仅接受确定未发往 Redis 的新独立任务，保留归属、提交结果未知和排空边界，支持后台探活恢复。
5. **后台运行时（Worker + Scheduler + Reconciler）**：
   - 集成 `croner` 计算 Cron 下次触发时间（支持时区）；支持 `CAS` 与 `Leader` 两种调度模式。
   - 支持并发上限、`RateLimitPolicy`（并发 + pacing 错峰）、`CachePolicy`、心跳续租、租约回收协程与优雅停机。
6. **框架无关 Ops 服务层与可选薄 Axum 胶水（`OpsService` + `http`/`tower` + `--features axum`）**：
   - 先实现完全不依赖具体 Web 框架的 `OpsService` 与标准 `http`/`tower::Service` 适配器，完整覆盖 `spec/v1/openapi.yaml`。
   - `--features axum` 仅作为约 50 行转发胶水层，默认不开启时不拉入 Axum 依赖。

## Acceptance Criteria

- [x] `Memory` 与 `SQLite` 后端完整通过 `C01`–`C15` 一致性测试。
- [x] `PostgreSQL` 与 `Redis` 后端实现完备，提供环境变量门控集成测试（`JOBLOOM_TEST_PG_DSN` / `JOBLOOM_TEST_REDIS_URL`），且 `C16`（`FailClosed` vs `FallbackMemory` 健康降级上报）有确定性单测覆盖。
- [x] `RateLimitPolicy`（并发 + pacing）、`CachePolicy` 与 `croner` 调度、优雅停机均有单测通过。
- [x] 框架无关 `OpsService` 与可选 Axum 胶水路由严格对齐 `spec/v1/openapi.yaml` 及 `spec/v1/README.md` §5 动词规范。
- [x] `cd rust && RUSTFLAGS="-D warnings" cargo test --all-targets --features sqlite,axum` 全绿无警告。

## 评审后拆分与边界

原 M1 作为集成门禁，先完成挂载在本里程碑中的 M0.5 契约与参考实现校准，再分运行时、SQL、Redis、Ops 验证。C01–C30 按适用性验收，环境缺失不得当作通过。

### 集成证据

- [x] 实际连接独立 PostgreSQL 与 Redis，记录未执行的能力；验证版本、事务与故障行为。
- [x] 验证默认依赖和可选能力，不以 build 成功替代后端行为。

## 验收记录

PostgreSQL 17、Redis 8 独立实例与 Memory/SQLite 全功能矩阵（--all-targets --all-features -- --include-ignored）：修正后连续三轮各 141 项成功，另起全新临时容器再跑一轮 141 成功，均无忽略。sqlite,axum（-D warnings）79 项成功。覆盖并发与事务隔离、租约、DST/错过时刻、降级、丢应答、运行时与 HTTP。真实争用暴露的 pacing 起点、PG 回收跳过临时锁已修正。fmt、全特性 clippy -D warnings、打包与示例通过；默认 cargo tree 无 HTTP/Tower/Axum/SQLx/Redis。跨语言共享存储 C30 留给 M2 集成，并非本项已执行。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
