# M6-D：TypeScript 与 Rust SDK 对齐 Worker 注册、共享并发配额与 Handler 契约

## Goal

在 TypeScript（`ts/`）与 Rust（`rust/`）SDK 同步落地 `spec/v1` revision `0002` 全部契约，维持 JobLoom 四语言一致的动词表、存储结构与行为边界。

## Requirements

- **TypeScript SDK（`ts/`）**：
  - Memory / SQLite / PostgreSQL / Redis 后端支持 revision `0002` 迁移、`workers` 注册/心跳/摘除/查询及 `concurrency_key` 共享并发与间隔限流。
  - Fetch Ops 适配器暴露只读 `GET /api/v1/workers`。
  - Handler 上下文支持 `setPhase(phase)`、取消信号与带稳定 `code` 的 `PermanentError` / `RetryAfterError`。
- **Rust SDK（`rust/`）**：
  - 维持默认轻量化（`memory` 默认启用，`sqlite` / `postgres` / `redis` / `axum` / `webui` 保持在 feature flags 后）。
  - 四后端与 `OpsService` / `axum` 适配器对齐 revision `0002`、`GET /api/v1/workers`、`concurrency_key` 配额及 Handler `phase`/结构化错误码 API。

## Verification Strategy

- `cd ts && npm test`（或仓库既有 TS typecheck + test 命令）
- `cd rust && cargo test --all-targets`（按需补跑 feature 组合测试）

### Verification Evidence (2026-12-31)

- `cd ts && npm run build && npm test`：`tsc` 零错误，`123/123 pass, 0 fail`（覆盖 19 条 OpenAPI 路由、`/api/v1/workers` 过滤与脱敏、Memory/SQLite C31–C34、`0001→0002` 升级、`start()` 生命周期、`setPhase` 与自定义 `PermanentError`）。
- `cd rust && cargo test --all-targets`：零警告全通过（unit 2 + conformance_memory 27 + monitor 4 + reference 14 + retention 3 + runtime 16）。
- `cd rust && cargo test --features sqlite`：全通过（含 `sqlite` 32 项含 C31–C34 与 `0001→0002` 升级校验）。
- `cd rust && cargo test --features axum --test ops`：`10 passed, 0 failed`（覆盖 `/api/v1/workers` 过滤/过期投影/脱敏与 Axum 路由）。
- `cd rust && cargo test --features postgres,redis,axum --lib`（6 passed）与 `cargo check --features postgres,redis,axum --all-targets`：零警告编译通过。
- 规范：无需更新 — `.fernflow/spec` 尚未初始化，相关约束已落入 `spec/v1` 与四语言一致性测试。

## Acceptance Criteria

- [x] TypeScript SDK 与 Rust SDK 均通过 `spec/v1` revision `0002` 全部一致性测试，保持动词与错误码完全对齐。
- [x] Rust 默认 feature 仍保持轻量无额外重依赖，TS/Rust 全量类型检查与测试通过。
