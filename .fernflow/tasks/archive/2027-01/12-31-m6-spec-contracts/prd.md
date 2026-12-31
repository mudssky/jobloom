# M6-A：Worker 注册发现、共享并发配额与 Handler 契约（spec/v1 rev 0002）

## Goal

在保持 `spec/v1` 向后兼容的前提下，先于 SDK 实现冻结以下三项能力的跨语言唯一真源契约（`spec/v1/`），并同步打包到四语言 contracts/assets 目录：

1. **Worker 在线注册与能力发现**：支持独立多语言 Worker 进程上报在线状态、消费队列、注册的 `job_type` 与非敏感能力元数据，供宿主应用与只读 Ops API 发现。
2. **跨进程共享并发与间隔限流（`concurrency_key`）**：在后端存储层提供按资源键的全局并发上限与最小启动间隔控制，补齐 v1 单进程 `RateLimitPolicy` 的跨实例缺口。
3. **跨语言 Handler 易用性契约**：统一四语言 Handler 上报 `phase` 进度与返回结构化错误码（如带自定义业务 `error_code` 的 `Permanent` 失败与显式 `RetryAfter`）的语义。

## Requirements

- **加性存储迁移（revision `0002`）**：
  - 不修改已发布的 `0001` SQL 文件；新增 `0002` 迁移（SQLite 与 PostgreSQL）并遵守 `DatabaseNamingConfig`（`schema` / `table_prefix`、63 字节标识符校验、allowlist 逻辑表名）。
  - `jobloom_workers` 表：`worker_id`、`service_name`、`queues_json`、`job_types_json`、`concurrency`、`metadata_json`（仅允许非敏感能力描述，严禁凭据）、`started_at`、`last_heartbeat_at`、`expires_at`、`status`（`online` / `draining` / `offline`）。
  - `jobloom_jobs` 增量可空列：`concurrency_key TEXT`（与 `dedup_key` 独立）及必要索引；新增共享配额表 `jobloom_resource_limits`（`resource_key`、`max_concurrency`、`min_interval_ms`、`next_allowed_at`、`updated_at`）。
  - 明确 Redis keyspace 兼容扩展（在 `spec/v1/redis-model.md` 与 Lua 脚本中声明版本化键布局）。
- **只读 Ops API 扩展（`spec/v1/openapi.yaml`）**：
  - 新增只读端点 `GET /api/v1/workers`（支持按 `status` / `queue` / `job_type` 筛选，默认只读 `ops:read`，不要求宿主注册业务 handler）。
  - 响应中严格不透出 payload、DSN、凭据或原始错误栈。
- **跨进程限流语义**：
  - 显式声明原子锁序（PostgreSQL 按 `ResourceLimit → Run → Job → Attempt` 一致加锁，避免死锁；SQLite 在短写事务内完成检查与更新）。
  - 未配置 `concurrency_key` 的 Job 零额外开销，100% 沿用现有路径。
  - Job 被 `complete` / `fail` / `retry` / `cancel` / `rescue` 释放时，并发计数在数据库侧正确反映（优先按实时 `running` 行或受租约保护的计数，杜绝僵尸占槽）。
- **Handler 契约（`spec/v1/README.md` / `spec/v1/sdk.md`）**：
  - 明确 Handler 在执行期内更新 `phase` 的节流与租约约束（复用受 fencing token 保护的 heartbeat/phase 写入）。
  - 明确自定义稳定 `error_code`（ASCII 低基数机器码，如 `auth_required`）的校验规则与持久写入 `last_error_code` / `attempt.error_code` 的行为。
- **一致性夹具与资产同步**：
  - 在 `spec/v1/conformance/scenarios.yaml` 增补 Worker 注册/过期摘除、共享 `concurrency_key` 并发互斥与间隔控制、自定义 `error_code` 与 `phase` 更新场景。
  - 运行并校验 `scripts/sync-contracts.py`（或等价校验脚本），同步到 `rust/contracts/`、`go/internal/contracts/`、`python/src/jobloom/assets/`、`ts/contracts/`。

## Verification Strategy

- 运行 `spec/v1` 既有契约校验脚本（`scripts/check-*.py`、`scripts/sync-contracts.py`）确认 SQL 校验和、OpenAPI Schema、Redis 脚本与四语言副本一致。
- 核对不包含任何内部主机名、绝对路径或敏感凭据（开源 MIT 合规）。

### Verification Evidence (2026-12-31)

- `python3 scripts/sync-contracts.py --check`：通过（`0001` 校验和不变，`0002` 与 `dispatch.lua` 四语言副本字节一致）。
- `python3 scripts/check-schema.py`：5/5 通过（验证 `0001` 与 `0001+0002` SQLite/PostgreSQL 列结构一致及 `concurrency_key`/`workers`/`resource_limits` 约束）。
- `uv run --with pyyaml --with jsonschema python scripts/check-extensions.py`：通过（Optional Ops 与新增 `/api/v1/workers` 无重叠）。
- `uv run --with pyyaml python scripts/check-conformance.py`：通过（34 项向量 `C01`–`C34` 全部有效）。
- `spec/v1/openapi.yaml` 解析检查：通过（19 个核心 Ops 端点含 `GET /api/v1/workers`）。
- `spec/v1/redis/dispatch.lua` Lua 5.1 语法编译检查：通过（真实 Redis 行为验证将在 M6-B/C/D 及 M6-E 联合执行）。

## Acceptance Criteria

- [x] `spec/v1` 新增 revision `0002` SQLite/PostgreSQL 加性迁移与校验，且 revision `0001` 字节未变动。
- [x] `spec/v1/openapi.yaml`、`spec/v1/redis-model.md`、`spec/v1/README.md` 与 `spec/v1/conformance/scenarios.yaml` 完整覆盖 Worker 发现、共享 `concurrency_key` 限流与 Handler `phase`/结构化错误码契约。
- [x] 四语言 contracts/assets 目录完成同步，所有契约检查脚本通过。
