# M6-C：Python SDK Worker 注册、共享并发配额、Handler 上下文与打包验证

## Goal

在 Python SDK（`python/`）完整实现 `spec/v1` revision `0002` 定义的 Worker 注册发现与跨进程 `concurrency_key` 限流，并重点打磨面向独立 Worker 进程的 Handler 上下文体验与标准打包安装流程。

## Requirements

- **Worker 注册与发现**：
  - 运行时启动时自动注册 Worker 在线记录（携带 `queues`、`job_types`、`concurrency` 及可选静态 `metadata`），后台续租并在退出时优雅注销。
  - SQLite / PostgreSQL / Redis / Memory 四后端实现 Worker 注册表操作与 `0001 → 0002` 加性迁移。
  - ASGI 3.0 Ops 适配器新增只读 `GET /api/v1/workers`。
- **跨进程 `concurrency_key` 共享并发与间隔限流**：
  - `enqueue` / `submit_run` 支持可选 `concurrency_key`，并提供 `set_resource_limit(resource_key, max_concurrency, min_interval_ms)` 能力。
  - 四后端在 `claim` 路径原子检查并发槽与最小间隔，与 Go 侧遵循完全一致的 SQL 锁序与 Redis Lua 语义。
- **Handler 上下文与结构化错误码易用性**：
  - 提供清晰且向后兼容的 Handler 上下文能力（支持在 async/sync handler 中便捷调用 `set_phase(phase)`、检查租约取消信号、按需调用 `enqueue` 投递后续任务）。
  - 提供明确且符合规范的 `PermanentError(code=..., message=...)` 与 `RetryAfterError(delay_ms=..., ...)` 异常类，确保自定义低基数 `error_code` 准确落库到 `last_error_code` / `attempt.error_code`。
- **标准打包与安装验证**：
  - 核验 `pyproject.toml` 元数据、extras（`sqlite` / `postgres` / `redis`）与 contracts 静态资产打包完整性，通过 `uv build` 构建 wheel 并在隔离虚拟环境中完成离线安装与 smoke test。

## Verification Strategy

- `cd python && uv run ruff check . && uv run pytest`（含四后端一致性用例与迁移测试）
- `cd python && uv build` 并在临时隔离 venv 安装构建出的 wheel 运行基础导入与 SQLite smoke test。

### Verification Evidence (2026-12-31)

- `cd python && uv run --no-sync ruff check .`：`All checks passed!`
- `cd python && uv run --no-sync pytest`：`162 passed in 18.42s`（含新增 `python/tests/test_worker_limits.py` 覆盖 C31–C34、`0001→0002` 迁移、`/api/v1/workers` 鉴权与脱敏、async/sync `set_phase`、`PermanentError(code=...)`、`RetryAfterError` 与 Redis wire 编解码）。
- `uv build` + 隔离 venv wheel 安装：`jobloom-0.1.0-py3-none-any.whl` 完整打包全部 5 份契约资产（含 `sqlite_0002.sql` / `postgres_0002.sql`），SQLite 冒烟通过（`Revisions: ['0001', '0002']`）。
- 规范：无需更新 — `.fernflow/spec` 尚未初始化，所有规则已由测试与 `ruff` 覆盖。

## Acceptance Criteria

- [x] Python SDK 四后端完整实现 `0002` 迁移、Worker 注册/发现与 `concurrency_key` 共享限流，全部单测与一致性场景通过。
- [x] Python Handler 支持便捷更新 `phase`、感知租约取消并抛出带稳定 `error_code` 的 `PermanentError` / `RetryAfterError`。
- [x] `uv build` 产出可独立安装的 wheel（包含 `assets/` 契约文件），隔离环境安装验证通过。
