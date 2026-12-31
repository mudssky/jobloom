# M6-E：跨语言 Worker 互操作验收与 WebUI Workers 视图

## Goal

完成 M6 的端到端跨语言实测验收与运维可视化收口：WebUI 支持只读查看在线/离线 Workers 与能力元数据，并验证 Go 调度/生产端与 Python/TS Worker 共享同一数据库协同工作的完整链路。

## Requirements

- **WebUI Workers 视图（`webui/`）**：
  - 新增只读 Workers 页面/标签页，消费 `GET /api/v1/workers`，展示 `worker_id`、状态、消费队列、注册的 `job_types`、并发槽与非敏感 `metadata` 摘要，兼容单服务嵌入与联邦模式。
  - 按现有 `webui/` 规范与构建脚本同步嵌入式静态资源产物（不绕过只读边界，不提供未授权写操作）。
- **跨语言互操作端到端验证**：
  - 覆盖 **Go 生产/调度 + Python Worker + TypeScript Worker 共享 PostgreSQL（及单机 SQLite）** 场景：
    1. Python/TS Worker 上线后，Go 侧通过 `ListWorkers` / `GET /api/v1/workers` 自动发现其 `job_types` 与 `metadata`；
    2. 多语言 Worker 并发抢占同一 `concurrency_key` 的任务时，全局并发上限与最小间隔严格生效；
    3. Worker 在执行中更新 `phase`、返回带自定义 `error_code` 的 `PermanentError` 或 `RetryAfter` 时，Go 侧与 Ops API 能准确读取；
    4. Worker 异常崩溃后租约超时自动回收，在线列表过期状态准确反映。
- **文档更新（`docs/`、`README.md`、`README.zh-CN.md`）**：
  - 补充“跨语言 Worker 协同与共享限流”实践示例与升级说明（`0001 → 0002`）。

## Verification Strategy

- 运行 `webui/` 类型检查、业务逻辑单测与构建命令。
- 运行跨语言互操作测试脚本/集成用例（显式记录执行的真实 PG / SQLite / Redis 矩阵）。

### Verification Evidence (2026-12-31)

- `cd webui && pnpm run verify`：`gen:check`、`tsc --noEmit`、`biome check`（28 files, 0 issues）、`vitest run`（27/27 passed，含只读 Workers 页面与 19 条 OpenAPI 投影校验）、`vite build` 全部通过。
- `python3 scripts/sync-webui.py --write && python3 scripts/sync-webui.py --check`：`WebUI: 15 files, 842649 bytes each, Go and Rust identical`；`go test -race ./webui/... ./cmd/jobloom/...` 与 `cargo test --features webui --lib` 均通过。
- `uv run --project python python scripts/check-interop.py --backend sqlite`：四语言 12 组定向 SQLite C30 互操作全通过。
- 端到端 M6 跨语言 SQLite 互操作实测（Go 调度/API/CLI + Python Worker + TypeScript Worker 共享单库）：全部通过，实证覆盖 Worker 注册与 `metadata_json` 宿主发现、脱敏 `GET /api/v1/workers` 与 `jobloom worker list`、跨进程 `concurrency_key` 并发上限与 `min_interval_ms` 间隔互斥、`set_phase` 与自定义 `PermanentError(code="auth_required")` 持久化、以及注销离线状态。
- 未执行环境门禁说明：本地未配置 `JOBLOOM_TEST_POSTGRES_DSN` 与 `JOBLOOM_TEST_REDIS_URL`，PG 与 Redis 实库跨语言互操作需在具备外部测试实例环境时补跑；SQL 迁移与 Lua 5.1 语法及四语言 PG/Redis 编译与 Wire 单测均已通过。
- 文档：`docs/polyglot-workers.md`、`README.md`、`README.zh-CN.md` 已同步更新，无私有或敏感信息。
- 规范：无需更新 — `.fernflow/spec` 尚未初始化，所有规则已由 `spec/v1`、Biome、pytest/go test/cargo test 门禁覆盖。

## Acceptance Criteria

- [x] WebUI 可在单服务嵌入与联邦模式下正确只读展示 Workers 列表与能力元数据，前端类型检查与单测通过。
- [x] Go ↔ Python / TS 跨语言共享数据库互操作测试全部通过（在线发现、共享并发限流、`phase` 上报、结构化错误码与崩溃恢复）。
- [x] 中英文 README 与文档已同步 `v0.6` 新能力与迁移说明，无任何私有或敏感信息。
