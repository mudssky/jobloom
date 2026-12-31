# M4: Python & TypeScript 完整 SDK 与跨语言互操作 CI

## Goal

补齐 Python（3.10+）与 TypeScript 完整 SDK（满足爬虫、批处理与 Node/Bun 服务场景），并落地跨语言互操作测试矩阵与 GitHub Actions CI。

## Scope

1. **Python SDK（`python/`）**：
   - 严格对齐 `spec/v1/README.md` §5 统一动词表（`register_job`、`register_schedule`、`enqueue`、`submit_run`、`trigger_schedule_now`、`rerun_failed`），同时提供 `@app.task(retry=..., limit=..., cache=...)` / `@app.schedule(...)` 装饰器语法糖。
   - HTTP 管理面以零框架依赖的 **ASGI 3.0 callable** 暴露（FastAPI/Starlette/Litestar/Uvicorn 通用）。
   - 支持 `Memory`、`SQLite`（`aiosqlite`）、`PostgreSQL`（`psycopg`）、`Redis`（含 `FallbackMemory`）四后端，以及自适应 TTY Rich / 非 TTY plain `key=value` 进度报告。
   - 通过 `spec/v1/conformance/scenarios.yaml` 全部 16 条场景。
2. **TypeScript SDK（`ts/`）**：
   - 完善 `JobLoomOpsClient` 覆盖全部 OpenAPI 读写操作与错误解码；补充可选 Node/Bun Worker 运行时（Memory / SQLite / Postgres / Redis），HTTP 管理面以 Web 标准 **Fetch API `(Request) => Promise<Response>`** 暴露（Hono/Bun/Deno/Next/Node 通用）。
3. **跨语言互操作测试与 CI（`.github/workflows/ci.yml`）**：
   - 互操作验证：Rust 入队到 SQLite/PG/Redis → Go CLI/HTTP 查询并展示 → Go 或 Python Worker 抢占执行并完成，证明 Schema 与 JSON 线格式 100% 互通。
   - 建立 GitHub Actions CI（Rust test/clippy、Go zero-CGO vet/race test、Python pytest/ruff、TS/WebUI build & test、secret 扫描）。

## Acceptance Criteria

- [ ] Python SDK 通过 `pytest` 全量 16 项一致性场景与 `ruff` 检查。
- [ ] TypeScript SDK 通过类型检查、单测与构建。
- [ ] 跨语言互操作测试在 SQLite（默认运行）及 PG/Redis（CI service container）下全部通过。
- [ ] `.github/workflows/ci.yml` 覆盖全语言门禁且开源合规（零内网地址、零 secret）。
