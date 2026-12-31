# M4: Python & TypeScript 完整 SDK 与跨语言互操作 CI

## Goal

补齐 Python（3.10+）与 TypeScript 完整 SDK（满足爬虫、批处理与 Node/Bun 服务场景），并落地跨语言互操作测试矩阵与 GitHub Actions CI。

## Scope

1. **Python SDK（`python/`）**：
   - 提供极简入口 `import jobloom as jl`、`app = jl.app(...)`、`@app.task(retry=..., limit=..., cache=...)`、`@app.schedule(...)`、`app.run(...)`、`app.submit(...) + app.work(...)`。
   - 支持 `Memory`、`SQLite`（`aiosqlite`）、`PostgreSQL`（`psycopg`）、`Redis`（含 `FallbackMemory`）四后端，以及自适应 TTY Rich / 非 TTY plain `key=value` 进度报告。
   - 通过 `spec/v1/conformance/scenarios.yaml` 全部 16 条场景。
2. **TypeScript SDK（`ts/`）**：
   - 完善 `JobLoomOpsClient` 覆盖全部 OpenAPI 读写操作与错误解码；补充可选 Node/Bun Worker 运行时（Memory / SQLite / Postgres / Redis）。
3. **跨语言互操作测试与 CI（`.github/workflows/ci.yml`）**：
   - 互操作验证：Rust 入队到 SQLite/PG/Redis → Go CLI/HTTP 查询并展示 → Go 或 Python Worker 抢占执行并完成，证明 Schema 与 JSON 线格式 100% 互通。
   - 建立 GitHub Actions CI（Rust test/clippy、Go zero-CGO vet/race test、Python pytest/ruff、TS/WebUI build & test、secret 扫描）。

## Acceptance Criteria

- [ ] Python SDK 通过 `pytest` 全量 16 项一致性场景与 `ruff` 检查。
- [ ] TypeScript SDK 通过类型检查、单测与构建。
- [ ] 跨语言互操作测试在 SQLite（默认运行）及 PG/Redis（CI service container）下全部通过。
- [ ] `.github/workflows/ci.yml` 覆盖全语言门禁且开源合规（零内网地址、零 secret）。
