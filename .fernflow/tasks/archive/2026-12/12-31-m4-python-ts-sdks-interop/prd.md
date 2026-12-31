# M4: Python & TypeScript 完整 SDK 与跨语言互操作 CI

## Goal

补齐 Python（3.10+）与 TypeScript 完整 SDK（满足爬虫、批处理与 Node/Bun 服务场景），并落地跨语言互操作测试矩阵与 GitHub Actions CI。

## Scope

1. **Python SDK（`python/`）**：
   - 严格对齐 `spec/v1/README.md` §5 统一动词表（`register_job`、`register_schedule`、`enqueue`、`submit_run`、`trigger_schedule_now`、`rerun_failed`），同时提供 `@app.task(retry=..., limit=..., cache=...)` / `@app.schedule(...)` 装饰器语法糖。
   - HTTP 管理面以零框架依赖的 **ASGI 3.0 callable** 暴露（FastAPI/Starlette/Litestar/Uvicorn 通用）。
   - 支持 `Memory`、`SQLite`（`aiosqlite`）、`PostgreSQL`（`psycopg`）、`Redis`（含 `FallbackMemory`）四后端，以及自适应 TTY Rich / 非 TTY plain `key=value` 进度报告。
   - 通过 `spec/v1/conformance/scenarios.yaml` 全部适用场景（C01–C30）。
2. **TypeScript SDK（`ts/`）**：
   - 完善 `JobLoomOpsClient` 覆盖全部 OpenAPI 读写操作与错误解码；补充可选 Node/Bun Worker 运行时（Memory / SQLite / Postgres / Redis），HTTP 管理面以 Web 标准 **Fetch API `(Request) => Promise<Response>`** 暴露（Hono/Bun/Deno/Next/Node 通用）。
3. **跨语言互操作测试与 CI（`.github/workflows/ci.yml`）**：
   - 互操作验证：Rust 入队到 SQLite/PG/Redis → Go CLI/HTTP 查询并展示 → Go 或 Python Worker 抢占执行并完成，证明 Schema 与 JSON 线格式 100% 互通。
   - 建立 GitHub Actions CI（Rust test/clippy、Go zero-CGO vet/race test、Python pytest/ruff、TS SDK build & test、secret 扫描）。

## Acceptance Criteria

- [x] Python SDK 通过 `pytest` 全部适用的一致性场景与 `ruff` 检查。
- [x] TypeScript SDK 通过类型检查、单测与构建。
- [x] 跨语言互操作测试在 SQLite（默认运行）及 PG/Redis（CI service container）下全部通过。
- [x] `.github/workflows/ci.yml` 覆盖全语言门禁且开源合规（零内网地址、零 secret）。

## 评审后拆分与边界

管理客户端在 M0.5 先行，剩余 Worker / ASGI / Fetch 及全语言互操作纳入本阶段。按适用性验证 C01–C30。

## 后端独立推进

按最新分工，M3 原型保持待审，前端单独负责。此任务只验收后端及宿主接入，不修改 webui、正式静态嵌入或前端构建，不代表发布授权。使用 backend 范围调度，不跳过 M3 的界面评审。

## 验收记录

四语言独立原生执行报告共 64 份，102 个适用组合/SDK；36 个真实跨进程 C30 方向（四 SDK 两两有向 × SQLite/PG/Redis）另有 36 份报告，共 100 份、444 个场景组合经 check-conformance 验证。无服务 SQLite 独跑 12/12。Python 3.10.22 真库 190 项、3.12 wheel 从 sdist 构建后在独立环境跑真实隔离服务 102/102，TS Node 22.24 编译与 TAP 102/102；注入缺失/跳过能拒绝，两个 README 快速示例已执行。四语 CI 已加入 Clippy、可复现隔离服务与固定 SHA256 的 Betterleaks 2.0.3 范围扫描。actionlint、OpenAPI、动态 Lua、Ruff、历史凭据扫描通过。仅本机验证，未触发远程工作流。

规范：已有覆盖 — spec/v1/sdk.md 与 conformance/README.md 记录证据协议，CI 门禁解析真实 pytest JUnit、Node TAP 和独立进程回执。
