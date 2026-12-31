# M5: 可观测性增强（/metrics、trace_parent、SSE、Webhook）、留存清理与混沌压测

## Goal

在核心库保持零重型 OTel/Prometheus 依赖前提下，补齐低基数指标导出、W3C `trace_parent` 透传、SSE 实时事件流、异常 Webhook、内置数据留存清理任务、公平队列防队头阻塞与高并发/强杀/Redis 断网混沌压测。

## Scope

1. **低基数黄金指标与 `/api/v1/metrics`（Prometheus 文本格式）**：
   - 仅允许低基数标签（`service / queue / job_type / status / backend_mode`），严禁将 `job_id` / `run_id` 打入指标标签。
   - 覆盖：`jobloom_queue_wait_seconds`、`jobloom_job_duration_seconds`、`jobloom_queue_depth`、`jobloom_schedule_lag_seconds`、`jobloom_lease_rescued_total`、`jobloom_fencing_mismatch_total`、`jobloom_backend_degraded`。
2. **W3C `trace_parent` 链路透传**：
   - 在 `Job` 上增加可选 `trace_parent` 字符串字段，入队透传上游 trace context，Worker 消费时交由宿主 `Observer` 恢复子 Span（无 OTel 宿主时零开销）。
3. **实时 SSE 事件流与脱敏红线**：
   - 新增 `GET /api/v1/events`（SSE）供 WebUI 与 CLI 实时刷新，严禁在日志/默认事件中输出原始 `payload_json` 或 `result_json`；提供宿主可选 `payload_redactor` 钩子与只读/写操作 Token 权限分级。
4. **轻量异常 Webhook**：
   - 针对 `job_dead`、`schedule_consecutive_failures >= N`、`backend_degraded`、`lease_rescued_spike` 推送标准 JSON Webhook。
5. **性能、留存清理与混沌压测**：
   - 支持批量入队（Batch Enqueue）、公平调度防大批次队头阻塞、内置数据留存清理任务（按 TTL 清理终态 jobs/attempts/schedule_runs）。
   - 增加混沌测试：多 Worker 高并发抢占零重复、SQLite `SQLITE_BUSY` 锁竞争、强杀 Worker 租约接管、Redis 断网降级与恢复演练。

## Acceptance Criteria

- [x] `/api/v1/metrics` 指标名与标签符合低基数约定，无 `job_id` / `run_id` 泄漏。
- [x] `trace_parent` 字段在 SQLite / PostgreSQL / Redis / Memory 中完整透传。
- [x] 日志、SSE 事件与 Webhook 经过脱敏验证，不泄露原始敏感 payload。
- [x] 留存清理任务与高并发/强杀/降级混沌测试全部通过。

## 评审后拆分与边界

承接 P1-05/06/09、P2：公平调度、流式大批次、合并缓存请求、终态整组留存、可选指标/事件/Webhook 导出，及大规模故障压测。验收检查唯一有效所有权，不承诺外部副作用恰好一次。

## 后端独立推进

按最新分工，M3 原型保持待审，前端单独负责。此任务只验收后端及宿主接入，不修改 webui、正式静态嵌入或前端构建，不代表发布授权。使用 backend 范围调度，不跳过 M3 的界面评审。

## 验收记录

四语言可选监控、吞吐策略、留存与故障演练集成通过。M3 第二版已在独立前端分轨获得用户确认并完成；本项未把可选扩展加入控制台或联邦代理。核心 OpenAPI 仍有 18 个操作。监控协议另行授权，只导出七组固定指标、受限的 SSE 通知和告警枚举。私有 trace_parent 透传到处理器，不作为标签。四 SDK 各自产出的三份真实样本（共 12 份）通过协议与脱敏检查。保留旧回执的时间窗、死信保护及单个超过 1024 成员的 Run 需离线维护已写入指南。

- 使用 scripts/test-services.sh 的全新 PostgreSQL 17 和 Redis 8.2.9，四个原生矩阵各 102 个适用组合、16 套件、无跳过，外加 C30 生产者→消费者跨语言与 CLI 在三种持久存储各 12 组。100 份不同报告共 444 项逐份复验。另验 Go race 16 套件 102 项，独立统计。
- Go 八执行槽、两队列、Run 在途上限 2，四后端均通过每库 2,060 项及 8,204 项压力；修正先前 SQLite 写饥饿。Python 3.10、3.12 子进程在独立读连接观察到续租后真实 SIGKILL；SQLite、PostgreSQL、Redis 各自验证过期到接管前的拒写、双连接竞争唯一回收与唯一接管、旧持有者四种写均拒绝、lost → completed 及回执/链路不丢。另验 Redis Lua 及清理各 13 项；原生 Redis 断连、丢回执与排空用例通过。没有假设外部副作用恰好一次。
- Rust 默认、sqlite+axum、全 feature、doctest 和 Clippy -D warnings；Go 零 CGO vet/build/test、race 与独立消费者；Python 3.10/3.12 各 252 项，3.12 从 sdist 建 wheel 后在隔离环境无驱动导入再装驱动跑矩阵；TS Node 22.24 实库 181 项、Bun 单独冒烟、干净 npm tarball 消费者。四语言 SQL/Lua 与权威字节相同，包内资源已查验。两份 OpenAPI、四项 SQLite DDL、30 个向量、Ruff、actionlint、Betterleaks 及 diff 检查通过。
- 前端在隔离目录 pnpm 冻结离线安装并验证 23 项 Vitest 和 2 个脚本化 Chromium 用例；嵌入资源 15 文件/份逐字节一致；对真实 Go、Axum、Cobra 直连与联邦执行 4 个浏览器用例均通过。CI 已配置，未推送或运行远端工作流；未发布、部署、提交或归档。

规范：已修订 — spec/v1/README.md 补全可选能力的四语言动词，观测与留存策略由 spec/v1/observability.md、retention.md 约束，复验入口见 docs/verification.md 和 spec/v1/conformance/README.md。自动化可覆盖的检查未重复写为 FernFlow 规范。
