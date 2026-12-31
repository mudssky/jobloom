# M3: 共享可嵌入与多服务联邦监控 React WebUI

## Goal

基于 `ts/` 的 `JobLoomOpsClient` 构建轻量、无外部 CDN 依赖的 React + TypeScript 监控控制台，同时支持「单服务内嵌挂载（`/_jobloom/`）」与「多服务联邦聚合总控台」。

## Scope

1. **核心页面与交互**：
   - **Overview & Health**：展示服务名、实例 ID、`backend_mode`、领导权状态（`single | leader | standby`）、Redis 降级告警横幅（`degraded: true`）以及各队列深度/运行/重试/死信统计卡片。
   - **Schedules 面板**：列表展示 Cron/间隔、下次/上次执行时间、lag、连续失败次数；支持一键 **Run Now**、**Pause / Resume** 与侧滑运行历史抽屉。
   - **Batch Runs 面板**：批次进度条、完成率/吞吐/ETA；支持 **Pause / Resume / Cancel**、一键 **Rerun Failed** 与 **Clone**。
   - **Jobs & DLQ 面板**：按 `queue` / `status` / `run_id` 筛选，查看当前执行 `phase` 与 `attempts` 历史，支持单项 **Retry / Cancel** 与死信批量重放。
2. **多服务联邦模式**：
   - 支持配置多个上游 JobLoom Endpoint（如不同微服务的 `/_jobloom`），一屏聚合健康状态、告警角标并切换查看/远程操作。
3. **双语言静态嵌入打包**：
   - 输出紧凑静态构建产物，供 Go `go:embed` 与 Rust `rust-embed`（`--features webui`）直接嵌入单二进制，无需外网 CDN。

## Acceptance Criteria

- [ ] 前端所有请求严格走 `spec/v1/openapi.yaml` 契约，兼容 Rust Axum 与 Go `net/http` 两端实现。
- [ ] 单服务嵌入模式与多服务联邦模式均有组件/集成测试覆盖。
- [ ] 降级态（`redis_memory_fallback`）与并发冲突错误（`schedule_already_running`、`fencing_mismatch`）有清晰用户提示。
- [ ] `webui/` 类型检查、Lint、单测与生产构建全部通过，静态产物大小保持轻量。
