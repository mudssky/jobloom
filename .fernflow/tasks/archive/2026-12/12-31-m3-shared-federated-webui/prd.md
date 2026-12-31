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

- [x] 前端所有请求严格走 `spec/v1/openapi.yaml` 契约，兼容 Rust Axum 与 Go `net/http` 两端实现。
- [x] 单服务嵌入模式与多服务联邦模式均有组件/集成测试覆盖。
- [x] 降级态（`redis_memory_fallback`）与并发冲突错误（`schedule_already_running`、`fencing_mismatch`）有清晰用户提示。
- [x] `webui/` 类型检查、Lint、单测与生产构建全部通过，静态产物大小保持轻量。

## 评审后拆分与边界

先完成独立的原型审阅检查点；确认前不开展正式 React 实现、发布或部署。

## 第二版确认与正式实施

用户已在对话中明确批准第二版，由当前会话开发正式前端。M3-A 先补宿主协议并完成 React 实现，M3-B 接入 Go/Rust 包内资源，父任务用真正的服务做联调和 CI 收口。不得把演示用的业务宿主、角色提升、模拟异常或合成历史打入正式产物。后端范围继续独立推进，Rust 和共享 CI 等重叠路径串行收口。不包含发版、部署或提交。

前端追加要求：支持中英文国际化和宿主语言覆盖，M3-A 实现并由真实嵌入态验收。

## 验收记录

正式应用、静态双嵌入与 CLI 联调完成。生产包 15 文件，约 818 KiB（JS gzip 合计约 200 kB），独立离线冻结安装、无 ts/node_modules 与 prototype 的干净目录复建字节一致。23 项 Vitest、2 项浏览器故障交互、4 项真实 Chromium 集成通过：Go net/http 和 Rust Axum 同源 iframe 切色与中英、无权写入拒绝、CLI 直连 SQLite 只读、Cobra 多服务登录与全部 11 写命令逐条核对目标及状态码。验收覆盖 18 Ops、独立分页、降级、冲突、混合回执、丢应答不重发、权限提示和内存凭证清除。CI 已纳入前端门禁与真实宿主回归，通过 actionlint，未运行远端工作流或发布。

规范：已有覆盖 — spec/v1/webui.md、宿主文档、sync-webui.py 与 check-webui.py 已固定挂载协议和跨包验证。
