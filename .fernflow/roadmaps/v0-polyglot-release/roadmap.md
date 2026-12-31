# JobLoom v0 多语言统一任务队列与定时调度路线图

## 目标与范围

基于 spec/v1 开放规范，分四阶段落地纯 Rust、纯 Go（零 CGO + 配套 CLI）、共享/联邦监控 WebUI 与 Python/TypeScript SDK，覆盖 Memory/SQLite/PostgreSQL/Redis（含本地内存回退）四后端

- Schema 版本：`v1`
- 命名模式：`version`
- 检查点策略：`milestone`

## 暂缓与非目标

<!-- 记录本路线图明确不做或延后评估的方向；具体里程碑说明请按 `## <milestone_id>` 小节维护，单任务细节放在各自任务的 prd.md -->
