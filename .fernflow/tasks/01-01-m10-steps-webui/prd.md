# M10-G：脱敏步骤时间线

## Goal

在任务详情中区分步骤提交和复用，只展示获准的元数据，不公开原始输出。

## Requirements

- 任务详情只读展示获准的步骤序号、安全标签、提交时间和可用的复用信息。缺失记录、未启用、无权限与历史已清理分别处理。
- 沿用受控服务路径与只读授权，不提供步骤修改、执行、回放或原始输出接口；状态刷新复用现有快照机制。

## Verification Strategy

按 `docs/verification.md` 在 `webui/` 执行 `pnpm run gen`、`pnpm run verify` 和相关浏览器场景；重点验证操作逻辑与鉴权。用 `python3 scripts/sync-webui.py --write` 同步并以 `--check` 核对 Go/Rust 嵌入包，不手改产物。

## Acceptance Criteria

- [ ] 验证重试后复用、无步骤任务和旧版服务兼容；切换 Job 或服务时不残留前一任务的数据。
- [ ] 检查网络响应投影、页面与诊断信息均无业务输出和原始步骤键；独立构建及两套嵌入资源一致。
