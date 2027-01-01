# M9-G：定时派发与批收尾追踪

## Goal

区分派发与执行，受控创建和注销声明式计划，展示各次 Run 终态与收尾 Job 的关系。

## Requirements

- 区分回调型和 Enqueue 型计划；新增受权创建、注销和基于墓碑版本重建操作，不把暂停当删除。受控输入不得通过读取计划详情返回原始 payload。
- 分别展示发生点派发结果、目标 Job 状态和 Run 各终态代次的收尾关联；去重、过期记录、未授权目标和旧服务应可区分。
- 沿用单服务写入与联邦代理权限，版本冲突先刷新再确认。没有本地回调不应阻止已授权的声明式操作。

## Verification Strategy

按 `docs/verification.md` 在 `webui/` 执行 `pnpm run gen`、`pnpm run verify` 和相关浏览器场景；重点验证操作逻辑与鉴权。用 `python3 scripts/sync-webui.py --write` 同步并以 `--check` 核对 Go/Rust 嵌入包，不手改产物。

## Acceptance Criteria

- [x] 验证双服务同名计划、并发编辑、注销后旧请求、只读与无能力模式；不得跨服务跳转到同 ID 的 Job。
- [x] 实际演示派发成功但 Job 失败、Run 重开后两次收尾；不暴露输入和结果，嵌入资源一致。
