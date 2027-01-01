# M9-F：TypeScript 定时入队、批收尾与队列选择

## Goal

在 TypeScript SDK 的四种后端实现声明式投递、墓碑、按终态代次收尾与本地队列策略，同步 Fetch 适配和浏览器客户端并验证原生矩阵。

## Requirements

- 在 `worker/scheduler.ts` 使用内部有界到期查询，验证异构 CAS、空闲续任和中途停止，保留 Ops 完整列表。
- 分离 `worker/scheduler.ts` 的投递目标与选主模式，统一 SQL/Redis 和 Memory 的收尾条件。Fetch 客户端区分派发、去重和执行状态。
- 执行父项的发生点竞争、墓碑、终态代次及三种跨队列策略场景，覆盖暂停、无匹配类型、配额饱和和存储错误。
- 保持包根浏览器安全，Worker、Node 内置模块和数据库驱动只由独立入口加载；64 位序号不得经过 JS Number。

## Verification Strategy

在 `ts/` 执行 `npm run typecheck` 和 `npm pack --dry-run`，核对浏览器导入边界。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py ts --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 验证过期 revision、重启和终态重开，权重配置错误应在领取前拒绝；原有浏览器客户端仍可读旧服务。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。
