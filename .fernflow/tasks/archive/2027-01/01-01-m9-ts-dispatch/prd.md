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

## 交付与验证（2027-01-01）

- 交付 TypeScript SDK 的 Worker、四后端、授权、Fetch 与浏览器客户端。保留私有输入文本和字符串代次；支持显式收尾写能力；停止前台 tick、最后 Leader 绑定释放与旧服务读取有回归。C73 共享 21 个非法输入在四端均 400、无写入。
- `npm run typecheck`、`npm pack --dry-run`、浏览器入口运行图（4 模块，无 Node、Worker 或驱动依赖）、差异检查通过。隔离服务 `check-native.py ts --monitor` 274 项 / 40 套件，Memory 64、SQLite 68、PostgreSQL 70、Redis 72，零跳过，另 3 份监控样本。C63 4162 行按 64/2/64，显式时钟 1/2/1，各 1 页，Ops 全表读取 0；PG 深页 17000 同刻只返回 3 行。C52 旧用例用预注册延迟复现时钟偏差，改为等待实际 Worker 过期边界后复验，保留原断言。
- 规范：已有覆盖 — 多语言夹具与浏览器导入检查约束行为差异，沿用现有工程规范；控制台与跨语言实测由后续任务验收。
