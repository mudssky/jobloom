# M8-F：TypeScript 生产治理与恢复

## Goal

在 TypeScript SDK 的四种后端实现领取保护、超时/过期、死信治理和单点维护，同步 Fetch 适配和浏览器客户端并验证原生矩阵。

## Requirements

- 覆盖独立任务按键分流和同一 Run 内 65 个阻塞成员；验证 PG 反向多键领取与 Worker 重新注册时的维护安全。
- 在 `sql/claim.ts` 和各后端统一配额、冷却及过期判定；用 AbortSignal 表达协作取消，显式处理异步回调迟到及通知订阅解绑。
- 执行父项的暂停/恢复、冷却、执行截止、过期、按键取消、有限重放、自动维护和 PG 通知场景。关闭新配置时保留原行为。
- 保持包根浏览器安全，Worker、Node 内置模块和数据库驱动只由独立入口加载；64 位序号不得经过 JS Number。

## Verification Strategy

在 `ts/` 执行 `npm run typecheck` 和 `npm pack --dry-run`，核对浏览器导入边界。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py ts --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 覆盖取消后 Promise 迟到、并发预览重放、断连轮询恢复和旧服务能力缺失；不能重发不确定写入。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-01）

- 完成四后端、异步处理器超时与取消、单点维护、PG 共享监听、Fetch 与浏览器 Ops 客户端。170 个不同资源键领取时 PG 实测 16 条语句。附加 PG 回归确认锁住 B1 或其 Run 时不错误跳到 C；B 键本身确受限制时可以领取 C。
- npm run typecheck、npm pack --dry-run（8 SQL + 1 Lua）、浏览器根图导入验证通过。最终共享 Lua 后，--monitor 通过 196 项 / 33 套件、零跳过，3 个监控样本通过。C56 含独立 0001 夹具与按固定 SHA 校验的 8cbde52 原 Lua；SQL 用 0003 实库和对应旧目录验证器。
- 规范：已有覆盖 — 复用 Spec v1、TS 接入说明与原生门禁。正式 OpenAPI 和控制台生成物在 G 同步，跨语言行为由父项验收。
