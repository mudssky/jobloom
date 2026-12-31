# M4-A：后端 SDK 接入约定与资源分发

## Goal

冻结 Python / TS 无宿主框架绑定的异步调用、SDK 包内资源和跨语言一致性测试入口。保留现有客户端。

## Acceptance Criteria

- [x] 既有 v1 领域行为不漂移，四语言契约资源字节一致
- [x] 用户代码无需启动单独服务或绑定 Web 框架，客户端模块可独立导入

## 验收记录

已核对脚本分发的四份 SQL 与 Lua，sync-contracts.py --check 无漂移。实际构建 Python wheel、npm pack 解包，分别逐字节比对三份契约资源；无驱动/无框架隔离导入 Python 和 TS Ops Client 均通过。SDK 使用与宿主生命周期已冻结，具体执行门面和适配器另按任务验收。

规范：已修订 — spec/v1/sdk.md 记录宿主边界与打包规则，脚本核对实现字节。
