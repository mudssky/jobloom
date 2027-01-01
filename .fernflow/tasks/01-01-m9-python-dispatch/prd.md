# M9-E：Python 定时入队、批收尾与队列选择

## Goal

在 Python SDK 的四种后端实现声明式投递、墓碑、按终态代次收尾与本地队列策略，同步 ASGI 适配并验证原生矩阵。

## Requirements

- 在 `scheduler.py` 改用内部有界到期查询，验证整页都没有本地回调时仍能向后推进，保留 Ops 完整列表。
- 在 `scheduler.py` 和 `transitions.py` 对齐投递、重开 Run 和收尾代次。异步并发槽共享本地队列游标，不跨 I/O 长时间持有运行时锁。
- 执行父项的发生点竞争、墓碑、终态代次及三种跨队列策略场景，覆盖暂停、无匹配类型、配额饱和和存储错误。
- 保持异步驱动可选、ASGI 无框架绑定；取消或关闭时释放自建任务，不接管调用方事务。

## Verification Strategy

在 `python/` 执行 `ruff check src tests`，用本次构建的 wheel 安装相应驱动后验证。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py python --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 覆盖无注册回调时的自动/手动派发、取消切换和重开后第二次收尾；ASGI 响应不误报执行成功。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-01）

- Python 交付四后端有界发现、手动意图和发生点原子准入、重开 Run 的独立代次、跨队列选票、7 项 ASGI 与宿主授权、示例和说明。补实测修正：PG 对未来 JSONB 在声明/提交前验证；慢同步授权不阻塞续选；shutdown 使等待中的旧 tick 和领取轮次失效；只读能力不等于收尾写入。C73 共用的 21 个非法输入在策略之前拒绝。
- ruff 和本地示例通过。分别在 3.12 / 3.10 安装本次 sdist 构建的 wheel（校验源码及 11 份资源、无驱动隐式导入），`check-native.py python --monitor` 各 274 项 / 40 套，Memory 64、SQLite 68、PostgreSQL 70、Redis 72，零跳过，各 3 份监控样本。C63 对 4162 行取 64/2/64/0；首屏无可派发项，显式时钟 1、SQLite 1 条 SQL / PG 2 条 / Redis 2 次，完整库存与逐项查询各 0。C75 通过真实提交后截断驱动/RESP 回复验证。C76 另用旧 0002 Lua 夹具通过。
- 规范：已有覆盖 — 共享 C57–C76、SQL/Lua 编码与私有输入夹具覆盖多端一致性，Python README 记录可选能力和接入方式；未实现替代存储或外部任务编排。
