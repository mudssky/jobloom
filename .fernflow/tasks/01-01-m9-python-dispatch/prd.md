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
