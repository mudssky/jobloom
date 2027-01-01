# M8-E：Python 生产治理与恢复

## Goal

在 Python SDK 的四种后端实现领取保护、超时/过期、死信治理和单点维护，同步 ASGI 适配并验证原生矩阵。

## Requirements

- 抽取 Memory、SQL、Redis 的 Worker 注册/心跳纯校验，保留 `MISSING`、`None`、空列表区别；限流预筛与锁后判断必须一致。
- 在 `_sql/jobs.py` 统一候选过滤与加锁后二次检查，处理不设最小间隔的冷却。协调 asyncio 心跳、到期恢复和共享通知订阅，不能依赖强制中断阻塞调用。
- 执行父项的暂停/恢复、冷却、执行截止、过期、按键取消、有限重放、自动维护和 PG 通知场景。关闭新配置时保留原行为。
- 保持异步驱动可选、ASGI 无框架绑定；取消或关闭时释放自建任务，不接管调用方事务。

## Verification Strategy

在 `python/` 执行 `ruff check src tests`，用本次构建的 wheel 安装相应驱动后验证。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py python --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 覆盖慢 Handler 对取消响应迟缓、监听断线和清理任期丢失；无额外 Attempt、无悬挂后台任务，其他队列继续领取。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。
