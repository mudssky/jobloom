# M10-E：Python 步骤存档与续跑

## Goal

在 Python SDK 的四种后端实现Handler 步骤复用、受租约约束的提交、限额、清理与安全投影，同步 ASGI 适配并验证原生矩阵。

## Requirements

- 在 `execution.py` 的 Handler 上下文中延迟调用异步步骤，区分 None 与未命中；禁止序列化任意可执行对象，避免取消后留下未等待的协程。
- 执行父项的版本化复用、失主拒写、重放与克隆隔离、存档限额和随 Job 清理场景；不引入新 Job 状态。
- 保持异步驱动可选、ASGI 无框架绑定；取消或关闭时释放自建任务，不接管调用方事务。

## Verification Strategy

在 `python/` 执行 `ruff check src tests`，用本次构建的 wheel 安装相应驱动后验证。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py python --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [ ] 并发同键、切换尝试、超限和 JSON 不兼容均返回约定结果；验证跨协程上下文和 ASGI 元数据隔离。
- [ ] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。
