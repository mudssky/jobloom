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

## 交付与验证（2027-01-01）

- 完成四后端、共享 Worker 输入校验和补丁语义、ASGI 权限/脱敏、协作超时和有界维护、按物理命名空间和连接身份复用 PG LISTEN。170 个不同键实测领一条时 PG 从 271 降至 17 条 SQL、SQLite 从 136 至 9，已补语句数断言。
- Python 3.10 复验曾在 Redis C23 收尾停滞：中止该次自建测试进程、不计通过；针对探针在关闭时吞掉取消的路径补持久停止条件及可重复的回归。最终以最新源码构建 sdist 和 wheel 后安装，Ruff、Python 3.10.22/3.12.14 独立 --monitor 矩阵各 196 项 / 33 套件、各 3 个监控样本均过，零跳过。附加 1800 轮随机状态对照和三存储强杀接管验证通过。
- 以 8cbde52 旧 Python 进程建库，再用新 wheel 完成三存储切换；读者不升级，新开旧读写端均拒绝。代码没有依赖 Git 历史。规范：已有覆盖 — 复用 Spec v1 和 Python 接入说明，父项验跨语言行为。
