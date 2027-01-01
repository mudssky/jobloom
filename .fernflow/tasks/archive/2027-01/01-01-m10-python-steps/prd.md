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

- [x] 并发同键、切换尝试、超限和 JSON 不兼容均返回约定结果；验证跨协程上下文和 ASGI 元数据隔离。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-02）

- Python 引入独立可选 `StepStore` / `StepReader`，异步 Handler 惰性调用，跨协程同键互斥，取消与关闭后拒绝晚写；同步工厂在线程中执行，取消后关闭尚未开始的协程。四后端区分空值与未命中，ASGI 无原始键或结果。PostgreSQL 自管事务显式 READ COMMITTED，验证等待持锁事务时能看到它刚提交的步骤，不接管宿主事务。
- lint、变动文件格式、无可选依赖安装、sdist → wheel 及包内 15 项资产逐字节检查通过。Python 3.10 和 3.12 从本次 wheel 在无系统时区数据下分别实跑 320 项 / 47 套（74/80/82/84），包括 C77–88 的 46 个组合，零跳过；各 3 份监控样本。另用实际 M9 版本和离线副本演练三持久后端升级与回滚，旧版本打开新库被拒绝，备份恢复保留原任务和提交回执。
- 规范：按 spec/v1 和独立 ASGI 只读边界执行，未新增运行时依赖，不公开 owner 接口。
