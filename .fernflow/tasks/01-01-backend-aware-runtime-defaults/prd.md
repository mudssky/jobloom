# 按存储后端区分运行时默认轮询与调度间隔（SQLite vs PostgreSQL）

## 背景与问题

当前 JobLoom 的 Go（`go/runtime.go`）与 Python（`python/src/jobloom/runtime.py`）运行时对所有后端使用统一默认值：`PollInterval=250ms`、`SchedulerInterval=1s`、`RescueInterval=5s`、`LeaderTTL=15s`、`LeaseDuration=30s`。

其中 `LeaseDuration` / `LeaderTTL` / `RescueInterval` 较为合理，但 `PollInterval=250ms` 与 `SchedulerInterval=1s` 在不同后端上存在明显资源浪费：
- **PostgreSQL（尤其开启 `LISTEN/NOTIFY`）**：新任务入队由 `NOTIFY` 毫秒级唤醒，定时器仅作防信号丢失与延迟任务到期的兜底；保持 `250ms` 会造成空载高频 `SELECT ... FOR UPDATE SKIP LOCKED` 轮询。
- **Python `PostgresBackend`**：目前尚未接入 `LISTEN` 唤醒，仍依赖纯轮询。
- **SQLite**：无跨进程 `NOTIFY` 且为单写者锁模型，多并发 `250ms` 轮询容易造成写锁竞争（`SQLITE_BUSY` 抖动）与持续磁盘唤醒。

## 规划目标（待后续排期讨论与实施）

1. 在 `spec/v1/` 明确按存储后端推荐的默认运行时参数（用户显式传值始终优先）：
   - PostgreSQL + `LISTEN/NOTIFY`：兜底 `PollInterval` 建议 `2s–5s`；
   - PostgreSQL 纯轮询：建议 `1s` 或空闲退避（如 `250ms → 2s`）；
   - SQLite：同进程内优先内存唤醒，兜底 `PollInterval` 建议 `500ms–1s` 或空闲退避；
   - `SchedulerInterval`：评估按最近 `next_run_at` 睡眠或适当放宽默认值。
2. 为 Python `PostgresBackend` 补齐可选 `LISTEN/NOTIFY` 实时唤醒能力，与 Go 端对齐。
3. 补齐跨语言单测与文档说明，确保不破坏现有 `spec/v1` 契约和显式配置行为。
