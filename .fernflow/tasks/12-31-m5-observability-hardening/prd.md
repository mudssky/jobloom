# M5: 可观测性增强（/metrics、trace_parent、SSE、Webhook）、留存清理与混沌压测

## Goal

在核心库保持零重型 OTel/Prometheus 依赖前提下，补齐低基数指标导出、W3C `trace_parent` 透传、SSE 实时事件流、异常 Webhook、内置数据留存清理任务、公平队列防队头阻塞与高并发/强杀/Redis 断网混沌压测。

## Scope

1. **低基数黄金指标与 `/api/v1/metrics`（Prometheus 文本格式）**：
   - 仅允许低基数标签（`service / queue / job_type / status / backend_mode`），严禁将 `job_id` / `run_id` 打入指标标签。
   - 覆盖：`jobloom_queue_wait_seconds`、`jobloom_job_duration_seconds`、`jobloom_queue_depth`、`jobloom_schedule_lag_seconds`、`jobloom_lease_rescued_total`、`jobloom_fencing_mismatch_total`、`jobloom_backend_degraded`。
2. **W3C `trace_parent` 链路透传**：
   - 在 `Job` 上增加可选 `trace_parent` 字符串字段，入队透传上游 trace context，Worker 消费时交由宿主 `Observer` 恢复子 Span（无 OTel 宿主时零开销）。
3. **实时 SSE 事件流与脱敏红线**：
   - 新增 `GET /api/v1/events`（SSE）供 WebUI 与 CLI 实时刷新，严禁在日志/默认事件中输出原始 `payload_json` 或 `result_json`；提供宿主可选 `payload_redactor` 钩子与只读/写操作 Token 权限分级。
4. **轻量异常 Webhook**：
   - 针对 `job_dead`、`schedule_consecutive_failures >= N`、`backend_degraded`、`lease_rescued_spike` 推送标准 JSON Webhook。
5. **性能、留存清理与混沌压测**：
   - 支持批量入队（Batch Enqueue）、公平调度防大批次队头阻塞、内置数据留存清理任务（按 TTL 清理终态 jobs/attempts/schedule_runs）。
   - 增加混沌测试：多 Worker 高并发抢占零重复、SQLite `SQLITE_BUSY` 锁竞争、强杀 Worker 租约接管、Redis 断网降级与恢复演练。

## Acceptance Criteria

- [ ] `/api/v1/metrics` 指标名与标签符合低基数约定，无 `job_id` / `run_id` 泄漏。
- [ ] `trace_parent` 字段在 SQLite / PostgreSQL / Redis / Memory 中完整透传。
- [ ] 日志、SSE 事件与 Webhook 经过脱敏验证，不泄露原始敏感 payload。
- [ ] 留存清理任务与高并发/强杀/降级混沌测试全部通过。
