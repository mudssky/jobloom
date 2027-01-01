# M9 规划：运维控制原语、调度语义增强与数据库工程加固

> 状态：远期规划（`planning`，排期在 M8 之后的 `v0.5.0`）。当前阶段保留设计脉络与范围边界，不改动 `spec/v1` 或现有代码。

## 背景与目标

在 M0.5–M8 覆盖多进程抢占、批任务、跨语言 Worker 限流、动态配置和轻量步骤断点之后，生产运行与日常开发中最常碰到的是一批高频运维急救原语、调度边界语义以及“把数据库当队列长期运行”的稳定性加固项。本里程碑将这些能力收口为 `spec/v1` 的加性扩展并同步至四语言 SDK 与 Ops 控制面。

## 规划范围

### 1. 线上运维急救与治理原语
- **队列级 / 任务类型级一键熔断（`pause_queue` / `resume_queue`、`pause_job_type` / `resume_job_type`）**：
  - 下游依赖故障或被限流时，支持按 `queue` 或 `job_type` 暂停新任务领取，允许新任务继续入队积压，故障恢复后一键放开；不打断同进程其他队列/类型。
- **独立 Job 的批量 DLQ 治理**：
  - 在单个死信重试与批任务 `rerun_failed` 之外，支持按 `queue`、`job_type`、`last_error_code`、时间区间及有界 `limit` 执行批量重放（可选速率节流防止打爆下游）或批量丢弃/取消。
- **按 `dedup_key` 反查与取消（`get_by_dedup_key` / `cancel_by_dedup_key`）**：
  - 面向业务方仅持有业务唯一键（如订单号、文章 ID）而未持久化 `job_id` 的场景，支持直接定位活跃任务并安全取消。

### 2. 任务生命周期与调度语义增强
- **单次执行硬超时（`execution_timeout`）与毫秒级取消广播**：
  - 区分“进程存活性租约（`lease`）”与“业务执行时长上限（`execution_timeout`）”，避免卡死在外部 I/O 的活进程无限续租霸占并发槽位与 `concurrency_key`；
  - 取消运行中任务时，PostgreSQL 经 `NOTIFY` 立即广播取消信号给持有者 Worker，将取消感知延迟从 `lease/3` 缩短至毫秒级（仍以心跳校验作为兜底）。
- **任务过期作废（`expires_at` / 过时不候）**：
  - 允许入队时指定过期时间戳；队列积压导致领取时已超过数据库时钟 `expires_at` 的任务，直接原子转入终态（`cancelled` / 标记过期原因），不再执行 Handler。
- **防抖合并与覆盖最新 Payload（`debounce` / `replace`）**：
  - 在现有 `dedup_key` 原地提权（Throttle）语义之外，新增可选冲突策略：对尚未开始执行的 `pending` 任务推迟 `run_at`（尾沿防抖）并可选替换为最新 `payload`，适配高频编辑/事件触发后的延迟收敛执行。
- **全集群共享资源冷却（`cooldown_resource` / 429 集体避让）**：
  - 复用既有 `resource_limits` 表的 `next_allowed_at` 字段，提供 `cooldown_resource(resource_key, delay)` 原子操作（更新为 `max(old, now + delay)`）；
  - 当集群内任意一个 Worker 收到上游 LLM API 或第三方站点的 `429 Too Many Requests`（带 `Retry-After`）时，整个集群共享该 `resource_key` 的所有 Worker 同步暂停领取对应冷却时长，避免重试惊群与无意义消耗重试预算。

### 3. 数据库多进程工程加固与交互体验
- **内置 Leader-only 自动留存维护循环（Auto-Cleanup）**：
  - 将现有有界 `cleanup` 封装为可选的集群单点维护循环（仅持有维护租约的节点执行），避免多实例同时扫表竞争或业务忘记清理导致表膨胀。
- **PostgreSQL 连接复用与运维防护**：
  - 同进程内多队列唤醒、配置热更、取消广播复用**单条共享 PG `LISTEN` 连接**，降低多副本部署的连接池开销；
  - 补充高吞吐 PostgreSQL 队列的 `autovacuum` 调优参数与表膨胀监控指南。
- **同步等待短任务结果（`enqueue_and_wait`）**：
  - 面向 2–10 秒短异步接口场景，支持入队后基于 PG `LISTEN/NOTIFY`（或有界退避轮询）等待完成并直接返回 `result_json`，超时则返回 `job_id` 降级异步查询。

## 非目标与边界

- 所有扩展保持 `spec/v1` 向后兼容、严格加性演进，不破坏已有 `revision` 与核心 19 项 Ops 语义。
- 不存储明文密钥/Cookie/凭据；批量操作与 `enqueue_and_wait` 必须受限于显式 `limit` / 超时上限。
