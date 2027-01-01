# M10 规划：声明式跨语言定时派发、批终态回调与分布式协调原语

> 状态：远期规划（`planning`，排期在 M9 之后的 `v0.6.0`）。当前阶段保留设计脉络与范围边界，不改动 `spec/v1` 或现有代码。

## 背景与目标

在多语言异构部署（例如 Go/TS 控制面 + Python/Rust 执行 Worker）与多租户高并发共享数据库场景下，除了基础队列与运维控制外，还存在四类高频跨进程协调诉求：控制面无本地回调的定时投递、批任务终态自动收尾、业务级通用分布式互斥锁、以及多租户公平防饿死。本里程碑将这些能力在不引入外部中间件的前提下收口至数据库存储层。

## 规划范围

### 1. 纯数据驱动的定时派发（Enqueue 型 Schedule）与动态注销
- 支持声明式 Schedule 模式：定时到达时无需在调度进程注册本地 Handler，由存储层/调度器在发生点 CAS 事务内**直接原子入队目标任务**（指定 `queue`、`job_type`、`payload_json`、`priority`、`dedup_key` 模板等），彻底解耦控制面与异构语言执行面；
- 补齐动态计划的**显式注销 / 软删除墓碑生命周期**（保持修订号递增与历史可审计，避免同名重建覆盖旧版本约束），支持通过 Ops API / WebUI 动态创建与下线跨语言定时任务。

### 2. 通用分布式租约 / 互斥锁原语（`AcquireLease` / `RunAsLeader`）
- 将 JobLoom 内部已验证的带单调 `generation`（fencing）Leader 选主与续租机制抽象为公共原语：
  - `AcquireLease(name, ttl)` / `RenewLease` / `ReleaseLease`（返回受 fencing 保护的 `generation`）；
  - `RunAsLeader(name, opts, fn)`（自动续租并在失去租约时通过 `ctx` 通知回调退出）。
- 覆盖“多实例共享数据库，仅允许单实例维持长连接、跑巡检或独占同步外部资源”的通用场景，免除额外引入 etcd / Redis 锁的运维负担。

### 3. 批任务终态回调（Run Finalizer Job）
- `submit_run` 支持声明可选 `on_finish` 收尾任务定义（支持按终态条件触发，如全部完成或含部分失败）；
- 当 `Run` 的最后一个成员进入终态并驱动 `Run` 原子落入终态时，在**同一存储事务内**原子入队该收尾任务，避免业务轮询 Run 状态或为上千成员声明庞大的 `depends_on` 列表。

### 4. 多种队列调度与领取模式（Queue Dispatch Modes，解决同类任务/大户挤占）
将调度策略按三个正交维度显式建模，避免在 SQL 侧引入全表扫描的前提下覆盖多场景防挤占与有序性需求：
- **维度 A · 跨队列领取模式（Worker 消费多队列时）**：
  - `strict`（严格优先级）：按队列声明顺序消费，高优队列清空前不消费低优队列；
  - `round_robin`（均等轮转，沿用现有 `Fair queue rotation`）：多队列共享轮转游标均衡消费；
  - `weighted`（加权公平，推荐多队列生产默认）：为队列配置权重（如 `critical: 6, default: 3, bulk: 1`），通过平滑加权轮转保证高优占大头且低优永不饿死。
- **维度 B · 单队列内部防挤占模式（解决大量同类任务/单租户塞爆队列）**：
  - `priority_fifo`（默认）：严格 `priority DESC, run_at ASC, id ASC`，零额外开销、吞吐最高；
  - `fair_by_key` / `fair_by_type`（防饿死公平轮转 / Least-Active）：支持按 `fairness_key`（如 `tenant_id` / 站点 ID，未显式指定时可按 `job_type` 分组）在活跃分组间轮转或优先领取当前 `running` 数最少的分组，查询复杂度仅随活跃分组数而非总积压行数增长；同时支持**队列级默认每分组软并发上限**（如 `default_per_key_limit` / `default_per_type_limit`），即便某类任务瞬间灌入 10 万条且未逐个登记 `resource_limits`，也自动封顶其并发占用、保留槽位给其他类型任务；
  - `lifo`（后进先出）：面向实时行情、缓存刷新等“越新越有价值”的任务，在队列积压时优先消费最新任务，配合 M9 的 `expires_at` 实现优雅削峰。
- **维度 C · 同 Key 顺序与并发模式（`concurrency_key` 扩展）**：
  - 保留现有 `concurrent` / `serial_skip` 语义；
  - 新增可选 `strict_fifo`（严格串行防超车）：只要同 `concurrency_key`（如 Agent `session_id` 或同一实体的变更流）下存在更早的 `running` 或 `retry_wait` 任务，后续任务禁止抢跑，彻底避免前序任务短暂失败退避期间引发的乱序执行。

## 非目标与边界

- 依然不做重型中心化编排 Server、可视化低代码 DAG 平台或 Kafka 型高扇出事件广播流。
- 分布式租约仅提供数据库权威下的 `at-most-one` 租约与 `generation` fencing，要求下游写入自行核对 fencing token，不承诺绕过时钟漂移或网络分区后的外部副作用恰好一次。
- 不托管明文 Secret / 凭据；所有动态定时任务 `payload` 沿用现有脱敏与权限红线。
