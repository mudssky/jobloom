# JobLoom v0 多语言统一任务队列与定时调度路线图

以 `spec/v1` 为唯一公共行为和存储协议。M0.5 是 v0.1 发布前的前置批次，不改变五个正式里程碑的 ID 和版本；依赖以任务图为准。第二版原型获用户确认后开发正式 M3，不等于发布、部署或归档授权。没有执行的环境门禁必须显式报告。

## v0-1-rust-core

- M0.5-A 先冻结领域、故障边界和 SQL；B/C/D 分别交付 HTTP、Redis 脚本与一致性场景；E/F/G/H 校准参考实现和分发资源；I 验证本地与 CI 门禁。
- M1-A 先冻结 Rust 运行时和依赖，B/C/D 在独立文件边界实现 SQL、Redis、Ops。原 M1 任务对各能力的真实验收负责，不能以空 feature 或只跑 Memory 代替。
- 不在 v1 许诺外部副作用恰好一次；降级非持久且不跨实例接管；默认只读运维。

## v0-2-go-core-cli

Go 运行时先行，两类 SQL 和 Redis 随后独立验收，CLI 后接入，M2 集成验证双向读写与重启。零 CGO 产品门禁和 race 分开运行。只读 CLI 不要求业务注册表。

## v0-3-federated-webui

交互原型独立验收，Askify 回执决定正式 React 界面后续设计。正式嵌入与生产构建是原 M3 的交付，不因原型通过而标记完成。

## v0-4-python-ts-interop

补齐 Python、TS Worker 及 ASGI/Fetch 适配，扩展双向互操作矩阵。客户端和多后端基础 CI 不等待 M4。

## v0-5-observability-hardening

按成本和负载验证流式大批次、公平策略、留存、低基数指标、SSE/Webhook 与故障演练。原始业务载荷保护、所有权、租约与恢复正确性从第一版执行。

## v0-6-worker-ecosystem

面向「多语言独立 Worker 共享同一后端」场景的加性扩展（不引入 DAG 编排、不破坏 revision 0001 兼容性）：
- M6-A 先冻结 `spec/v1` revision `0002`（`workers` 在线注册与能力发现表、跨进程 `concurrency_key` 共享并发/间隔限流、只读 `GET /api/v1/workers` 与 Handler `phase`/结构化错误码契约）并同步分发资产；
- M6-B / M6-C / M6-D 按语言独立并行落地 Go、Python、TypeScript 与 Rust 实现；
- M6-E 交付 WebUI 只读 Workers 视图、跨语言（Go + Python/TS）真实数据库互操作回归测试与文档更新。

## v0-7-runtime-config-defaults

面向多后端资源效率与跨语言运行态热管控的加性扩展（`v0.3.0`）：
- 按存储后端（SQLite vs PostgreSQL）区分默认轮询与调度间隔，补齐 Python `PostgresBackend` 的 `LISTEN/NOTIFY` 实时唤醒；
- `spec/v1` revision `0003` 新增轻量 DB 驱动配置表（非敏感 JSON + `revision`），支持跨集群 `global_limit` / 单节点 `local_limit` 并发上限、`draining` 优雅停接活、业务分层默认配置及可选 Schema 注册校验（写时兜底校验 + UI 自动表单）；
- M7 核心能力落地后，同步重写英文/中文 README 与官网（`website/`），突出零中间件、跨语言多进程并发与差异化定位。

## v0-8-lightweight-durable-steps

远期探索（`v0.4.0+`，保持零独立编排 Server 与纯原生四语言库基因，天然覆盖 Agent 耐用运行底座）：
- 第一档：借鉴数据库检查点思路，以单张可选表支持 `step(key, fn)` 断点续跑（含可选 `max_steps` 护栏，面向高成本 AI/媒体任务防重复烧 Token 与防死循环）及声明式 `depends_on` 扇出汇聚；
- 第二档（按需评估）：引入 `waiting` 挂起态与 `signal` 外部事件唤醒，支撑长耗时人工审批与跨天休眠而不占用 Worker 并发槽位；并将 `signal` 扩展至 `running` 态轻量收件箱（`poll_signals()` 实现 Agent 运行中热转向）及可选的步骤/轨迹级只追加事件流（`jobloom_job_events` + `Last-Event-ID` 断点续传，不做逐 token 落库）。

## v0-9-ops-primitives-and-reliability

远期规划（`v0.5.0`，运维急救原语、调度边界语义与数据库工程加固）：
- 线上运维治理：队列级 / `job_type` 级一键暂停与恢复熔断、独立 Job 按条件批量 DLQ 重放与丢弃、按 `dedup_key` 反查与取消；
- 调度语义增强：单次执行硬超时 `execution_timeout` + PG `NOTIFY` 毫秒级取消广播、任务过期作废 `expires_at`（过时不候）、`dedup_key` 尾沿防抖合并与覆盖最新 payload（`debounce`/`replace`）、复用 `resource_limits` 的全集群共享 429 冷却（`cooldown_resource`）；
- 数据库多进程加固：内置 Leader-only 自动留存清理循环（Auto-Cleanup）、PG 同进程单条共享 `LISTEN` 连接复用与 `autovacuum` 运维防护、短任务同步等待结果原语（`enqueue_and_wait`）。

## v0-10-declarative-schedules-and-coordination

远期规划（`v0.6.0`，跨语言声明式定时派发、批收尾回调、多种队列模式与分布式协调）：
- 纯数据驱动的定时入队（Enqueue 型 Schedule，无需本地绑定回调）与动态注销/墓碑生命周期，打通跨语言控制面；
- 复用现有 `generation` fencing 选主表暴露通用分布式租约/互斥锁公共原语（`AcquireLease` / `RunAsLeader`）；
- 批任务 `submit_run` 支持 `on_finish` 终态汇总回调任务（随最后成员完成在同事务原子入队）；
- **多种队列调度与领取模式（Queue Dispatch Modes）**：跨队列支持 `strict` / `round_robin` / `weighted`；单队列内支持 `priority_fifo`、`fair_by_key` / `fair_by_type`（含队列级默认每分组软并发上限，根治同类任务/大户挤占）与 `lifo`（配合 `expires_at` 削峰）；同 `concurrency_key` 支持 `strict_fifo` 严格串行防超车（面向 Agent 会话与实体有序流）。

## 明确不做（长期红线）

- 不做重型可视化 DAG / 低代码工作流编排平台（守住轻量 `step` + `depends_on` 边界）；
- 不托管明文凭据 / Secret / Cookie；
- 不做 Kafka 型高扇出事件广播总线或容器编排扩缩容；
- 不承诺跨外部系统的强一致 Exactly-Once（始终保持 `at-least-once` + 幂等/Fencing 契约）。

## 后端与界面分轨

后端与界面独立推进。M4/M5 的后端批次使用 `task plan --scope backend --next`，以已验收的 M2 为依赖；版本号与发布次序不变。第二版原型已确认，M3 的 React 控制台、嵌入与集成按 frontend 范围推进；后端任务不修改 webui/，Rust 与 CI 共享文件按顺序处理。
