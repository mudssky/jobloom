# JobLoom v0 多语言统一任务队列与定时调度路线图

以 [spec/v1](../../../spec/v1/README.md) 为公共行为和存储协议的唯一依据。里程碑编号标识工作顺序，目标版本是规划，不改写历史里程碑，也不等同于组件标签或存储修订。M0.5 是 M1 的前置批次。

**当前进度**：M8 队列治理、M9 定时投递与批收尾、M10 单任务断点续跑均已验收归档。M11 完成设计评审，暂缓实现 DAG。验收不代表已经发布或部署。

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

## v0-8-ops-primitives-and-reliability

**M8 · v0.4.0 · [队列治理与生产可靠性](../../tasks/archive/2027-01/01-01-ops-primitives-and-db-reliability/prd.md)**

- [首次评审：领取保护与恢复契约](../../tasks/archive/2027-01/01-01-m8-governance-contract/prd.md)。先做领取保护：暂停队列或队列内指定类型、共享 429 冷却、执行截止与过期作废。在途任务有明确的结算规则，其他资源仍能继续消费。
- 再做恢复工具：独立死信筛选及有界重放、按业务去重键安全取消、可选单点清理（含离线 Worker 留存）与 PostgreSQL 通知复用。默认只读，运维接口不返回原始业务数据。
- 验收重点：同一队列里站点 A 被限流时，扫描窗口外的站点 B 也能被领取。统一调整配额时的时间门槛和批量领取锁序；通知丢失、旧 Worker 迟到或维护节点切换都不破坏存储约束。

## v0-9-declarative-schedules-and-coordination

**M9 · v0.5.0 · [定时入队、批收尾与多队列领取](../../tasks/archive/2027-01/01-01-declarative-schedules-and-coordination/prd.md)**

- 声明式 Schedule 可以不绑定本地业务回调，投递与执行分别记录；动态注销保留版本墓碑。先用 Run 的 `on_finish` 支持一批任务汇总，避免为简单收尾建图。
- 调度器按存储时钟有界查询到期计划，不再每轮读取完整运维列表；保证异构回调和 Leader 续任的既有边界。
- 多队列先支持单个运行时的 `strict`、`round_robin`、`weighted`。沿用 M8 的领取约束，不改变单队列默认顺序，不承诺跨实例严格公平。
- 验收重点：两个调度器争抢同一发生点只投递一次；同一个 Run 经死信重试重新结束后，收尾任务可按终态代次区分。

## v0-10-lightweight-durable-steps

**M10 · v0.6.0 · [单个 Job 内的步骤检查点](../../tasks/archive/2027-01/01-01-lightweight-durable-steps-and-deps/prd.md)**

- 只交付 Handler 内的 `step(key, fn)`、版本与容量限制、失主拒写、随 Job 清理和脱敏时间线。不新增 Job 状态，也不把普通任务放进回放引擎。
- 验收重点：换语言接管同一 Job 时能复用已提交的兼容结果；旧尝试不能覆盖结果，克隆的新 Job 不继承步骤。外部调用成功但尚未存档的窗口仍需要业务幂等。

## v0-11-bounded-dag

**M11 · [有界静态 DAG 设计评审](../../tasks/archive/2027-01/01-01-m11-bounded-dag-review/prd.md) · 暂缓实现，不绑定版本**

- 仅在单次提交、同一存储命名空间内评估有限的静态 `depends_on`。先证明 Run 收尾和单 Job 步骤无法替代，再评审图规模、原子解锁、失败传播及每次存储操作的成本。
- **代码定义工作流，WebUI 只读展示执行过程。** 若推进 DAG，首版须提供每次执行的依赖图，能看出哪些节点尚未入队、在等谁、失败影响哪些下游，并能查看关联 Job 详情。不做拖拽编排器。
- [评审结论](../../../docs/design/bounded-dag.md)：当前优先使用 Job 步骤、Run 收尾和宿主事务。出现需要不同 Worker 独立重试、只汇聚指定前置的实际场景时再议，不安排 SDK 和执行图开发。

## 排期与验收

M8–M10 采用相同的交付顺序：**A 协议与一致性场景（评审）→ B 存储与分发 → C–F 四语言 SDK 及各自 Ops 适配 → G 控制台与嵌入 → 父任务跨语言验收（里程碑评审）**。依赖、写入范围和检查点以 FernFlow 任务记录为准。

- A 阶段确定场景和证据要求，B 阶段落地 SQL / Lua 与分发资产；原生适配完成前不降低测试门槛，也不把中间产物作为可发布版本。
- 先证明新旧版本能否混用。旧消费者若能绕开新约束，须明确隔离、排空、升级、启用及回滚顺序；不把新增字段等同于可滚动升级。
- 在 [验证指南](../../../docs/verification.md) 的现有门禁上增加对应行为测试。向量检查、SDK 对各后端的实跑和跨语言互操作分别留证，跳过项单列。协议副本与嵌入资源由同步脚本生成。
- 继续遵守宿主隔离、租约与 fencing。共享控制不得降级到本地内存，不托管明文凭据，不承诺外部副作用恰好一次。

## 后续候选（不阻塞当前版本）

| 能力 | 再排期的条件 |
| --- | --- |
| 批量丢弃死信、`debounce` / `replace`、`enqueue_and_wait` | 明确不可逆操作授权与回执、输入不可变边界及有界等待的结果权限。 |
| `fair_by_key` / `fair_by_type`、分组软配额、`strict_fifo`、`lifo` | 先拿真实积压负载验证索引和尾延迟；严格有序需定义入队序号及延迟、退避、取消时的队头规则。 |
| `AcquireLease` / `RunAsLeader` | 先验证现有 LeaderGuard 无法满足的宿主场景；不另建通用分布式锁服务。 |
| `waiting` / `signal`、`poll_signals()`、可续传轨迹事件 | 分别评估长期释放槽位、运行中指令与事件留存需要；若需 `Last-Event-ID` 则独立定义可回放接口，不改变现有无回放 SSE，不逐 token 持久化。 |

不做无限动态扩图、低代码工作流平台、独立编排服务、通用广播总线或容器扩缩容。
