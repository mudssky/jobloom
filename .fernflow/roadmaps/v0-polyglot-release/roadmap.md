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

远期探索（`v0.4.0+`，保持零独立编排 Server 与纯原生四语言库基因）：
- 第一档：借鉴数据库检查点思路，以单张可选表支持 `step(key, fn)` 断点续跑（面向高成本 AI/媒体任务防重复执行）及声明式 `depends_on` 扇出汇聚；
- 第二档（按需评估）：引入 `waiting` 挂起态与 `signal` 外部事件唤醒，支撑长耗时人工审批与跨天休眠而不占用 Worker 并发槽位。

## 后端与界面分轨

后端与界面独立推进。M4/M5 的后端批次使用 `task plan --scope backend --next`，以已验收的 M2 为依赖；版本号与发布次序不变。第二版原型已确认，M3 的 React 控制台、嵌入与集成按 frontend 范围推进；后端任务不修改 webui/，Rust 与 CI 共享文件按顺序处理。
