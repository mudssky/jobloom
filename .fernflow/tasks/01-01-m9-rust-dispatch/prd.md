# M9-D：Rust 定时入队、批收尾与队列选择

## Goal

在 Rust SDK 的四种后端实现声明式投递、墓碑、按终态代次收尾与本地队列策略，同步可选的 HTTP/Tower 适配并验证原生矩阵。

## Requirements

- 将 `runtime/scheduler.rs` 的全表读取替换为有界到期查询；空页不影响 Leader 续任，保留 Ops 完整列表。
- 让 `runtime/scheduler.rs` 在无本地回调时按派发目标工作。存储层处理全部终态入口；不启动额外的 Tokio 调度服务，领取游标只在本运行时共享。
- 执行父项的发生点竞争、墓碑、终态代次及三种跨队列策略场景，覆盖暂停、无匹配类型、配额饱和和存储错误。
- 保持默认 memory；SQL、Redis、HTTP/Tower、Axum 和 WebUI 不可成为默认依赖。

## Verification Strategy

在 `rust/` 以默认特性执行 `cargo test --locked --all-targets`，并按验证指南跑全特性 clippy。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py rust --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 验证旧 Leader、断连后提交未知、批次取消与最后成员抢写；默认内存路径与可选 HTTP 的语义一致。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-01）

- 交付 Rust 可选派发与收尾、独立续任、有界 seek、三种队列策略、HTTP/Tower 和相应示例。保持默认 Memory 和可选驱动边界。SQL 直接绑定既有业务 JSON，验证 31 位整数、25 位小数；PG 在声明和配置收尾时预检 JSONB，避免结算时卡住。
- fmt、默认 113、SQLite/Axum 214、文档测试 4、全特性 clippy 均通过。隔离服务 `check-native.py rust --monitor` 274 项 / 40 套件，Memory 64、SQLite 68、PostgreSQL 70、Redis 72，零跳过，另 3 份监控样本。C63 共 4162 行，依次 64/2/64/0 条，每轮一页；验证 TTL 等值、最后一个 Leader 回调移除后的接管、三个持久后端提交后丢回复、旧版 Redis 脚本 16/16/3 升级、C73 共享 21 项拒绝均无写入。
- 规范：已有覆盖 — 契约与原生矩阵已同步；启用现有 serde_json 的 raw_value，无新增依赖。真实历史 SQL SDK 及语言交换在父项另验。
