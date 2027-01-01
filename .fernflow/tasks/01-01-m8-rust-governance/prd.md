# M8-D：Rust 生产治理与恢复

## Goal

在 Rust SDK 的四种后端实现领取保护、超时/过期、死信治理和单点维护，同步可选的 HTTP/Tower 适配并验证原生矩阵。

## Requirements

- 在 SQL 多键领取验证反向队列锁序，Memory/SQL 复用 Worker 离线投影及过滤，在维护事务内复核到期。
- 在 `backend/sql/queue.rs` 等领取路径独立检查冷却时间；将执行截止与 Tokio 取消关联，避免丢弃 future 后登记错误成功或泄漏维护任务。
- 执行父项的暂停/恢复、冷却、执行截止、过期、按键取消、有限重放、自动维护和 PG 通知场景。关闭新配置时保留原行为。
- 保持默认 memory；SQL、Redis、HTTP/Tower、Axum 和 WebUI 不可成为默认依赖。

## Verification Strategy

在 `rust/` 以默认特性执行 `cargo test --locked --all-targets`，并按验证指南跑全特性 clippy。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py rust --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 仅配置并发上限的资源仍可冷却；通知中断、任务取消、超时和租约回收竞争不产生二次结算。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。
