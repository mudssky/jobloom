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

## 交付与验证（2027-01-01）

- 完成四后端、Tokio 协作取消、缓存等待、受保护重放、独立维护、PG 复用监听和可选 HTTP/Tower 适配。PG 170 资源键实测 14 条事务内语句（设限额后 15），SQLite 7/8 条。C56 原生使用真实旧布局夹具。
- cargo fmt --all --check、默认 96 项、sqlite,axum 173 项、全特性 doc 4 项、Clippy -D warnings 通过。最终共享 Lua 后，隔离四后端 --monitor 通过 196 项 / 33 套件、零跳过，3 个监控样本通过。
- 规范：已有覆盖 — 默认 Memory 的特性边界和验收命令由接入指南与既有门禁保证；跨语言复验留在父任务。
