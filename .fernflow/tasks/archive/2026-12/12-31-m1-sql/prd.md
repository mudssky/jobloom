# M1-B：Rust SQLite 和 PostgreSQL

## Goal

按权威 DDL 交付 sqlx 后端、事务入队、迁移与领导权。

## Acceptance Criteria

- [x] SQLite 多连接/WAL、锁竞争、原子领取、事务及迁移验证
- [x] PostgreSQL SKIP LOCKED、隔离、通知和失锁接管在真实实例验证

首轮两种真实 SQL 后端均在 C15 暴露耗时缓存读取挤占 pacing 间隔的问题。必须在缓存读取之后、实际处理器调用之前计算下一次允许启动的时间；不降低测试阈值。

## 验收记录

临时 SQLite 和 PostgreSQL 17 分别通过 26/25 项，包含 22 个共同用例、宿主事务回滚、BUSY_SNAPSHOT、独立命名、校验和漂移、提权竞争、8 个竞争消费者限额、SKIP LOCKED 及事务后通知、同一租约表跨会话接管。Clippy 分 feature 通过；C15 修复后两端连跑三轮通过。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
