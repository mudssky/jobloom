# M4-D：Python SQLite / PostgreSQL 持久化

## Goal

可选 aiosqlite、psycopg，事务内入队、迁移、命名隔离与并发领取。

## Acceptance Criteria

- [x] 真实 SQLite、PG 适用场景通过，含 C27/C24 与外部事务
- [x] 数据库驱动可选且不会被主包强制引入

## 验收记录

Python 3.12.14 在临时 PostgreSQL 17、SQLite 和 Memory 上全套 142 passed，ruff 通过。含 C24 真断连、C27、外部事务、并发首次迁移/忙锁、命名隔离；Python 3.10 基础与 SQLite 100 项及 wheel 验证，主包不强依赖数据库驱动。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
