# M4-E：TypeScript SQLite / PostgreSQL 持久化

## Goal

可选 Node/Bun SQLite 和 PG 适配，精确 64 位、事务入队和原子控制。

## Acceptance Criteria

- [x] 真实 SQLite、PG 适用场景通过，含 C27/C24 与外部事务
- [x] 独立驱动子路径不引入浏览器入口

## 验收记录

Node 22.24.0 用真实 PostgreSQL 17、SQLite 与 Memory 110 passed，无跳过；类型检查、Bun 1.4.5 两个 SQL 后端以及 npm pack 消费端验证。覆盖 C24、C27、锁跳过、事务、精确 64 位与独立驱动导出。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
