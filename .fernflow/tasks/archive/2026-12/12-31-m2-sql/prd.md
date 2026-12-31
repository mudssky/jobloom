# M2-B：Go SQLite 与 PostgreSQL

## Goal

基于 modernc SQLite、pgx 同构 SQL 后端及 Leader。

## Acceptance Criteria

- [x] SQLite 事务与命名隔离可验证
- [x] PG 并发领取、断连 Lost 和接管有真实集成测试

## 互操作与故障验收细化

- 内部共享 SQL 层处理 PostgreSQL 的毫秒 TIMESTAMPTZ/JSONB 和 SQLite 的 UTC 毫秒/JSON 文本；不得用全表快照模拟存储，写操作使用有界事务。PG 按 Run → Job → Attempt 加锁，领取 SKIP LOCKED；回收按父项、ID 排序且有界等待，锁后重查时钟。
- 与 Rust 共用 revision 0001 原始字节校验、命名空间迁移锁与通知频道，幂等启动，拒绝旧表、未知版本和漂移。显式只读模式不建表、不启 WAL、不启动后台任务。导出 SQL 能独立初始化新命名空间并记录同一修订。
- 事务内入队只借用调用方的事务。验证回滚、提交、SQLite 过期快照与 PG 并发、通知、专用会话丢失后 Lost 及租约代次接管。

## 验收记录

Go 1.24.13 纯 Go 和 race 分别在新容器运行，SQLite 39 项、PG 47 项（含父项）全绿无 skip。PG 实测 C24 断开专属选主会话、接管、65 行锁跨页领取、单连接池、通知断连与恢复、租约漂移。SQLite 实测 C27 过期快照、BUSY 写锁、连接隔离、跨块原子性；另用非 WAL 宿主复现 COMMIT 忙后暴露未提交行，现固定物理连接直至确认回滚，不重试未知提交。离线 SQL、校验和恢复、读写隔离和命名验证均通过。未对代理池或静默网络分区做现场演练。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
