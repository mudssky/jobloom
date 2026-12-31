# M4-F：Python Redis 与恢复

## Goal

共享 Lua、原始权威路由、断线回退和安全回切。

## Acceptance Criteria

- [x] 真实 Redis 后端和运行时一致性、HTTP 验证通过
- [x] 断连、丢应答、领导权过期和回切排空故障断言通过

## 验收记录

使用 Redis 8.2 临时实例、断线代理和真实 NOSCRIPT 语义。Python 3.12 最终全量 190 passed、0 skip，102 个适用后端场景含 Redis 28 个，覆盖 18 个 ASGI 路由；redis-py 5.2.0 最低版本 46 项。主线还在 3.10.22 真实 PostgreSQL / Redis 跑过 188 项，新增项以 M4 集成为准。独立 wheel 和 Ruff 已通过。int64 极限取消差异纳入 M5-D 与各 SDK 加固。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
