# M4-G：TypeScript Redis 与恢复

## Goal

共享 Lua、原始权威路由、断线回退和安全回切。

## Acceptance Criteria

- [x] 真实 Redis 后端和运行时一致性、HTTP 验证通过
- [x] 断连、丢应答、领导权过期和回切排空故障断言通过

## 验收记录

真实 Redis、Worker、Fetch 和断线代理验证 C16/C24/C25/C26。Node 22.24 最终 145/145，无跳过，四后端 102 个适用场景；Bun 1.4.5 Redis、丢回执和恢复冒烟、独立 npm pack、浏览器无驱动导入验证。局部回退不做持久保证。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
