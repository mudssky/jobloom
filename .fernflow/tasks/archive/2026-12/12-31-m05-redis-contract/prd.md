# M0.5-C：Redis 原子操作及降级协议

## Goal

P0-01/10。以同一组可运行的 Lua 和脚本线协议约束两套持久化实现。

## Acceptance Criteria

- [x] 明确 FailClosed、提交结果未知、归属及排空边界
- [x] 原子领取、续租、回收、批次、调度、选主及索引操作在隔离 Redis 验证

## 验收记录

在隔离 Redis 8 上执行 scripts/check-redis.py，10 组黑盒验证通过，含 8 客户端竞争、延迟提升、计数/顺序随机对照、CAS 与选主。脚本协议不代替后续 SDK 网络故障门禁。

规范：修订 — Redis 模型、失联降级和 dispatch.lua 纳入 spec/v1，SDK 只消费同一资源。
