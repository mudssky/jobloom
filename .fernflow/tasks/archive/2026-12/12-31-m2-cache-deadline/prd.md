# M2-E：统一 Redis 缓存精确到期语义

## Goal

最终独立回归暴露 Redis 在 PTTL=0 的一毫秒仍可能返回值。作为既有 M2 的回归修复，统一四后端有效期判断，不推进正式 M3。

## Acceptance Criteria

- [x] 到达期限立即 miss，未到期的 JSON null 仍是有效缓存内容
- [x] 真实 Redis 边界复现与双 SDK 重新验证通过

## 验收记录

真实 Redis 8.2.9 原脚本在截止毫秒 PTTL=0 时 16/16 仍命中；按 PEXPIRETIME 与 Redis TIME 进行排他判断后 100/100 正确未命中。包含 EVAL_RO、无过期 JSON null 的 11 项脚本验证连续六轮通过，全新容器另跑通过。重跑三种存储上 Rust/Go 双向 C30、Rust 原生/Go 零 CGO/Go race 各 102 个适用组合，54 份证据通过，Rust 包和两 SDK 内嵌 Lua 与权威文件逐字节一致。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
