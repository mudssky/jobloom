# M1-A：Rust Worker、Scheduler 与 Reconciler

## Goal

落实心跳、取消、策略和调度循环；覆盖失去所有权及混合类型。

## Acceptance Criteria

- [x] 长任务自动续租、按空闲槽位领取、错误回传，策略及优雅停机测试通过
- [x] Cron、时区、CAS 和 Leader 生命周期有可检验行为

## 设计依据

隔离验证发现 croner 5.1.3 直接以 America/New_York 时区计算 2025-03-09 的 02:30，返回 03:00 而非跳过。先求无时区的本地候选时间，再用 IANA 解析；不存在时继续，重复取较早 UTC 且必须严格晚于游标。重复小时第二段不要再次派发。增加该例与秋季回退回归。

运行时批同时准备可选依赖及模块注册，便于后续存储/HTTP 实现按独立文件范围验证，避免在并行批重复编辑依赖清单。

## 验收记录

默认 42 项 + doctest、cargo clippy --all-targets -- -D warnings、cargo fmt --check 通过。覆盖自动续租、失租取消、限流/缓存、关停排空与超时、两个调度节点、Cron DST 和固定周期合并。croner 的 DST 空档默认按 03:00 处理，现已按本地候选过滤到下一有效日期。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
