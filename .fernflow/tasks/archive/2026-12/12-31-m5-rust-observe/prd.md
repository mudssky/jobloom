# M5-C：Rust 运维扩展与宿主集成

## Goal

可选监控、SSE、Webhook 与清晰 feature 边界。

## Acceptance Criteria

- [x] 真实 Tower HTTP 与 SSE 有界、无未授权读取或高基数泄漏
- [x] Webhook 主动限制目标和重定向、有错误隔离，默认依赖不含网络驱动

## 验收记录

Tower HTTP 与 SSE、通知限制和脱敏专项 15 项，通过 fmt、Clippy、默认及 all features 检查。临时数据库复跑 check-native.py rust 102/102，零跳过。真实 HTTP、事件和告警样本经 check-extensions.py 与 Go 双向核验。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
