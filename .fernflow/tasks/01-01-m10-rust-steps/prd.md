# M10-D：Rust 步骤存档与续跑

## Goal

在 Rust SDK 的四种后端实现Handler 步骤复用、受租约约束的提交、限额、清理与安全投影，同步可选的 HTTP/Tower 适配并验证原生矩阵。

## Requirements

- 设计惰性异步闭包边界，命中时不得构造或执行有副作用的工作；覆盖 serde 解码失败、future 取消和跨尝试的存储保护。
- 执行父项的版本化复用、失主拒写、重放与克隆隔离、存档限额和随 Job 清理场景；不引入新 Job 状态。
- 保持默认 memory；SQL、Redis、HTTP/Tower、Axum 和 WebUI 不可成为默认依赖。

## Verification Strategy

在 `rust/` 以默认特性执行 `cargo test --locked --all-targets`，并按验证指南跑全特性 clippy。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py rust --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 命中兼容结果不调用闭包，格式不兼容不会静默重跑；取消与抢占后无越权写入，清理后无残留。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-02）

- Rust 在既有执行上下文上共享惰性步骤、不可变租约及同键防重入；闭包取消释放占用，返回后的上下文失效。校验嵌套值、整数精度、负零、重复字段和反序列化后丢字段，拒绝静默变更。四后端实现原子读写、重试复用、复制隔离和清理；Tower 只投影经授权的元数据。
- 默认 129 项，SQLite + Axum 244 项，文档 5 项；fmt、全特性 clippy `-D warnings` 通过。隔离四后端原生 320 项 / 47 套（74/80/82/84），含 C77–88 的 46 个组合，无跳过；3 份监控样本通过。真实 SQL COMMIT 与 Redis 回执丢失、宽整数、升级、容量竞争通过。C85 每后端 8 个普通任务无步骤调用，8 个单步骤任务各产生一次读取和一次提交。
- 规范：沿用 spec/v1 和已有可选 trait 边界；未改变默认 memory、驱动和 HTTP 依赖范围。
