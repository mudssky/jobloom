# M0.5-E：Rust 参考实现与契约测试

## Goal

校准 Rust Memory、门面及能力接口，作为后端复用的参考实现。

## Acceptance Criteria

- [x] P0-02~06、08、11~12、P1-01/02/10 参考实现与回归通过
- [x] 覆盖执行中取消、死信重放、错误暴露、并发抢占及调度到期边界

## 验收记录

cargo fmt、RUSTFLAGS="-D warnings" cargo test --locked（21 个通用用例含 19 项 backend + C06/C22、14 个回归、1 个 doctest）、cargo clippy --all-targets -- -D warnings 通过。提供真实后端隔离工厂，不伪造 server clock。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
