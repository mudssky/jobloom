# M5-B：Go 运维扩展与宿主集成

## Goal

Go 低基数指标、SSE、Webhook、脱敏及最小观察事件。

## Acceptance Criteria

- [x] 真实 HTTP 和 SSE 具备鉴权和有限标签，宿主无需框架
- [x] Webhook 错误、退出和隐私测试，race 和无 CGO 验证通过

## 验收记录

Go 1.24.13 的 net/http、SSE、Webhook、鉴权和脱敏测试、vet、零 CGO 和 race 通过。监控专项连续 8 轮 race；临时服务完整矩阵 102/102，零跳过。三份真实样本与 Rust 逐字节一致，通过共享 check-extensions.py。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
