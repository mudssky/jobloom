# M5-A：运维扩展与清理边界

## Goal

明确 opt-in 指标、事件、Webhook 数据边界、分批清理与调度扩展；不改变现有 18 项 Ops 或实现 UI。

## Acceptance Criteria

- [x] 权限、低基数、脱敏、慢消费者和 HTTP/投递失败约定可验
- [x] 明确终态清理保留窗、限量、原子组与公平策略默认关闭

## 验收记录

监控 OpenAPI 扩展独立于核心 18 个操作，两份 OpenAPI 3.1 校验通过。check-extensions.py 检查授权、事件形状与完整样本，已用合成的 metrics/SSE/alert 正例及多余标签、直方图不一致、私有数据等反例验证拒绝路径。真实导出样本留到各语言实现。留存协议明确缺省保护、交叠时间窗、整组上限，公平轮询、分块原子和合并缓存均为可选扩展。

规范：已修订 — spec/v1/observability.md、ops-extensions.yaml 与 retention.md 是行为标准；脚本负责样本与协议回归。
