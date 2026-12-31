# M5：Python 留存、公平调度与运行时加固

## Goal

保留严格优先级默认行为，按配置启用公平队列、分块导入、缓存合并和终态留存；Python/TS 补齐可选监控协议。

## Acceptance Criteria

- [x] 四后端留存保护与主动清理测试通过
- [x] 公平轮询、批次边界与缓存并发行为可验证
- [x] 原有语义回归及监控安全检查通过

## 边界复核

- [x] 对照最新契约验证 int64 最大 fencing token 仍可取消且不回绕，拒绝旧 owner 和溢出领取。

## 验收记录

四后端可选 cleanup、并发整组保护、轮询、enqueue_chunks、合并填充及最大令牌回归通过；ASGI 独立鉴权、七类指标、SSE、Webhook 和脱敏已实现。核心无必需依赖；Webhook 使用可选 HTTPX。Python 3.12 实库 252 项无跳过，Ruff、隔离 wheel 及源代码的三份真实样本校验通过，另验 HTTPX 0.27/0.29。Python 3.10 在共用 PG 测试容器内存耗尽中断后，以全新 scripts/test-services.sh 实例重新运行 252/252 通过。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
