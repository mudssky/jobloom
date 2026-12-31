# M5：Rust 留存、公平调度与运行时加固

## Goal

保留严格优先级默认行为，按配置启用公平队列、分块导入、缓存合并和终态留存；Python/TS 补齐可选监控协议。

## Acceptance Criteria

- [x] 四后端留存保护与主动清理测试通过
- [x] 公平轮询、批次边界与缓存并发行为可验证
- [x] 原有语义回归及监控安全检查通过

## 边界复核

- [x] 对照最新契约验证 int64 最大 fencing token 仍可取消且不回绕，拒绝旧 owner 和溢出领取。

## 验收记录

四后端可选 RetentionStore、RuntimeOptions.fair_queues、enqueue_chunks、JobOptions.coalesce_cache 及最大令牌边界已覆盖，保留 Redis 不确定写入及本机隔离。默认 60 项、全 feature doctest 4 项、两轮实库全 feature 场景矩阵各 102/102（16 套件无跳过），默认与全 feature Clippy -D warnings、格式与差异检查均通过。README 明示完整结构体字面量的新增字段与 ..Default::default()。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
