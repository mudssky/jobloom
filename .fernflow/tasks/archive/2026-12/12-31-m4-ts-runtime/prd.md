# M4-C：TypeScript Memory、Worker 与 Fetch 服务入口

## Goal

保留原有浏览器客户端，补齐原生异步执行、可取消租约、日历、调度和标准 Fetch 管理层。

## Acceptance Criteria

- [x] Memory 覆盖全部适用后端/运行时/HTTP 场景
- [x] 浏览器主入口无 Node 和驱动运行时依赖，Worker 使用独立子路径
- [x] 类型检查、测试和打包通过

## 验收记录

Memory 24 个适用 C01–C29 场景均已对照实际 test runner 结果；包含 18 个 Fetch 操作、授权和安全投影、租约丢失、资源门限、时区、并发和关停在内的 45 个 Node 22.24/24 测试全部通过。类型检查、实际 npm pack、解包后独立导入通过。Bun 1.4 的 Worker、续租、Fetch、时区冒烟和 Hono 嵌套挂载已实跑，未宣称 Bun 跑过完整向量。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
