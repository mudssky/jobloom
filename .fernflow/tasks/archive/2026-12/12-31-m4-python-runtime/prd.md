# M4-B：Python Memory、Worker、装饰器与 ASGI

## Goal

提供异步门面、声明及注册、重试租约/调度/速率和缓存、独立 ASGI 3.0 及可复用原生测试。

## Acceptance Criteria

- [x] Memory 覆盖全部适用后端/运行时/HTTP 场景
- [x] 装饰器、时区与关停、无业务注册表和读写隔离、TTY 与普通进度输出有测试
- [x] 不安装存储驱动可独立导入及打包

## 验收记录

3.10.22 无网容器和 3.12.14 均实跑 58 项全部通过；含 24 个适用 C01–C29 场景、ASGI 全 18 操作、读写与脱敏边界、TTY/非 TTY、装饰器、租约失效和有界关停。ruff check 和 format --check 通过。实际 wheel 解包核对三份资源，无依赖安装及 README 示例已运行，另实测 Starlette 嵌套挂载与分页、编码和鉴权。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
