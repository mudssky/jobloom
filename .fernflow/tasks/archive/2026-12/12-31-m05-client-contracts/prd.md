# M0.5-G：前置 TS Ops Client 与 Python 契约

## Goal

P1-04/10，先交付 M3 需要的浏览器安全客户端，不提前开发 M4 Worker。

## Acceptance Criteria

- [x] 覆盖 OpenAPI 操作、稳定类型化错误和独立打包测试
- [x] Python 契约、命名校验、类型及独立构建通过

## 验收记录

TS 类型检查与 4 个 Node 测试通过，逐一对齐 18 个 operationId、分页、凭据、错误与精度；独立 npm pack 有 JS 和声明。Python sdist → wheel → 隔离安装、pytest 3 项、ruff 通过。这里只实现浏览器 Ops Client 与 Python 契约，非 M4 Worker。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
