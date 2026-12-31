# M1-D：Rust OpsService 与可选 HTTP 适配器

## Goal

对齐 OpenAPI，核心库不依赖 Web 框架。

## Acceptance Criteria

- [x] 只读、授权、投影、错误和分页有测试
- [x] 默认和可选 http-service、axum 均通过构建

## 验收记录

Rust Tower 及可选 Axum 测试已验证；18 个路由，默认只读与权限隔离。11 个集成测试含四种存储的 C29 验证；宿主提供可信身份和 CSRF 校验。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
