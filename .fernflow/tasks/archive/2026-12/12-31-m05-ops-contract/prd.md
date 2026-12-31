# M0.5-B：Ops 安全投影和 HTTP 契约

## Goal

P0-13、P1-04/11。为联邦运维定义安全默认值、只读和控制权限，补齐 API。

## Acceptance Criteria

- [x] 所有写操作标明权限与错误，默认读模型不含原始载荷
- [x] 分页、过滤、历史、队列统计、重放及响应类型完整，引用可解析

## 验收记录

OpenAPI 3.1 的 18 个操作、25 份 Schema 已通过 openapi-spec-validator，另核验引用、封闭投影、游标、错误和批量重放的合法/非法输入。

规范：修订 — 权限、错误与安全读模型直接维护在 spec/v1/openapi.yaml 和 ops.md。
