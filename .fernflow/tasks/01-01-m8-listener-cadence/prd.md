# M8-F 补充：对齐 TypeScript PostgreSQL 监听后的兜底轮询

## Goal

M8 启用 PostgreSQL LISTEN 后仍沿用 1 秒轮询，需遵循 Spec v1 已有默认值并以真实数据库回归。

## 验收

父项复核 M8 多语言一致性时发现。只修复启用新监听能力时的现有契约偏差，不扩大注册接口，不改发布版本。

- [x] 隔离 PostgreSQL 复现，监听连接默认轮询 2 秒，普通连接仍为 1 秒，显式间隔优先。
- [x] TypeScript 原生、浏览器入口、WebUI 资源一致性和跨语言互操作复验通过。
