# M9-G 补充：校准 TS 端正式 Ops 全量路由回归

## Goal

正式激活七项 Dispatch 后，TS 原生全量路由试验仍按 29 个旧操作构造返回。测试应调用全部 36 项并验证真实闭合回执、请求体与挂载路径，不能放宽客户端拒绝校验。

## 验收

- [x] 依照正式 OpenAPI 遍历全部 36 项，校验七项 Dispatch 的读返回、写入请求、回执绑定、方法、挂载前缀和 ID 编码；不得跳过原 29 项。
- [x] 在实际发布入口构建后运行 `node --test test/ops.test.mjs`，再在隔离服务执行 TS `check-native.py ts --monitor`；不修改客户端或服务端校验。

## 交付与验证（2027-01-01）

- 正式契约启用后重跑 TS 全量，复现 `ops.test.mjs` 的全路由用例收到空对象，被浏览器客户端正确拒绝（TAP 第 259 项）。仅为新接口提供绑定计划 ID、版本、手动意图的返回及四个完整写体，按正式 36 项校验，其他用例和运行时代码未放宽。
- `npm run typecheck`、构建、`node --test test/ops.test.mjs` 7/7；独立 PG / Redis 环境 `check-native.py ts --monitor` 274 项、40 份报告和 3 份观测样本通过，零跳过。
- 规范：已有覆盖 — spec/v1/openapi.yaml 是路由清单，本补充让浏览器客户端回归实际覆盖其全量路径。
