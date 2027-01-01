# M9-G 补充：校准 TS 端正式 Ops 全量路由回归

## Goal

正式激活七项 Dispatch 后，TS 原生全量路由试验仍按 29 个旧操作构造返回。测试应调用全部 36 项并验证真实闭合回执、请求体与挂载路径，不能放宽客户端拒绝校验。

## 验收

- [x] 依照正式 OpenAPI 遍历全部 36 项，校验七项 Dispatch 的读返回、写入请求、回执绑定、方法、挂载前缀和 ID 编码；不得跳过原 29 项。
- [x] 在实际发布入口构建后运行 `node --test test/ops.test.mjs`，再在隔离服务执行 TS `check-native.py ts --monitor`；不修改客户端或服务端校验。
