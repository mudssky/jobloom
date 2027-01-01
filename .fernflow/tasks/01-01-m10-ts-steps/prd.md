# M10-F：TypeScript 步骤存档与续跑

## Goal

在 TypeScript SDK 的四种后端实现Handler 步骤复用、受租约约束的提交、限额、清理与安全投影，同步 Fetch 适配和浏览器客户端并验证原生矩阵。

## Requirements

- 用惰性函数而非已启动的 Promise 接收步骤；区分 null、undefined 及不支持的 JSON 值，校验 UTF-8 字节数和跨尝试所有权。
- 执行父项的版本化复用、失主拒写、重放与克隆隔离、存档限额和随 Job 清理场景；不引入新 Job 状态。
- 保持包根浏览器安全，Worker、Node 内置模块和数据库驱动只由独立入口加载；64 位序号不得经过 JS Number。

## Verification Strategy

在 `ts/` 执行 `npm run typecheck` 和 `npm pack --dry-run`，核对浏览器导入边界。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py ts --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 命中时不得启动函数；覆盖异步晚写、多字节输出超限和无损令牌；Fetch 客户端只接收安全时间线。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-02）

- TypeScript 以惰性 `context.step` 绑定原始 proof，拒绝启动过的 Promise、未定义值、非字符串键、丢精度整数和非法 UTF-8；递归和并发同键失败，提前限制共享树展开。四后端支持复用、封顶、随 Job 删除；Fetch 按授权过滤。浏览器客户端校验绑定、成对时间、十进制 64 位序号、连续 ordinal 和合计字节，拒收多余字段、重复键与非法响应。
- 94 项定向检查、类型检查、打包预览、实际 tarball 外部消费者类型检查、SQLite 续跑及 Chrome 浏览器根导入通过，未引入 Worker 或数据库驱动。原生四后端 320 项 / 47 套（74/80/82/84），含 C77–88 的 46 组合，无跳过；3 份监控样本通过。已验证旧版 Redis 0001–0003 脚本升级、PG 隔离级别与锁等待。
- 规范：沿用既有包边界和 spec/v1；公开只读校验不依赖 Node。
