# B2–B4：复用游标、精确整数和 SQL 表名校验规则

## Goal

在各 SDK 内收敛稳定的解析与白名单规则，同时保留每个适配器自己的权限、失败映射与打包边界。

## Requirements

各小项独立验证。共享纯规则，不共享授权或后端异常处理。保留必要的入口防御，不能因为规则相同而只在上游验证。

## Acceptance Criteria

- [x] B2 · `go/httpapi.go:246–284`、`go/httpviews.go:167–176`、`go/internal/cli/relay/request.go:99–149` 和 `view.go:298–316`：复用游标编解码与页大小的公共规则。保留无填充 base64url、规范十进制毫秒、首个冒号分隔、ID 和范围校验；默认 50、上限 200。直连额外读取一条，网关仍从返回末行重建游标并校验，不放宽上游响应检查。不改变非分页接口的查询策略。
- [x] B3 · `ts/src/index.ts:109–111`、`ts/src/worker/views.ts:13–16`、`ts/src/sql/records.ts:60`、`ts/src/redis/wire.ts:22–25`：共享无运行时依赖的十进制字符串谓词。接受 0、超过 JS 安全整数但合法的字符串和 int64 上界；拒绝数值类型、负数、前导零和越界。保留各层非零约束和原有错误映射，浏览器入口不得引用 Worker。
- [x] B4 · `rust/src/backend/names.rs:5` / `rust/src/backend/sql/migrations.rs:14` 与 `python/src/jobloom/contracts.py:47` / `python/src/jobloom/_sql/layout.py:16`：两种语言各保留一份内部逻辑表名清单。核对两份权威 DDL 的八个表，保留索引、前缀、schema、标识符长度与迁移历史检查；禁止改写已发布迁移或运行时读取仓库文件。

## Verification Strategy

Go 运行 Ops 分页与 relay 游标/上游响应测试，TS 覆盖 Ops、Fetch、SQL、Redis 及浏览器入口，Rust 和 Python 覆盖命名隔离、迁移漂移与未知表。按父任务复跑跨语言验证；若浏览器 SDK 调整影响前端构建，串行同步并核对嵌入资源。

## Delivery

B2：Go SDK 与网关共用内部 opswire 的游标编解码、时间 / ID 校验和页大小规则。两端定向套件在重构前后通过，含默认与最大页、首个冒号、多字节 ID、非规范编码、1024 字节边界及上游末行不匹配；另以 50,000 个输入对照旧版分页，边界、查询值与错误一致。直连仍多读一条，网关仍独立重算返回游标。

B3：TS 以无依赖的 isOrdinal 在浏览器、Worker 视图、SQL、Redis 校验非负 int64 字符串，保留各层错误映射和 Redis 非零限制。类型检查与 110 项本地测试通过，Chrome 导入仅加载 index、ordinal、types。控制台 verify 26 项及浏览器 2 + 4 项通过；用正式脚本同步后，在隔离导出中重新安装依赖和构建，Go / Rust 各 15 个文件仍逐字节一致。

B4：Rust 和 Python 各自复用一份内部表名白名单。核对两份 DDL 的 8 张表、17 个索引及原始校验和；命名隔离、未知表、缺表和迁移漂移均通过，Python 6 组命名的渲染结果未变。Rust 默认构建无数据库驱动，Python 核心无强制依赖。四 SDK 各 102 个原生组合及 C30 的 36 个方向全部通过。

规范：已有覆盖 — v1 的分页、精确整数与两份 DDL 已明确边界；新增回归覆盖关键反例，无需更改协议或迁移。
