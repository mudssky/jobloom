# Ops v1 非分页读取接口的查询参数策略

## Goal

明确 GET /api/v1/schedules?limit=5 的跨语言响应；先确认适用范围及兼容性，再对齐规范、四种 HTTP 适配器和 Go 联邦网关。

## 变更前行为与已确认决策

`spec/v1/ops.md:69–85` 将调度定义、队列统计定义为全量清单；支持分页的是 Jobs、Runs、单个 Job 的 Attempts、单个 Schedule 的运行历史。当前 `spec/v1/openapi.yaml:31–46` 未声明调度清单的查询参数，也未列出 400；不能仅凭未声明就认定现有契约要求拒绝。

在已通过读取授权的前提下，`GET /api/v1/schedules?limit=5` 有两种静态可见的行为：

- Go 直连（`go/httpapi.go:189`）、Rust（`rust/src/ops/mod.rs:182`）忽略参数，正常读库时返回全部记录。
- Python（`python/src/jobloom/ops.py:284`、`python/tests/test_ops.py:253`）、TS（`ts/src/worker/fetch.ts:219`）及 Go 网关（`go/internal/cli/relay/request.go:112–119`）拒绝该请求。

**已确认**：v1 保持全量清单，非空查询串返回 400 / `invalid_argument`。不要静默忽略调用方的上限，也不要截断且不给下一页。Go 和 Rust 中依赖忽略多余参数的调用方须移除该参数。若需要真正分页，另行设计游标与旧客户端兼容性，不在此任务实现。

**范围**：三个无查询参数的 GET（`/schedules`、`/queues/stats`、`/health`）一并统一。排除 POST、监控扩展、UI 地址栏参数及网关专有的 `/services?permissions=1`。

## Requirements

1. 先在 `spec/v1/ops.md`、OpenAPI 对应操作的描述与错误响应、C29 中记录选定规则，再改适配器与测试。保留 18 个核心操作、原权限和成功响应。按需刷新 WebUI 生成类型。
2. 先检查路由及读取授权，再校验查询串；错误响应只含稳定错误码和安全消息，不能反射查询值。无效查询不调用 reader、健康回调或上游。区分空查询串与空参数值；Go 网关注意解析后可能丢弃只有分隔符的非空串。
3. 与 `12-31-jobloom-refinement` 独立验收。实施前协调 `go/httpapi.go`、`ts/src/worker/fetch.ts` 和前端生成物，不与等价整理同时修改相同文件。

## Acceptance Criteria

- [x] 已记录用户选择及兼容影响。
- [x] 无查询串或仅尾随 `?`，具备读取权限时返回 200。准备至少 6 个调度，验证全部按 ID 升序返回，不含 `next_cursor`；空调度清单返回 `{"schedules":[]}`。
- [x] 四语言及 Go 直连/联邦网关对 `?limit=5`、`?cursor=x`、`?limit=`、重复参数和未知参数统一返回 400 / `invalid_argument`，不访问存储或上游；其余获选路由同样覆盖。
- [x] 缺少凭据或权限时仍按原策略返回 401/403；`GET /api/v1/schedules/{id}/runs?limit=5` 仍可分页，网关服务清单不受影响。

## Verification Strategy

按 `docs/verification.md` 校验 OpenAPI、场景定义、WebUI 生成类型与四语言实际请求。Go、Rust、Python 的 C29 有显式用例清单，不能只追加 YAML；TS 读取共享向量。分别覆盖联邦转发前拒绝及本地 reader 零调用。执行受影响 SDK 原生门禁、跨语言互操作和必要的 WebUI 同步检查；记录真实结果及未运行项。

## Delivery

已先更新 Ops 规范、OpenAPI、C29 及生成类型。回归先在旧实现复现 Rust 的 200、Go 提前访问读取端和网关忽略裸分隔符，随后在授权后拒绝三个非分页 GET 的非空查询串。Python、TS 本来已拒绝，补足边界用例，无需改其生产逻辑。

验证：四语言本地套件和控制台 verify 均通过。隔离 PostgreSQL、Redis、SQLite 与 Memory 的原生矩阵每种 SDK 各 102 个组合，无跳过；每种 SDK 监控样本 3 份通过。C30 36 个方向通过，合计 100 份报告重新校验通过。OpenAPI、30 个场景定义、契约副本及两份控制台构建一致性通过。

规范：已修订 spec/v1/ops.md、openapi.yaml 和场景 C29；原生请求测试覆盖鉴权顺序及无效查询，不另建平行规范。
