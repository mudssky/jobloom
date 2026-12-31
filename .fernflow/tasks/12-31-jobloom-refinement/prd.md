# JobLoom v1 代码简化与重复规则收敛

## Goal

按审查编号分批整理四套 SDK、Go CLI 和 WebUI，减少同一规则多处维护，单独评估旧安装入口，不混入 Ops 行为变更。

## Scope

审查基线：`d43872a` 的 SDK、CLI 与 WebUI。以下均为计划，不代表改动已执行。先验证并交付 A 组，再分别处理其余独立项；D1 不作为本任务完成条件。

| 审查编号 | 子任务 | 交付结果 |
| --- | --- | --- |
| A1–A7 | `12-31-jobloom-safe-cleanup` | 保持行为的单文件整理 |
| B1 | `12-31-jobloom-run-transitions` | Go、TS 各自共享 Memory / SQL 批次状态计算 |
| B2–B4 | `12-31-jobloom-shared-validation` | 复用游标、十进制整数及逻辑表名规则 |
| B5 | `12-31-jobloom-overview-errors` | 联邦概览的服务级错误与重试目标一致 |
| C1、C3 | `12-31-jobloom-package-guide` | 处理旧安装入口与交接文档引用，单独审核兼容性 |

## Shared Constraints

- 以 `spec/v1/` 为准。保持导出签名、序列化、错误语义、鉴权、锁和事务边界、租约及 fencing、Redis 降级、主机数据库隔离。C1 仅在确认安装兼容策略后改变包元数据。未覆盖路径先补行为证据，不借整理修复行为差异。
- 不新增依赖，Go 保持零 CGO，Rust 可选后端保持隔离，Python 核心无强制依赖，TS 客户端不引入 Worker 或驱动。暂缓 C2（保留 Rust `memory` 特性兼容性）、Cron 换库和监控替换；不重写 Redis Lua、DDL 或手改生成副本。
- D1 查询参数策略见独立任务 `12-31-jobloom-ops-query`。不接手 `12-31-jobloom-website-dx` 的官网、示例、文档或 CI 变更；不处理其他工作区改动。
- 只在实施获准后开始。先跑各组基线，按小批次复跑同一组验证，已有失败和新增失败分开记录。写入范围重叠的前端打包副本串行同步。

## Verification Strategy

遵照 `docs/verification.md`：受影响语言运行原生检查，Go 零 CGO 与 race 分开；改 SDK 后以隔离服务执行 `scripts/test-services.sh python3 scripts/check-interop.py`。对照 `python3 scripts/sync-contracts.py --check`、`python3 scripts/check-conformance.py` 与实际 SDK 执行证据。在 `webui/` 执行 `pnpm run verify`，按需回到仓库根用 `python3 scripts/sync-webui.py --write` 同步，随后执行 `python3 scripts/sync-webui.py --check` 和 `python3 scripts/check-webui.py`。只使用临时测试数据，不能把静态检查或跳过当成功。

## Acceptance Criteria

- [x] 五个子项逐项验收，明确 C1 的兼容结论；无未批准的接口、配置或依赖变化。
- [x] 同一批次经历部分失败、手动重试再完成，SDK、Ops 和 Go CLI 读到一致的计数与终态；分页、精确令牌、敏感字段过滤保持不变。
- [x] 四语言互操作、契约副本、Go/Rust 嵌入控制台和联邦服务隔离验证均有可复核证据，缺失项明确列出，不混入独立的 D1 行为变更。

## Delivery

五个子项已验收。本地工作提交按语言和交付内容分组：

- A1–A7：Go `f73a2b6`，Rust `87e7250`，Python `5d75d0e`，控制台 `bc1ef43`，TS `c549064`。
- B1：Go `c018a61`、TS `75d113c`。B2：Go `4bdc206`。B3：TS 与两端嵌入资源 `71f10dd`。B4：Rust `813f3d0`、Python `4d66206`。B5：控制台与嵌入资源 `11ea806`。
- C1：`5965452` 移除无 Python 命令入口的 cli extra；Rich 改用 `jobloom[progress]`，Typer 由使用者声明。C3：`352c1d4` 更新贡献指南。未变更 Rust memory 特性、DDL、Lua 或运行时依赖。另案 D1 的行为变更仅在 `a00b154` 交付。

### 集成验收

1. 使用隔离 SQLite 文件，TS 提交两成员、并发上限 1 的批次并完成首项；Go 写入第二项失败、手动重试，再由 TS 领取，Go 拒绝旧令牌并完成新尝试。四 SDK、TS Ops 及 Go CLI 在 pending、运行中、部分失败、重开、重新领取、完成 6 个节点的计数一致。首次开始时间不变，重开清空结束时间，最终结束时间更新；分页不重复、令牌从 1 到 2、公开视图不含私密内容。另用 50,000 组快照对照新旧 Go Memory / SQL 状态计算，一致。
2. `scripts/check-native.py` 在隔离数据库和 Memory 上运行：4 个 SDK 各 102 个组合，无跳过，各 3 份监控样本通过。Go 零 CGO 的 2048 任务竞争和独立 race 均通过。Python 3.10、3.12 均从 sdist 构建 wheel，均通过原生矩阵与 SQLite / PostgreSQL / Redis 强杀接管。C30 每个持久化后端 12 个方向，共 36 个；64 份原生报告及 36 份互操作报告经 `check-conformance.py` 复验。
3. 两份 OpenAPI、契约副本、schema、Redis 与保留策略检查通过。控制台 26 项单测、2 项脚本化浏览器和 4 项真实宿主用例通过，包含联邦鉴权、服务路由与只读直连；嵌入资源逐字节一致。
4. 独立导出中核验 436 个已跟踪文件与 `4d66206` 相同。Rust crate、Python wheel、TS tarball 的 SQL 和 Lua 文件与权威原件一致；独立 Go 模块、Rust crate 消费端及安装 npm tarball 后的 ESM 消费端均可运行。不包含并行的官网、示例或原交接文档删除。

规范：已有覆盖 — 现有 v1 协议和可执行回归覆盖本次整理，D1 的规范修改见独立任务。不另建重复规范。
