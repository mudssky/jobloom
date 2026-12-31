# A1–A7：四语言 SDK、Go CLI 与控制台局部整理

## Goal

在原文件内消除重复初始化、字符串拆分、类型断言和嵌套条件，不改变 API、错误映射、输出或存储行为。

## Requirements

以父任务的约束为准。下列位置为审查时的行号，开工时核对当前实现。只做同文件等价变换，不改上游输入校验、不统一不同层的错误响应。除重新生成的必要嵌入资源外，不扩散到其他文件。

## Acceptance Criteria

- [x] A1 · `go/validation.go:51,69,90,132`：对纯值的队列名、调度名称、模式和时区默认处理使用 `cmp.Or` 或同样清晰的等价表达；显式值不覆盖，空白与非法值的拒绝、尝试预算、租约不变。
- [x] A2 · `go/internal/cli/output.go:57–62`：用 `slices.Sorted(maps.Keys(view))` 取代手工收集和排序。保持单项输出顺序、表格、终端转义及 JSON 模式。
- [x] A3 · `rust/src/types.rs:424–452`：合并 `ScheduleDef::every` / `cron` 初始化，在私有构造逻辑中保留原默认字段与两种触发方式互斥，不改变校验时机。
- [x] A4 · `rust/src/monitor/metrics.rs:131–158`：复用纯文本标量渲染，不动时钟、超时、锁和计数。保留直方图、顺序、单位、数值精度和末尾换行。
- [x] A5 · `python/src/jobloom/views.py:15–42`：预先组织六种投影的字段序列，不再按记录拆字符串；顺序、可选值省略、精确整数和公开标签白名单不变。
- [x] A6 · `ts/src/worker/fetch.ts:193–211`：用各自状态集合解析并缩窄类型，替代先断言后校验。无筛选、非法状态、重复值及分页语义均保持。
- [x] A7 · `webui/src/commands.ts:84–99`：区分子批次与控制操作的回执分支，保持 ID 和状态检查、写入次数以及无法确认时的 `outcome_unknown`。不增加新的回执要求。

## Verification Strategy

按语言分批对照：Go 的 `TestCommandValidationAndDisplay`、调度和 Memory 校验测试；Rust 的 `tests/runtime.rs` 与 `tests/monitor.rs`；Python 的 `tests/test_ops.py`；TS 的 `test/fetch.test.mjs` 和类型检查；WebUI 的 `test/transport.test.ts` 及 `pnpm run verify`。产物同步和跨语言验收按父任务执行。

## Delivery

A1–A7 在各自文件内完成。与整理前相同的 Go 纯 Go 测试、vet 和 CLI 构建，Rust sqlite/axum 全目标、格式与全特性 Clippy，Python Ruff 和本地 146 项、TS 类型检查和本地 105 项、WebUI verify 和 23 项 Vitest 均通过。额外对比六种 Python 投影字段与顺序、240 组新旧批次操作回执及发送次数，结果一致。

四语言各 102 个真实原生组合及监控样本、C30 36 方向通过。两份内嵌资源各 15 文件逐字节一致。Playwright 默认浏览器未安装，按项目说明用本机 Chrome 重跑，脚本化 2 项与真实挂载 4 项均通过。

规范：无需更新 — 现有 v1 契约、原生用例与生成物一致性检查覆盖等价行为。
