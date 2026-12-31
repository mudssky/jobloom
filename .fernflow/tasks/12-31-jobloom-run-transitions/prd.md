# B1：Go 与 TypeScript 的 Run 状态计算各保留一份

## Goal

在每种语言内让 Memory 和 SQL 复用成员计数与 Run 生命周期计算，不挪动存储各自的事务、锁、索引和持久化步骤。

## Requirements

- Go：对照 `go/memory_runs.go:26–64` 与 `go/internal/sqlstore/runs.go:160–202`。TS：对照 `ts/src/worker/memory.ts:128–148` 与 `ts/src/sql/runs.ts:17–37`。
- 只共享“旧状态、新状态、父批次快照、调用方传入的时间 → 新计数和生命周期”计算。可参考 `rust/src/types.rs:542` 和 `python/src/jobloom/transitions.py:88`，不跨语言搬运实现。Go 内部包不得循环导入或为复用而扩展公开 SDK。
- 保留各后端原有的互斥区、事务、父行锁顺序、持久化次数、索引维护与时钟取样。整批取消的专用 SQL 路径不要强行改为逐条更新。若发现语义不同，先报告差异，不能用合并掩盖。

## Acceptance Criteria

- [x] Memory、SQLite、PostgreSQL 对同一状态序列按成员只计一次，运行数量不超限，完成/失败/取消总数不超过成员数；等待重试不重复占用运行槽。
- [x] 部分失败、全部失败、全部完成与取消结果正确；手动重试死信后父批次重新打开、清空完成时间，保留首次开始时间，后续完成使用新的终态时间。
- [x] 同批并发领取、取消与迟到回写、克隆及仅重跑失败项的互斥和计数保持不变；Redis 原子脚本不改，作为对照。

## Verification Strategy

先固定现有行为，以 `go/internal/conformance/runs.go`、TS 原生后端套件覆盖 C10–C12、C19–C21 与死信重开。按父任务执行 Go、TS 四后端原生矩阵、Go race 和 C30。对比旧、新实现的计数、时间与错误码，不只比较最终成功数。

## Delivery

Go 通过内部 runstate 计算锁内父批次的状态与计数；TS 用同一内部函数就地更新 Memory 与 SQL 的父快照。索引、事务、SQL 保存次数及整批取消路径留在适配器，Redis 未改。

新增部分失败后重试的计数、首次开始与两次结束时间、迟到回写和槽位断言。在重构前后，Go C07、C10–C12、C19–C21 四后端各 28 组和 TS 四后端矩阵均通过。重构后 Go 零 CGO 测试、vet、CLI 构建、TS 类型检查与本地 107 项通过；Go、TS 各 102 个原生组合与监控样本、Go race 102 个组合和 C30 36 方向均通过。额外以 TS SQLite 写入，TS Ops、Python SDK、Go CLI 逐步核对同批任务从部分失败、重开到再完成的计数、分页、令牌与过滤。

规范：已有覆盖 — Spec v1 的终态、并发限制与 fencing 规则不变，原生回归已补充时间与计数边界。
