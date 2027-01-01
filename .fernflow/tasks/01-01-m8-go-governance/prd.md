# M8-C：Go 生产治理与恢复

## Goal

在 Go SDK 的四种后端实现领取保护、超时/过期、死信治理和单点维护，同步 net/http 与 CLI 并验证原生矩阵。

## Requirements

- 同时覆盖 Memory 堆与 SQL 256 行候选上限；`lockResourceLimit` 多键获取按父项反向队列验证，不能把跳锁误判为无配额。
- 核对 `internal/sqlstore/claim.go` 的候选窗口与锁序，避免冷却资源挡住其他资源的任务；在 `worker.go` 协调 context 取消、续租和条件结算。CLI 的重放与控制独立鉴权。
- 执行父项的暂停/恢复、冷却、执行截止、过期、按键取消、有限重放、自动维护和 PG 通知场景。关闭新配置时保留原行为。
- Go 构建产物保持纯 Go，读接口不依赖业务注册表，CLI 及联邦代理复用受控投影。

## Verification Strategy

在 `go/` 以 `CGO_ENABLED=0` 执行 vet 和 CLI 构建；在仓库根另跑 `scripts/test-services.sh python3 scripts/check-native.py go --race`。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py go --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 并发复现队头超过扫描上限、心跳与取消竞争；验证切主后旧维护循环停止，取消不误伤同键新 Job。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-01）

- 完成四后端、Worker 超时/有界维护、net/http、CLI 和联邦代理；PG 资源按字节序批量获取，先缺行保护再锁行并统计，锁住 B 队头时不会无依据跳到较低优先级 C。跨账号、命名空间隔离与断连重连已测。
- 纯 Go vet / CLI 构建、interop-go vet、go mod tidy -diff 和 verify 通过。最终共享 Lua 后，隔离服务 JOBLOOM_STRESS_JOBS=2048 --monitor 与 --race 各通过 196 项 / 33 套件、零跳过，3 个监控样本通过。170 个不同键场景验证固定数量 SQL；C56 原生验证旧版入口，不声称跑过旧 Go 发布包。
- 规范：已有覆盖 — 复用 Spec v1、Go 接入说明和 C40–C56 适用原生门禁；父项再验跨语言工作流。
