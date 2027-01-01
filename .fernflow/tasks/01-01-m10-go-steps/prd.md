# M10-C：Go 步骤存档与续跑

## Goal

在 Go SDK 的四种后端实现Handler 步骤复用、受租约约束的提交、限额、清理与安全投影，同步 net/http 与 CLI 并验证原生矩阵。

## Requirements

- 为 Handler 提供符合 Go 类型系统的步骤调用方式，绑定当前执行上下文；核对 JSON 编解码、同键并发及取消后的结果提交。
- 执行父项的版本化复用、失主拒写、重放与克隆隔离、存档限额和随 Job 清理场景；不引入新 Job 状态。
- Go 构建产物保持纯 Go，读接口不依赖业务注册表，CLI 及联邦代理复用受控投影。

## Verification Strategy

在 `go/` 以 `CGO_ENABLED=0` 执行 vet 和 CLI 构建；在仓库根另跑 `scripts/test-services.sh python3 scripts/check-native.py go --race`。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py go --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [ ] 用 race 检查同键和最后容量槽竞争；恢复时区分空值与未命中，拒绝旧令牌，CLI 不输出原始步骤结果。
- [ ] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。
