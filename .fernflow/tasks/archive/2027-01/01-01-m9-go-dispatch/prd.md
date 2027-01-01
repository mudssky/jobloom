# M9-C：Go 定时入队、批收尾与队列选择

## Goal

在 Go SDK 的四种后端实现声明式投递、墓碑、按终态代次收尾与本地队列策略，同步 net/http 与 CLI 并验证原生矩阵。

## Requirements

- 将 `ListSchedules` 保留给 Ops，内置存储的 `scheduler.go` 调度路径改用有界到期查询；无到期行也要按时续任。
- 拆开 `scheduler.go` 对本地回调的依赖：无 Handler 时只处理获准的 Enqueue 计划。手动触发、Leader 校验、控制权限和 CLI 只读查询分别验证。
- 执行父项的发生点竞争、墓碑、终态代次及三种跨队列策略场景，覆盖暂停、无匹配类型、配额饱和和存储错误。
- Go 构建产物保持纯 Go，读接口不依赖业务注册表，CLI 及联邦代理复用受控投影。

## Verification Strategy

在 `go/` 以 `CGO_ENABLED=0` 执行 vet 和 CLI 构建；在仓库根另跑 `scripts/test-services.sh python3 scripts/check-native.py go --race`。在仓库根执行 `scripts/test-services.sh python3 scripts/check-native.py go --monitor`，记录后端和场景结果。

## Acceptance Criteria

- [x] 两个调度实例同一发生点只投递一次；旧的回调注册不会复活墓碑，回调型 Run Now 仍需注册。
- [x] Memory、SQLite、PostgreSQL、Redis 的适用原生场景均能由矩阵脚本识别；Ops 只读和越权拒绝覆盖新能力，未执行项不得视为通过。

## 交付与验证（2027-01-01）

- 交付 Go 的独立调度与收尾能力、四个后端、Worker 共享票、Ops HTTP、CLI/只读 SQL、联邦授权与回执校验；旧 Handler 接口及回调命令不获得派发权限。C73 读取共享 1 合法 / 21 拒绝样例。PG 在保存目标前验证 JSONB；最后一条 Leader 绑定撤销可释放任期。
- 零 CGO：`go vet ./...`、CLI 构建、互操作驱动 vet、模块校验与格式检查通过。隔离 PostgreSQL/Redis 下 2048 任务 `check-native.py go --monitor` 和独立 `--race` 各 274 项 / 40 套件，Memory 64、SQLite 68、PostgreSQL 70、Redis 72，零跳过，另 3 份监控样本。C63 每轮 1 个到期页，行数 64/2/64/0，复合 seek；Redis 单次范围读加至多 64 行。早期 race 复现 C27 第二句柄 WAL 初始化竞争，保留已建立的 WAL 与 20 ms 实际忙锁断言，定向 12 轮复验通过。
- 规范：已有覆盖 — 使用共享存储编码、C57–76 及保留键输入、权重夹具，不新增重复工程规范。跨语言另验。
