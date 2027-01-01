# 本地门禁与发布检查

在仓库根执行下列命令。完整检查需要 Python 3.11+（发布脚本使用 `tomllib`）、本地 Docker 和对应 SDK 的工具链。Python SDK 和一致性场景仍支持 3.10。隔离数据库脚本只启动自己的 PostgreSQL 17 与 Redis 8 容器，使用随机凭据和回环临时端口，退出时删除。不要把生产库或宿主已有的 Redis 指定为测试库。

```sh
# 建议新建虚拟环境，并在仓库根运行：
python3 -m pip install 'pyyaml>=6,<7' 'openapi-spec-validator>=0.7,<0.9' 'jsonschema>=4.22,<5' build ruff
ruff check --config python/pyproject.toml scripts
python3 -m unittest discover -s scripts -p '*_test.py'
python3 scripts/check-schema.py
python3 scripts/check-conformance.py
python3 -m openapi_spec_validator spec/v1/openapi.yaml
python3 -m openapi_spec_validator spec/v1/ops-extensions.yaml
python3 scripts/check-extensions.py
python3 scripts/sync-contracts.py --check
scripts/test-services.sh python3 scripts/check-redis.py
scripts/test-services.sh python3 scripts/check-retention.py

(cd rust && cargo fmt --all --check && cargo test --locked --all-targets)
(cd rust && cargo test --locked --all-targets --features sqlite,axum && cargo test --locked --all-features --doc)
(cd rust && cargo clippy --locked --all-targets --all-features -- -D warnings)
RUSTFLAGS="-D warnings" scripts/test-services.sh python3 scripts/check-native.py rust --monitor
(cd go && CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go build -o /dev/null ./cmd/jobloom)
(cd go && go mod tidy -diff && go mod verify && CGO_ENABLED=0 go vet ../scripts/interop-go.go)
JOBLOOM_STRESS_JOBS=2048 scripts/test-services.sh python3 scripts/check-native.py go --monitor
scripts/test-services.sh python3 scripts/check-native.py go --race
(cd ts && npm ci --ignore-scripts && npm run typecheck && npm pack --dry-run)
(cd python && ruff check src tests && python3 -m build && python3 -m pip install "$(echo dist/*.whl)[dev,sqlite,postgres,redis]")
scripts/test-services.sh python3 scripts/check-native.py python --monitor
scripts/test-services.sh python3 scripts/check-native.py ts --monitor
scripts/test-services.sh python3 scripts/check-chaos.py
scripts/test-services.sh python3 scripts/check-interop.py
betterleaks git --redact --no-banner --no-color .

# WebUI 使用单独的 pnpm 锁，Node 22.22.2+（22.x）或 24.15+。
(cd webui && pnpm install --frozen-lockfile --ignore-scripts && pnpm run verify)
python3 scripts/sync-webui.py --check
(cd webui && pnpm exec playwright install chromium && pnpm run test:browser)
python3 scripts/check-webui.py
```

## 跨语言改动如何防止行为分叉

1. 先在 [一致性场景](../spec/v1/conformance/scenarios.yaml) 明确输入、预期和适用后端。边界值交给同一份数据驱动，例如 C39 的[阶段标签样例](../spec/v1/conformance/phase-labels.json)，不要给四种语言分别维护四份期望。
2. 每种语言用原生 API 执行场景并检查持久化结果。新增编号也要登记到向量检查器；缺少某个适用后端的成功记录、跳过或失败都不能通过 `check-native.py`。跨进程可见的变更还要让不同 SDK 互相写入、读取，不能只查方法名和类型声明。
3. SQL 只追加成对的连续修订。CI 对照当前历史中的各 SDK 发布标签拒绝改写或删除旧 SQL，即使一起重生成副本也不例外。同步脚本、结构检查和互操作门禁从权威文件发现版本。后者先让每个 SDK 逐个升级所有历史前缀，核对原始字节校验和及旧 Job，再单独执行 C30。不要把升级用例计入互操作方向数。

## 如何读测试结果

- **监控样本**：`--monitor` 让原生测试实际抓取指标、订阅 SSE、接收回环 Webhook，再用 `check-extensions.py` 校验三份响应。默认使用临时目录；需要留证时为每一次执行单独指定全新或空的 `JOBLOOM_MONITOR_EVIDENCE`，不能混用不同 SDK 或上次构建的文件。
- **并发抢占**：Go 的 `worker-contention` 在每个后端同时运行 8 个执行槽，持久化后端使用两个独立句柄。检查任务 ID、尝试序号、令牌、链路字段、最终计数和批次并发上限。`JOBLOOM_STRESS_JOBS` 设置独立任务数（16–8192，默认 64），另有 12 个并发上限为 2 的批次成员。无故障时的唯一确认不代表外部副作用恰好一次。
- **强杀接管**：`check-chaos.py` 需要 POSIX 和安装了相应驱动的 Python SDK。它只向自己创建的子进程发 `SIGKILL`，先从另一连接观察自动续租，再按存储时钟等到期。两个连接竞争回收和领取，必须只有一个胜者；旧尝试的心跳、完成、失败和重试都要被拒绝，最终保留 `lost → completed`、链路和回执。可用 `python3 scripts/check-chaos.py --backend sqlite` 无容器验证。Memory 本来就不跨进程接管。
- **断网与锁竞争**：各 SDK 的原生用例另行注入 Redis 断连、响应丢失和恢复，验证默认关闭回退，以及明确开启回退时的本地排空。Redis 脚本门禁不代替网络故障测试。SQLite 忙锁测试同时检查宿主事务和库管理的独立事务，不能靠提高超时来掩盖失败。

## 发布前核对

- 运行时只从包内读取资源。修改权威 SQL / Lua 后执行 `python3 scripts/sync-contracts.py --write`，与四份生成资源一起审查。发布过的迁移不可覆盖；新修订需追加迁移及升级测试。Rust 和 TS 的[发布包检查](releases.md)会对照同一份清单核对归档内的全部 SQL / Lua，缺少、多出或字节不符均不通过。
- 场景完整性、单个 SDK 使用场景的执行结果、跨语言互操作是三项独立证据。向量检查通过不代表 SDK 通过；发布时必须查看各目标实际测试结果，不能把缺少数据库环境导致的跳过当作成功。格式见[一致性说明](../spec/v1/conformance/README.md)。
- `check-native.py` 读取四语言的实际执行结果，每个 SDK 检查 C01–C29、C31–C39 共 24 个套件、138 个适用组合。Python 在干净环境安装本次 wheel 与驱动；Node 22.16+ 使用本地 TypeScript 编译器和 TAP。任一 SDK 改动都要跑单独的 C30 门禁 `check-interop.py`：每种持久存储 12 种不同 SDK 的生产/消费方向，共 36 组，另有 Go CLI 只读核对。支持 `--evidence-dir DIR` 输出逐套件证据。只想在本机验证 SQLite，可省略 Docker，执行 `python3 scripts/check-interop.py --backend sqlite`；仍需四种语言的工具链。
- CI 使用固定版本与校验和的 Betterleaks 扫描提交范围，缺基线时扫描 HEAD。提交前也要检查未跟踪文件和生成资源；Git 历史扫描本身不覆盖工作区。
- SDK 改动按目录触发，契约、公共脚本、WebUI 或 CI 改动运行全部语言门禁。Go、Rust 以及 TS 浏览器入口和共享模块还要重建 WebUI 并核对嵌入资源；仅改 TS Worker 或驱动不触发界面门禁。零 CGO 构建和测试是产品要求；Go race 工具需要 CGO，单独验证。没有数据库环境的本地测试不能替代集成门禁。
- 打包检查使用干净的发布工作树：Rust `cargo package --locked`、Go 在独立消费者模块中导入 `github.com/mudssky/jobloom/go`、Python 从 sdist 构建 wheel、TS 安装本地 tarball 并导入 ESM。确认 SQL / Lua 随包发布，凭据、原始业务载荷与测试数据不入包。

里程碑版本、SDK SemVer 和存储版本独立。整体验收使用 `vX.Y.Z`，Go 子模块用 `go/vX.Y.Z`（不能只有根标签）；其他产物使用 `rust/`、`python/`、`ts/`、`webui/` 组件标签前缀。发布前记录各包支持的协议版本和存储修订。常规 CI 只验证。Go、Rust 和 TypeScript 的正式组件标签由独立的[发布流程](releases.md)处理；不部署官网，不发布 Python。
