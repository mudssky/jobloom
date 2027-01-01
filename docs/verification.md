# 本地门禁与发布检查

在仓库根执行下列命令。完整检查需要 Python 3.11+（发布脚本使用 `tomllib`）、本地 Docker 和对应 SDK 的工具链。Python SDK 和一致性场景仍支持 3.10。隔离数据库脚本只启动自己的 PostgreSQL 17 与 Redis 8 容器，使用随机凭据和回环临时端口，退出时删除。不要把生产库或宿主已有的 Redis 指定为测试库。

```sh
# 建议新建虚拟环境，并在仓库根运行：
python3 -m pip install 'pyyaml>=6,<7' 'openapi-spec-validator>=0.7,<0.9' 'jsonschema>=4.22,<5' build ruff tzdata==2026.6
ruff check --config python/pyproject.toml scripts
python3 -m unittest discover -s scripts -p '*_test.py'
python3 scripts/check-schema.py
python3 scripts/check-conformance.py
python3 -m openapi_spec_validator spec/v1/openapi.yaml
python3 -m openapi_spec_validator spec/v1/ops-extensions.yaml
python3 scripts/check-extensions.py
python3 scripts/build-timezones.py --check  # 用 CPython 3.12 的构建工具核对时区；SDK 不依赖 tzdata
python3 scripts/sync-contracts.py --check
scripts/test-services.sh python3 scripts/check-schema.py --postgres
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
scripts/test-services.sh python3 scripts/check-interop.py --jobs 3
betterleaks git --redact --no-banner --no-color .

# WebUI 使用单独的 pnpm 锁，Node 22.22.2+（22.x）或 24.15+。
(cd webui && pnpm install --frozen-lockfile --ignore-scripts && pnpm run verify)
python3 scripts/sync-webui.py --check
(cd webui && pnpm exec playwright install chromium && pnpm run test:browser)
python3 scripts/check-webui.py
# 联合验收：安装上面的 WebUI 依赖与 Chromium 后，可用这一条替代上面的跨语言命令。
evidence=$(mktemp -d)
scripts/test-services.sh python3 scripts/check-interop.py --jobs 3 --webui --evidence-dir "$evidence"
```

## 跨语言改动如何防止行为分叉

调度端使用[同一版 IANA 规则和名称表](../spec/v1/timezone/README.md)，而非机器时区。升级规则时先验证 C28 的真实 UTC 结果与旧数据混页，按命名空间切换全部日历写入端；服务只消费普通 Job 时不需要跟随切换。CI 分别检查数据可复现和四份副本字节一致。

1. 先在 [一致性场景](../spec/v1/conformance/scenarios.yaml) 明确输入、预期和适用后端。边界值交给同一份数据驱动，例如 C39 的[阶段标签样例](../spec/v1/conformance/phase-labels.json)，不要给四种语言分别维护四份期望。
2. 每种语言用原生 API 执行场景并检查持久化结果。新增编号也要登记到向量检查器；缺少某个适用后端的成功记录、跳过或失败都不能通过 `check-native.py`。跨进程可见的变更还要让不同 SDK 互相写入、读取，不能只查方法名和类型声明。
3. SQL 只追加成对的连续修订。CI 对照当前历史中的各 SDK 发布标签拒绝改写或删除旧 SQL，即使一起重生成副本也不例外。同步脚本、结构检查和互操作门禁从权威文件发现版本。后者先让每个 SDK 逐个升级所有历史前缀，核对原始字节校验和及旧 Job，再独立执行 C30、治理和派发互操作。不要把升级用例计入互操作方向数。
4. 变更治理或派发接口时，核对正式 OpenAPI 中的 `Governance`、`Dispatch` 操作、向量成功与拒绝路径、独立权限及请求和回执绑定。SDK、CLI 联邦代理与 WebUI 要一起验证，不能从读取成功推断写权限，也不能把带令牌的确认重放替换成 ID 批量重试。

## 如何读测试结果

- **静态与原生**：向量检查只验证 C01–C76 的契约。每种 SDK 必须实跑 C01–C29、C31–C76 共 274 个适用组合、40 份套件报告（Memory 64、SQLite 68、PostgreSQL 70、Redis 72），含 [78 项派发检查](../spec/v1/conformance/README.md#m9-dispatch-inventory)。缺失、跳过、失败均不能通过。Go race 与零 CGO 分开；Python 从本次 sdist 构建的 wheel 安装；TypeScript 检查浏览器入口及实际驱动。原生证据、定时派发与批收尾的跨语言验收分开记录，不计入 C30。
- **升级与互操作**：`check-interop.py` 先执行 32 组历史 SQL 升级（4 个旧修订 × 2 种 SQL × 4 个 SDK）。随后分别执行 C30、[队列治理](../spec/v1/conformance/README.md#governance-exchanges)、[定时入队与收尾](../spec/v1/conformance/README.md#dispatch-integration-acceptance) 各 36 个有向组合。治理另有 6 对语言的 PostgreSQL 反向资源锁检验。只跑 `--backend sqlite` 时三类各 12 个方向，仍需四语言工具链。
- **派发与收尾**：调度端自动派发，异语言 Worker 重试至死信；同一批次失败后原地重开，第二次终结产生另一个独立收尾任务。每个存储另测两个进程跨同一时间戳分页竞争、旧 Leader 回归、回调、注销重建、提交后丢回复、最后两个成员并发结算、取消、过期与租约回收。三种队列策略分别核对探测顺序、领取分布、故障停止和单槽并发。选用 `--webui` 时 Chromium 直接检查该次 Go → Python 的真实服务视图，不用模拟数据。
- **保留证据**：`--evidence-dir DIR` 需要新建或空目录。仅将 `c30-*.json` 交给 `check-conformance.py --evidence`。治理、派发方向和跨进程竞争分别看 `m8.json`、`m9.json` 和 `m9-barriers.json`；浏览器模式每个存储另存派发、尝试和收尾截图。未选 `--webui` 不算验证过真实跨语言界面。
- **升级保护**：C56 和 C76 分别验证新客户端拒绝旧布局、显式升级保留历史、新开的旧客户端不能继续使用升级后的命名空间。可将本地已核对的 0001、0002 Lua 路径分别通过 `JOBLOOM_TEST_REDIS_0001_SCRIPT`、`JOBLOOM_TEST_REDIS_0002_SCRIPT` 传给 TS 门禁以额外执行原脚本。首次启用前还应以实际旧版本做[停写与回滚演练](polyglot-workers.md#5-upgrading-the-shared-store)，不能由新连接测试推断老进程已被驱逐。
- **监控样本**：`--monitor` 让原生测试实际抓取指标、订阅 SSE、接收回环 Webhook，再用 `check-extensions.py` 校验三份响应。默认使用临时目录；需要留证时为每一次执行单独指定全新或空的 `JOBLOOM_MONITOR_EVIDENCE`，不能混用不同 SDK 或上次构建的文件。
- **并发抢占**：Go 的 `worker-contention` 在每个后端同时运行 8 个执行槽，持久化后端使用两个独立句柄。检查任务 ID、尝试序号、令牌、链路字段、最终计数和批次并发上限。`JOBLOOM_STRESS_JOBS` 设置独立任务数（16–8192，默认 64），另有 12 个并发上限为 2 的批次成员。无故障时的唯一确认不代表外部副作用恰好一次。
- **强杀接管**：`check-chaos.py` 需要 POSIX 和安装了相应驱动的 Python SDK。它只向自己创建的子进程发 `SIGKILL`，先从另一连接观察自动续租，再按存储时钟等到期。两个连接竞争回收和领取，必须只有一个胜者；旧尝试的心跳、完成、失败和重试都要被拒绝，最终保留 `lost → completed`、链路和回执。可用 `python3 scripts/check-chaos.py --backend sqlite` 无容器验证。Memory 本来就不跨进程接管。
- **断网与锁竞争**：各 SDK 的原生用例另行注入 Redis 断连、响应丢失和恢复，验证默认关闭回退，以及明确开启回退时的本地排空。Redis 脚本门禁不代替网络故障测试。SQLite 忙锁测试同时检查宿主事务和库管理的独立事务，不能靠提高超时来掩盖失败。
- **通知丢失**：每个 PG 生产端的提交要能被独立监听器观察到，载荷为空。`check-chaos.py` 还会断开隔离库里本次创建的共享监听会话，暂缓重连，验证排空中的真实 Worker 能靠配置轮询恢复并只处理一次测试任务，再检查重连后两个订阅者均可唤醒且最后关闭释放会话。

## 发布前核对

- 运行时只从包内读取资源。修改权威 SQL / Lua 后执行 `python3 scripts/sync-contracts.py --write`，与四份生成资源一起审查。发布过的迁移不可覆盖；新修订需追加迁移及升级测试。Rust 和 TS 的[发布包检查](releases.md)会对照同一份清单核对归档内的全部 SQL / Lua，缺少、多出或字节不符均不通过。
- 场景完整性、单个 SDK 使用场景的执行结果、跨语言互操作是三项独立证据。向量检查通过不代表 SDK 通过；发布时必须查看各目标实际测试结果，不能把缺少数据库环境导致的跳过当作成功。格式见[一致性说明](../spec/v1/conformance/README.md)。
- CI 使用固定版本与校验和的 Betterleaks 扫描提交范围，缺基线时扫描 HEAD。提交前也要检查未跟踪文件和生成资源；Git 历史扫描本身不覆盖工作区。
- SDK 改动按目录触发，契约、公共脚本、WebUI 或 CI 改动运行全部语言门禁。Go、Rust 以及 TS 浏览器入口和共享模块还要重建 WebUI 并核对嵌入资源；仅改 TS Worker 或驱动不触发界面门禁。零 CGO 构建和测试是产品要求；Go race 工具需要 CGO，单独验证。没有数据库环境的本地测试不能替代集成门禁。
- 打包检查使用干净的发布工作树：Rust `cargo package --locked`、Go 在独立消费者模块中导入 `github.com/mudssky/jobloom/go`、Python 从 sdist 构建 wheel、TS 安装本地 tarball 并导入 ESM。确认 SQL / Lua 随包发布，凭据、原始业务载荷与测试数据不入包。

里程碑版本、SDK SemVer 和存储版本独立。整体验收使用 `vX.Y.Z`，Go 子模块用 `go/vX.Y.Z`（不能只有根标签）；其他产物使用 `rust/`、`python/`、`ts/`、`webui/` 组件标签前缀。发布前记录各包支持的协议版本和存储修订。常规 CI 只验证。Go、Rust 和 TypeScript 的正式组件标签由独立的[发布流程](releases.md)处理；不部署官网，不发布 Python。
