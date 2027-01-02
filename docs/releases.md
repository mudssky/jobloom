# JobLoom 组件发布

## 0.9.0

本次对应 `go/v0.9.0`、`rust/v0.9.0`、`ts/v0.9.0` 和 [Python 0.9.0 源码](../python/README.md#install-from-github)。沿用 Spec v1、SQL `0006` 和 Redis `0004`。从 0.8.0 升级无需迁移。

- 四个 SDK 的可选 Monitor 新增当前扫描耗时和连续扫描失败次数。只接受原七组指标的采集器需先更新白名单。按[接入指南](best-practices.md#先区分采集故障和调度落后)配置 Prometheus 规则，SDK 不会自动安装或投递告警。
- 停机时区分停止领取和排空在途工作。Go 和 TypeScript 在排空期间保留续租、结算失败的本地错误事件。回执丢失时先核对原存储，不要直接重放。
- Python 处理器或自动派发策略等待的子任务被取消后，托管循环仍可继续。未确认的任务等待租约回收，未经授权的计划不会派发。

## 0.8.0

本次对应 `go/v0.8.0`、`rust/v0.8.0`、`ts/v0.8.0` 和 [Python 0.8.0 源码](https://github.com/mudssky/jobloom/tree/8fadd832c84e604759e10292212b689aa6a68ecf/python)。沿用 Spec v1、SQL `0006` 和 Redis `0004`。从 0.7.0 升级无需迁移，原有启动方式仍然可用。

四种 SDK 均可在预检通过、后台循环启动后[通知宿主一次](best-practices.md#回调版本与启动检查)，纯调度器也适用。启动失败或提前取消不会通知成功。宿主仍需监督退出结果，不能把通知当成持续健康或已获得领导权的证明。

## 0.7.0

本次对应 `go/v0.7.0`、`rust/v0.7.0`、`ts/v0.7.0` 和 [Python 0.7.0 源码](../python/README.md#install-from-github)。沿用 Spec v1、SQL `0006` 和 Redis `0004`。

Go CLI 新增 [`db upgrade-sql --from 0002`](go.md)，可按已安装的 SQL 修订号离线导出增量脚本。脚本先校验起始状态，需可创建临时表；省略参数仍只用于空库。

旧客户端可能启动成功后一直跳过失效回调。新版四种 SDK 在启动时检查本地绑定，冲突直接返回 `invalid_state_transition`，即使计划尚未到期。升级前核对[回调版本和就绪检查](best-practices.md#回调版本与启动检查)，不要吞掉后台启动错误。没有新增存储迁移。旧客户端不会因此自动获得检查能力。

同时复核[运维授权](best-practices.md#e-联邦监控汇总视图不合并控制权)：自定义授权器必须检查请求的权限，不能只验证登录身份。

## 0.6.0

本次对应 `go/v0.6.0`、`rust/v0.6.0`、`ts/v0.6.0` 和 [Python 0.6.0 源码](../python/README.md#install-from-github)。Go CLI 随 Go 标签发布；Go、Rust 内嵌同一份 WebUI。Python 不发 PyPI。

- 动态配置支持分层合并和热调整并发、排空状态及轮询周期。控制台区分继承、清除与显式值。
- 队列治理增加分范围暂停、受控死信重放、执行超时和保留策略。
- [定时入队与批次收尾](polyglot-workers.md#7-from-a-local-callback-to-enqueue)允许调度器和消费者使用不同语言；[步骤存档](polyglot-workers.md#8-resume-a-job-with-steps)允许同一 Job 在重试或被接管时复用已提交的结果。
- Go SDK 和 CLI 使用 `modernc.org/sqlite` v1.42.2，修复取消查询后残留的读快照可能阻塞后续写入的问题。CLI 压缩包内含对应平台的 `THIRD-PARTY-NOTICES.txt`。

**从 0.2.x 等旧版升级需要停写。** 0.6.0 仍使用 Spec v1，但持久化要求 SQL `0006` 或 Redis `0004`，不协商旧布局。先[排空、隔离旧进程并备份](best-practices.md#6-启用队列治理与回滚)，再升级整个命名空间并一起切换 SDK 和 CLI。Redis 要显式逐页升级。回滚时恢复匹配的备份和旧客户端，不能只降级进程。

切换前[检查已有 Cron](best-practices.md#选择可移植的时间表达式)。保留五段、前置秒的六段以及 `*/N` 和 `A-B/N` 步长；有歧义的旧写法仍可查看，但不能运行。自定义调度后端须支持[有界到期分页](../spec/v1/sdk.md)，联邦客户端按 [`GET /services`](../spec/v1/ops.md) 获取服务及权限。

## 标签与产物

Go、Rust、TypeScript 的 SDK 版本分别管理。0.1.0 使用 Spec v1、SQL 迁移 0001、Redis 布局 0001；0.2.0 新增向后兼容的 SQL 加性迁移 0002（Worker 在线发现与跨进程 `concurrency_key` 共享限流）及对应 Redis 布局扩展，继续支持 Memory、SQLite、PostgreSQL 和独立 Redis。组件独立打标签，根标签不能代替 Go 子模块标签。Python 暂不发 PyPI。

| 组件 | 首发标签 | 公开产物 |
| --- | --- | --- |
| Go | `go/v0.1.0` | `github.com/mudssky/jobloom/go`；GitHub Release 含 Linux、macOS、Windows 的 amd64 / arm64 零 CGO CLI 和 SHA256SUMS |
| Rust | `rust/v0.1.0` | crates.io 的 `jobloom`；SQL / Lua、MIT 许可证及可选 WebUI 随包分发 |
| TypeScript | `ts/v0.1.0` | 公共 npm 的 `jobloom`；编译后的 ESM、类型和 SQL / Lua，不包含业务服务 |

## 发布人操作

1. 在干净目录检出公开仓库 main 的确定提交，先跑[本地检查](verification.md)。核对版本、协议和迁移说明。TS 还需同步锁文件，Rust 同步 Cargo.lock。首次更新包授权或版本时检查两个 SDK 的 LICENSE 与根目录相同。
2. 确认 main 上**同一 SHA** 的 JobLoom CI 运行成功，且该次运行的 `full-ci` 任务成功。路径筛选可能让部分检查跳过，即使整次运行显示绿色也不能发布。若推送未跑全量，在 GitHub Actions 选 **JobLoom CI → Run workflow → main** 补跑；周检不作为发布凭证。再手动运行 **JobLoom Release**，输入拟用标签，只做打包演练，不建标签、不上传。
3. 确认发布权限和目标，再从已验证的 main 提交创建并推送**一个**组件的注释标签。Go 标签一旦公开就能被模块代理缓存，不能依赖事后删除撤回。分别核对标签远端指向和 Release 工作流结果，不能仅凭标签存在判定包已发布。
4. `release.yml` 只接受正式三段版本；推标签会检查目标仍是 main 且该提交 CI 已通过。npm / crates.io 在已存在同版本时只比较内容，不重复上传。不要移动已发布标签，失败后先排查权限、版本、工作流及 CDN 状态。若内容错误，提升版本修复。Go CLI 的 GitHub Release 若已存在，不覆盖原附件。
5. 在全新宿主目录用公开源安装指定版本，运行一个真实任务，确认 SQLite 状态和结果、CLI 版本与校验和。确认无误再公告。

## 首次与后续授权

新包尚不能依赖已配置好的发布者。首次发布在与标签一致的干净提交上由账号持有人授权，npm 用公共源网页登录及二次确认，Cargo 使用允许创建新 crate 的短期令牌。先演练，授权后发布同一产物，核实注册表收录后再推组件标签。仓库和 CI 不保存个人令牌。

首发后分别在 npm 和 crates.io 配置 GitHub Trusted Publisher：仓库 `mudssky/jobloom`，工作流文件 `release.yml`，不指定 environment。npm 允许直接 Publish，无需额外 dist-tag 管理权。注意新配置有效期，在下一次发布前确认配置仍有效。后续推新组件标签时才通过 OIDC 发布不存在的版本。将组件标签的创建和修改权限限制给发布负责人。

## 本地演练（仓库根目录，Linux）

以下命令只做校验和打包，不上传。需要 Python 3.11+、Go stable、Rust stable、Node 24、npm、zip 和 sha256sum。CLI 使用 Go 稳定版构建，SDK 的最低 Go 版本仍由 `go/go.mod` 指定并由 CI 验证。在独立干净的 Git 检出目录中运行，避免打包未提交的改动。

```sh
out=$(mktemp -d)
scripts/release-cli.sh 0.9.0 "$out/cli"
(cd ts && npm ci --ignore-scripts && npm pack --pack-destination "$out")
python3 scripts/release.py ts/v0.9.0 --archive "$out/jobloom-0.9.0.tgz"
npm publish "$out/jobloom-0.9.0.tgz" --dry-run --ignore-scripts --registry=https://registry.npmjs.org/ --access public
cargo package --locked --manifest-path rust/Cargo.toml
cargo publish --locked --dry-run --manifest-path rust/Cargo.toml
python3 scripts/release.py rust/v0.9.0 --archive rust/target/package/jobloom-0.9.0.crate
```

发布后给两个归档检查命令追加 `--registry verify` 进行公开包比对。Go 使用 `go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.9.0` 核实模块标签能解析，并执行 `jobloom --version` 核对；CLI 未加入 PATH 时从 Go 安装目录运行。
