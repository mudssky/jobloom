# JobLoom 0.1.0 组件首发与发布门禁

## Goal

准备 Go 模块与 CLI、npm 和 crates.io 独立发版，按确认范围发布并在独立项目验收；不发布 Python。

## 范围与边界

- 组件独立使用 go/v、rust/v、ts/v 标签；不创建整仓标签，不发布 PyPI，不部署官网。
- 对 npm 与 crates.io 首发使用一次性本机授权，凭据不进入构建目录、命令参数或仓库。后续支持 GitHub OIDC。Go 组件标签本身即公开发版，先确认范围。
- 已有的交接文档删除和原型草稿不属于本任务。

## 验收

- [x] 发布校验明确校验版本、CI 的提交、包内容和目标仓库；CLI 能报告安装版本并能打包六个平台。
- [x] 在独立目录完成 npm 与 Rust 打包、安装、运行示例和发布演练。
- [x] 确认发布范围内的组件已发布，核对公共来源、版本与实际安装结果。缺少授权时保留阻塞状态及后续步骤。

## 验证与交付

授权范围：Go 模块和六个平台的 CLI、公开 npm 与 crates.io 的 jobloom 0.1.0；不发布 Python。候选提交 `9d7b183401d2493dd61be25936a84e1261a5b613`，Spec v1、SQL / Redis 修订 0001。

- 新增三类组件标签发布流程和只做演练的手动入口；正式触发校验 main 的已通过提交、版本和归档，使用注册表已有内容比对避免重复上传。没有将发布凭据写入项目。
- 本地通过 Go vet、CLI race、脚本 Ruff、actionlint、发布规则测试和 Betterleaks 扫描。六个本地归档检查哈希、平台、零 CGO 与 MIT 许可，在 Linux amd64 执行版本检查。
- 干净检出后分别使用 npm pack / publish --dry-run 和 cargo package / publish --dry-run。独立安装 npm tarball 和运行 Rust crate 内的 SQLite 示例均得到 completed，TS 在独立项目通过严格类型检查。修正了 Cargo 演练可能只留下临时文件、npm 相对归档路径被当作 Git 仓库和 CI 仅过滤标签未指定分支的三个问题。
- 规范：无需更新 — 发布人操作集中在 docs/releases.md；门禁由测试和工作流执行，没有修改协议和存储。

### 公开结果

- Go 与 npm 的首发提交为 `9d7b183`，对应 [10 项 CI 全部成功](https://github.com/mudssky/jobloom/actions/runs/52933901425)。组件标签均核对远端解引用后的 SHA，不修改既有标签。
- Go 官方代理返回 `github.com/mudssky/jobloom/go@v0.1.0`。在新模块安装并运行 SQLite 示例，单独执行 go install，CLI 报告 0.1.0、Spec v1。已从 [GitHub Release](https://github.com/mudssky/jobloom/releases/tag/go/v0.1.0) 下载六个归档及 SHA256SUMS，逐个验证哈希、目标平台、零 CGO 和 MIT 许可；实际启动 Linux amd64。
- [公共 npm](https://www.npmjs.com/package/jobloom/v/0.1.0) 的 latest 是 0.1.0，公开归档与本地打包内容一致。在隔离项目中不带凭据安装 0.1.0，实际跑通读时长示例及 README。首发后注册表曾短时返回暂存占位版本，未重复上传。
- ts/v0.1.0 标签的首次工作流在 npm dry-run 时因版本已存在而退出，没有再次上传。修订 `1a8d478` 改为先核对、按需发布并增加 CDN 读取等待时间，SDK 源码与原标签完全相同。[重新验证](https://github.com/mudssky/jobloom/actions/runs/52935427218) 确认公开内容一致、没有再上传。

### Rust 首发与后续授权

Rust 候选提交更新到 `1a8d478`，仅修复工作流和注册表验证等待逻辑，SDK 文件不变。[CI](https://github.com/mudssky/jobloom/actions/runs/52935427037) 10 项通过，[Rust 发版演练](https://github.com/mudssky/jobloom/actions/runs/52935431956) 和本地干净检出下的打包验证均成功。正式发布 [jobloom 0.1.0](https://crates.io/crates/jobloom/0.1.0)，公开包未撤回，归档内容、提交标识、公开校验和与独立消费者 Cargo.lock 一致。新建项目从 crates.io 安装运行 Memory 和 SQLite，两次均输出 completed，SQLite 回查仅一次执行。已推 rust/v0.1.0 标签并通过[发布校验](https://github.com/mudssky/jobloom/actions/runs/52936659753)，[API 文档](https://docs.rs/jobloom/0.1.0/jobloom/) 已可访问。

下一轮自动发布前，包所有者还需在 npm 与 crates.io 分别确认 Trusted Publisher 绑定。未发布 Python，未部署官网。
