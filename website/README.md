# JobLoom 官网

这里是中英双语静态产品站，独立于 [React 运维控制台](../webui/README.md)。官网不挂载业务 API，不连接访客的数据库；下载的示例由开发者在自己的机器上运行。

## 维护者预览

从完整源码仓库的 `website/` 目录执行。使用 Node.js 24 LTS、npm 和 `package.json` 指定的 pnpm。官网会先编译同仓 TypeScript SDK，因此需要安装 `ts/` 的锁定依赖。

```sh
npm --prefix ../ts ci --ignore-scripts
pnpm install --frozen-lockfile --ignore-scripts
pnpm run dev
```

打开终端打印的地址。中文位于根路径，英文位于 `/en/`。部署到子目录时，在构建和检查前设置 `JOBLOOM_SITE_BASE`（例如 `/jobloom/`）。最终只需托管 `dist/`；ZIP、视频、英文页面和字体都使用同一前缀。修改 TypeScript SDK 后重新构建，避免沿用之前的发行文件。

## 开发者入口

- 首页的「在浏览器运行第一个任务」按需加载同仓 TypeScript Worker，入队一篇文章，执行一次，再按 ID 查询状态和结果。每次使用独立 Memory，输入不发送给本站。需要支持 Web Crypto 的现代浏览器和 HTTPS 或 localhost。
- 在已有项目安装时优先使用 npm、crates.io 或 Go 模块；Python 使用带子目录的 Git 固定版本。试跑 ZIP 是独立选项，不需要先安装公开包。
- `/examples/typescript/sqlite/` 等页面展示独立单文件，语言和后端分别选择。切换后端更换源码，不会迁移数据。
- `/guide/` 从真实任务切入：发布端和索引 Worker 分进程运行；Node.js 表单示例提供本机 HTTP 请求和状态链接；Go CLI 可只读观察队列。
- `/files/jobloom-{typescript,python,go,rust}.zip` 在构建时从 SDK、迁移资源、示例和许可文件生成。每份有一个项目目录和 `START-HERE.md`，无需检出仓库或假定 SDK 已在包管理器发布。仅 TypeScript 的 Memory / SQLite 示例不需下载额外依赖；其他路线首次运行通常需要联网。
- 控制台截图及无声视频取自使用合成数据的本机示例。更新素材时只用演示数据，不录制凭据或真实服务地址。图标、字体、OpenAPI 和扩展契约从同仓来源读取。

## 验证

先构建，再测试静态产物。所有命令都在 `website/` 目录中运行。

```sh
pnpm run verify
pnpm exec playwright install --only-shell chromium
pnpm run test:browser
```

`verify` 执行 Astro 类型检查、SDK / 官网构建、双语链接与下载包内容校验。四份 ZIP 逐项核对 SDK 源码或编译产物、清单与包内锁文件，SQL、Lua、时区名称和转换规则须与 `spec/v1` 字节一致。仅 SDK 打包输入变化时，CI 到此为止。官网或示例等完整变更另跑浏览器和解压运行测试。浏览器检查包括真实执行、改写后重跑、脚本失败时不显示成功、键盘操作、语言切换、复制和下载。已安装 Chrome 时也可用环境变量 `JOBLOOM_CHROME` 指向可执行文件。

访客验收需要 POSIX shell、Python 3.10+（含 venv 和 pip）、Go 1.24+、当前稳定版 Rust、C 工具链、Node.js 24 和 npm：

```sh
pnpm run test:examples
```

这会从临时回环 HTTP 服务下载四语言 ZIP，分别在全新临时目录执行页面中的 Memory 和 SQLite 命令，检查本地 HTTP 请求、独立宿主接入、跨进程任务状态和索引文件。完整验收使用下面一条替代命令，额外需要本机 Docker；只使用 [仓库脚本](../scripts/test-services.sh) 创建并清除的隔离 PostgreSQL 与 Redis，不读取个人连接配置。

```sh
pnpm run test:services
```

这两项使用经过审查的本地构建产物作为可执行输入，不应对来历不明的静态站点或 ZIP 运行。
