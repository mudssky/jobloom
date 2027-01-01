# JobLoom 共享与联邦运维控制台

正式应用位于 `src/`。React + TypeScript 只调用 [Ops v1](../spec/v1/ops.md) 定义的操作，不依赖业务 Web 框架、Worker 或 CDN。**界面不授予权限**：所有写操作都要由宿主或网关逐次鉴权。没有配置上游时不会自动加载演示数据。

## 接入正式应用

把构建后的 `dist/` 放在宿主管理接口的同一目录下，例如 `/_jobloom/`。入口必须以斜杠结尾或指向 `index.html`。保留 `assets/` 和许可证文件；不要把找不到的 API 请求回退到 HTML。默认的 `jobloom-config.json` 只显示读操作，写权限提示、CLI 服务清单和安全要求见[控制台挂载契约](../spec/v1/webui.md)。

```html
<iframe title="任务中心"
  src="/_jobloom/?layout=embed&amp;theme=auto&amp;lang=zh-CN"
  style="display:block;width:100%;height:calc(100dvh - 56px);border:0;color-scheme:inherit">
</iframe>
```

- `layout=embed` 用顶部页签，不与宿主侧栏争用空间。`standalone` 有独立侧栏。导航在内存中完成，不修改父页面路由。
- `theme=auto|dark|light`；自动模式跟随浏览器或 iframe 上的 CSS `color-scheme`。语言用 `lang=auto|zh-CN|en`，默认按浏览器偏好选择、最后回退英语。运行时可在「外观与设置」切换语言、主题，不重置筛选、分页和待确认目标。
- 仅连接当前挂载点。优先使用宿主已验证的会话，Cookie 鉴权要由宿主做 CSRF 防护。必要时在「访问权限」输入**当前站点**的 Bearer 凭证，只存在本页内存；不要在 URL、配置文件或前端包放凭据。不要把上游令牌交给浏览器。
- 联邦列表每服务独立分页。提交前核对目标；`outcome_unknown` 时先查原服务，界面不会自动重复写入。立即运行收到 202 仅表示受理，界面会短时查询对应执行 ID 的历史。
- 「定时调度」分本地回调和直接入队。入队计划需要 `ops:dispatch` 和宿主的目标授权。用「查询或创建」核对完整 ID 和版本，替换时重新提供获准的非敏感输入。注销不取消已投递的任务，重建需确认注销版本。手动派发结果未知时，在原服务按回执 ID 核实，不要换 ID 重发。
- 从仓库根运行 `(cd go && go run ./webui/example)`，在只读控制台查看 `digest.hourly` 已入队但任务进入死信，以及 `digest.build` 批次重开后的两代收尾。示例数据由启动前的 SDK 调用产生，挂载控制台不启动 Worker。
- 「队列治理」可暂停整个队列（包括还没有任务的命名队列）或其中一种任务类型。暂停只挡新领取；恢复只解除选中的那一项，不能覆盖其他暂停、资源限制或 Worker 排空。暂停列表未加载完时，不要把未显示的范围当作已恢复。有独立 `ops:maintenance` 权限时，可一次作废全服务最多 64 个过期等待任务，不删除历史。
- 「死信箱」只预览独立任务。队列、类型及获准公开的错误码精确匹配，结束时间按 UTC 左闭右开。一次确认同一服务、同一页的 1–100 条死信及每秒启动数（默认 10）；切换服务、筛选、分页或身份会清空选区。刷新后即使 ID 相同，令牌变化也须重新选择。逐条区分已入队、状态已变、失败和待核实；重入队不代表执行成功。批次失败项从「批次运行」或「任务队列」查看。
- 队列治理和死信重放分别要求服务支持对应查询，并具有明确的写权限。只读、旧服务或断连时不发送治理写入；不会把带令牌的重放降级为仅凭 ID 的批量重试。
- 队列计数是当前留存记录的全量统计。图表按每服务已完成与死信各至多 100 条最新创建的任务抽样，按结束时间分桶，重放可能改变曲线。它不是历史吞吐监控。概览每 30 秒刷新；列表按需刷新。

## 开发与验证

在本目录使用 Node 22.22.2+（22.x）或 24.15.0+，以及 `package.json` 指定的 pnpm；`../ts/` 仍是独立的 npm SDK。Vite 直接读取其浏览器入口，不导入任何数据库驱动。Tailwind + shadcn/ui 组件和 IBM Plex 字体随包分发。TanStack Router 使用内存路由，Query 按身份隔离缓存。i18next 的中英文词典、插值参数和交互状态由测试检查。

```sh
pnpm install --frozen-lockfile --ignore-scripts
pnpm run verify
pnpm exec playwright install chromium
pnpm run test:browser
```

`pnpm run gen` 从 OpenAPI 刷新类型；`verify` 依次检查生成结果、类型、Biome、Vitest 并生产构建。运行时响应校验器由构建过程编译，不下载契约、不在浏览器执行动态代码。可用 `JOBLOOM_CHROME` 指定已安装的 Chromium 可执行文件。浏览器测试只在测试进程内注入故障。开发服务器本身不提供业务数据源；需要使用同源宿主。

前端改动后，从仓库根运行 `python3 scripts/sync-webui.py --write` 更新 Go 和 Rust 包内的静态副本，再执行 `python3 scripts/check-webui.py`。后者先逐字节校验，再在临时目录启动 Go、Axum、CLI 直连及联邦四个真实服务进行浏览器验证，退出时关闭。若只需使用现成界面，无须前端开发工具，直接看 [Go](../docs/go.md) 或 [Rust](../docs/rust.md) 接入说明。

## 离线原型（不打入正式应用）

直接打开[第二版](prototype/v2/index.html)即可离线试用，无需安装 Node 或启动服务。[第一版](prototype/index.html)保留用于对照。第二版复用第一版的数据、页面与交互，请保留整个 `prototype/` 目录，字体、脚本和样式均在本地。

所有名称、任务和时间均为合成数据，不请求真实 API，不保存凭据或浏览器状态。角色切换和故障演练只用于展示交互，不能替代服务端鉴权。页面时间采用 UTC+8，刷新只会推进模拟快照。重载页面或在「演示设置」中重置即可恢复初始状态。

### 第二版原型：独立运行与宿主嵌入

| 入口 | 导航与外观 |
| --- | --- |
| [宿主嵌入](prototype/v2/index.html?layout=preview)（默认） | 拾页是示例业务系统。左侧只有宿主导航，JobLoom 的 5 个页面使用横向页签。右上角可在宿主与独立模式间切换。 |
| [仅任务面板](prototype/v2/index.html?layout=embed) | 不渲染示例宿主、布局切换器或 JobLoom 侧栏，适合放入现有后台。预览中点「更多选项」旁的展开图标也可临时进入，再点一次返回。 |
| [独立运行](prototype/v2/index.html?layout=standalone&theme=dark) | JobLoom 自己提供侧栏，窄屏收到导航抽屉。这里演示的是未来独立 CLI 控制台的外观，不会启动 CLI。 |

配色和布局都可以在不重载页面的情况下切换，已选死信、筛选条件、当前服务与权限保持不变。太阳、月亮和显示器分别表示浅色、深色和自动。窄屏点右上角外观图标，或从「更多选项 → 外观与布局」选择。嵌入与否和服务数量无关；可另加 `service=catalog`、`media` 或 `index` 从对应的单服务示例开始。

把原型放进已有页面时，请给面板分配实际可用高度。例如宿主有 56px 高的顶栏，剩余区域可这样预览：

```html
<iframe title="任务中心"
  src="./prototype/v2/index.html?layout=embed&amp;theme=auto"
  style="display:block;width:100%;height:calc(100dvh - 56px);border:0;color-scheme:inherit">
</iframe>
```

宿主在容器上设置 CSS `color-scheme: light` 或 `dark`，自动模式通过浏览器的 `prefers-color-scheme` 跟随。仅设置宿主自己的 `.dark` 类而不声明 `color-scheme` 不会传给 iframe；也可显式传 `theme=light` 或 `theme=dark`。原型不访问父页面 DOM，不接收跨窗口指令，不在地址中传递凭据。这里只验证呈现方式，不是生产环境的登录或授权方案。

### 原型体验顺序

1. **从概览定位异常**：点队列名查看任务，点死信数直达该队列失败项。柱形表示所选时段内完成或失败的尝试记录，重放不会抹掉历史。
2. **核对后重放**：初始为只读。右上角切换至「运维员」，在死信箱勾选一条内容采集任务，再全选该服务。确认目标后查看逐项回执：已取消批次的条目不能单独重试。
3. **检查调度和批次**：立即运行订阅源扫描，观察受理、运行与完成，自动排期不变。查看批次的进度与预计时间，试用暂停、恢复、取消、克隆及仅重跑失败项。
4. **模拟 Redis 恢复**：打开媒体处理的服务健康详情，模拟恢复和排空。重连后远端调度可继续，本地旧任务不会复制回远端。
5. **切换查看范围**：点「全部服务」或独立侧栏中的服务名；「演示设置」还能切换单服务、空数据、读取失败与并发冲突。不同服务的同名资源不能混选。搜索索引始终仅授予读取权限。嵌入模式手机端保留任务页签，左上角仅打开宿主导航。

键盘：`Ctrl / ⌘ + K` 搜索，`Esc` 关闭浮层。显示名称来自演示映射，不要求上游返回任务载荷。

## 字体与依赖许可

正式构建将第三方许可证写入 `NOTICE.txt`，保留 `shadcn-LICENSE.txt` 和 `OFL.txt`。

拉丁字体使用未修改的 IBM Plex Sans 和 IBM Plex Mono（Fontsource 6.0.2），由 IBM 提供，按 [SIL Open Font License 1.1](prototype/fonts/OFL.txt) 分发。中文使用设备本地字体。
