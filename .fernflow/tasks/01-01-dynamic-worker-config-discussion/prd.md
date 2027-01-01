# 讨论：JobLoom 是否需要支持轻量动态配置 / Worker 运行时配置下发

## 触发问题

在使用 JobLoom 编排多语言外部 Worker（如 FeedLoom 控制面 + Python/TS 爬虫 Worker）时，出现两类配置需求：
1. **业务级配置**（如站点翻页上限、关键词、过滤条件、目标 URL、频率等）
2. **Worker 运行时通用配置**（如并发数 `concurrency`、轮询间隔 `poll_interval`、代理地址、限流、日志级别等）

需要讨论：是否需要引入独立配置中心？还是 JobLoom 框架层本身提供轻量动态配置能力？

## 核心边界待讨论

### 用户明确倾向与已确认边界（2027-01-01）
- 倾向于在 **JobLoom 框架层内置轻量统一配置中心能力**（复用现有 DB，无需引入外部 Apollo/Nacos），让所有使用 JobLoom 的业务系统都能开箱复用：
  - **全局运行参数热调（上限语义）**：修改并发上限属于**天花板约束**（`global_limit` 跨集群总上限 + `local_limit` 单 Worker 进程内槽位上限 + `draining` 停接新活）；当前在线容器/Worker 未达上限时正常接活，增减物理容器数仍归运维层（Compose / K8s），JobLoom 不越权启停容器；
  - **业务默认配置与分层覆盖**：支持「全局默认 < 源/队列/服务级默认 < 实例级或单任务 payload 覆写」多层继承（如默认抓取页数、请求超时、代理开关等）；
  - **配置 Schema 注册与校验**：Worker/宿主启动时可注册 JSON Schema（类似 `worker_metadata`），职责分两层：
    1. **写时框架兜底校验**（服务端/SDK 写入 `jobloom_configs` 前校验类型、范围与必填项，防止写错配置把线上 Worker 搞崩，并拦截疑似明文凭据键）；
    2. **UI 自动渲染表单**（Ops WebUI / 宿主设置页读 Schema 自动生成表单控件、默认值与字段说明，让人在页面上改起来顺手，无需手写 JSON）；
  - **生效节奏**：PostgreSQL 开启 `LISTEN/NOTIFY` 时秒级热更；SQLite 或无 NOTIFY 场景搭现有心跳便车比对 `revision`，5–10 秒内生效；
  - **合并排期**：与 `01-01-backend-aware-runtime-defaults` 合并纳入路线图 `v0-polyglot-release` 的 `M7`（目标版本 `v0.3.0`）。

### 行业同类框架对标参考
- **River / River Pro（Go + Postgres）**：开源版仅提供单节点 `MaxWorkers` 与 `QueuePause/QueueResume`；**River Pro** 提供数据库驱动的跨节点 `GlobalLimit` + `LocalLimit`、按参数分区并发与 River UI 管控。
- **Asynq（Go + Redis）**：原生 `Concurrency` 是单 Server 进程级并发，支持队列权重和动态 `PauseQueue/UnpauseQueue`，跨节点并发限制需额外在 handler 里手写 `x/rate` Redis 信号量，不内置动态热调并发或业务配置中心。
- **Oban Pro（Elixir + Postgres）**：`DynamicQueues`（持久化在 `oban_queues` 表）+ `Smart Engine` 支持运行时不重启热调 `local_limit`、`global_limit`、`rate_limit` 与暂停/恢复，最贴近 JobLoom M7 的设计哲学。

1. **三层配置归属**：
   - **静态启动配置**（DSN、服务名、队列绑定、安全凭据）：仍由容器环境变量 / SOPS / 密钥托管，不进动态配置。
   - **业务级配置**（每条订阅/每次任务不同）：归宿主应用数据库管理（如 `subscriptions.config_json`），经 `worker_metadata` 上报 `config_schema` 后在宿主 UI 编辑，每次派发任务随 `job.payload` 下发——**无需配置中心**。
   - **Worker 进程级运行参数**（`concurrency`、`poll_interval`、`resource_limits`、暂停接活 `draining`）：JobLoom 已内置 `resource_limits` 表（支持动态限流），但是否要扩展轻量 `jobloom_runtime_config`（支持按 `service_name` / `instance_id` 热重载并发与轮询参数）？
2. **候选方案对比**：
   - **方案 A（极简，维持现状 + 增强 `resource_limits`）**：JobLoom 只保留队列/任务/动态限流，进程级配置由宿主运维（Compose env / 外部配置中心）管，不让 JobLoom 膨胀成配置中心。
   - **方案 B（JobLoom 轻量声明式 Worker Config）**：新增可选 `jobloom_worker_configs` 表（非敏感 JSON + revision），Worker 在现有心跳周期顺带拉取 revision 变更并回调 `on_config_change`，Ops UI 只读或受控编辑；严禁存放任何明文 secret。
3. **非目标与红线**：
   - 无论选哪种方案，JobLoom 均不托管明文密码/Cookie/API Key 等敏感凭据。
