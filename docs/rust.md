# Rust 接入与运行边界

在 `rust/` 运行 `cargo run --example basic`，先确认入队和处理成功。默认库不加载 SQL、Redis 或 Web 框架。单次 `run_once` 只预占一个执行槽，返回已确认处理的数量，而非业务成功数。常驻执行使用 `start` 或 `start_with`。

## 存储与迁移

- **自管单机文件**：启用 `sqlite`，使用 `JobLoom::sqlite("queue.db").await?` 创建文件和基线。宿主已有数据库应显式传入 `SqliteBackend::from_pool`，由宿主逐连接配置外键、忙超时和 WAL。
- **PostgreSQL**：启用 `postgres`，通过 `PostgresConfig` 指定 DSN、命名空间及是否迁移。仅在受控初始化或升级时启用 `auto_migrate`。启用 `enable_listen_notify` 后，同一 Tokio 运行时内匹配数据库、身份、安全设置和物理命名空间的句柄复用专用监听连接；通知丢失时仍按轮询周期检查。领导权采用有期限的代次租约。
- **独立 Redis**：启用 `redis`，通过 `RedisConfig` 配置 URL 与键前缀。禁用键淘汰，按业务要求决定持久化。治理前缀必须使用默认 `FailClosed`。仅在独立的非治理前缀上显式启用 `FallbackMemory` 时，明确标记 `.disposable(true)`、没有提交回执且尚未发送的新独立任务可降级。失联时已发请求可能返回 `outcome_unknown`，必须核对原服务。
- **命名**：SQL 名称从 `DatabaseNamingConfig` 生成，未指定前缀默认为 `jobloom_`。更换后端或前缀不是迁移；已有旧表但没有受支持的迁移记录时拒绝写入。

事务入队示例（启用 sqlite，已有相同数据库的 `store`）。业务更新和入队共用 `tx`，提交责任在调用方。

```rust
let mut tx = store.pool().begin().await?;
let request = loom.enqueue("catalog.refresh", 42)?.submission_id("catalog:update:42:1").build()?;
// 在同一 tx 中更新宿主业务表。
store.enqueue_in_tx(&mut tx, request).await?;
tx.commit().await?;
```

当出现 `JobLoomError::SqliteBusy { code: 517 }`，应由调用方回滚并重启整个事务。连接中断时不能把提交结果未知理解为已回滚。Schema 仅限指定命名空间，宿主迁移应在 Worker 启动前完成。

## 运行与运维

- 当前源码要求 SQL 0006 / Redis 0004。[先排空旧版本再升级](best-practices.md#6-启用队列治理与回滚)。旧 Redis 前缀使用 `RedisBackend::upgrade_storage(&config, 16).await?` 逐页升级，直至 `done` 且版本为 0004。
- 处理器可用 [`ctx.step("parse@v1", parse).await`](../rust/README.md#reuse-a-step-on-retry) 复用同一 Job 先前提交的小型 JSON 结果。传入惰性闭包，结果类型变化就换版本键。外部副作用须另做幂等。启用本机回退的 Redis 句柄不支持步骤。
- 队列与类型暂停只影响新领取，执行超时从预占开始，过期时间只禁止新开始。独立死信用 `ReplayTarget` 保留原 ID 与令牌。自动清理通过 `RuntimeOptions::maintenance` 单独配置，依赖独立维护租约。示例与 API 见 [Rust SDK](../rust/README.md)。
- `register_job_with_options` 的资源门限由同一个 JobLoom 的处理器共享，不是集群总额度。启用结果缓存时传正 TTL 和入队 `cache_key`；只有完成写入已确认才填充缓存。
- `register_schedule` 支持五字段和六字段 Cron，默认 UTC。手动执行用 `trigger_schedule_now` 等结果，或 `accept_schedule_now` 只等待受理；后者依赖宿主 Tokio 运行时继续存活。
- [直接入队](../rust/README.md#dispatch-without-a-local-callback)使用不同的计划 ID，配置 `with_dispatch_policy`，通过 `declare_schedule` 明确创建。仅调度进程用 `concurrency: 0`；`dispatch_schedule_now` 回执不表示任务成功。提交带 `on_finish` 的批次后，用 `list_run_finishes` 核对各代收尾。
- `observe()` 提供有界、无原始载荷的状态事件，消费落后需要重新查询快照。失去租约时终止等待并通知 `JobContext.cancellation`；宿主创建的派生任务应主动响应该信号。
- `OpsService::read_only` 只接受查询能力和健康快照。启用控制操作需同时配置 `with_writes()`、`with_authorizer(...)`，并检查具体权限。只在确认安全时用 `with_public_labels` 开放阶段和错误标签。HTTP 路径及权限见 [Ops 契约](../spec/v1/ops.md)。

### 内嵌控制台

启用 `webui` 后，`WebUiService::new(OpsService::new(loom))` 是可挂到 Tower 的静态资源与运维组合服务，运行期不读取源码仓库。启用 `webui,axum` 时可用下面的方式接到原后台（注意挂载前缀末尾的斜杠）：

```rust
let ui = jobloom::WebUiService::new(jobloom::OpsService::new(loom));
let router = axum::Router::new().nest("/_jobloom/", ui.into_router());
```

接口默认只读，不等于可信身份。宿主仍要认证读取；已启用写接口与授权时可额外调用 `ui.with_permissions([jobloom::Permission::Control, jobloom::Permission::Replay])` 显示对应操作。可在 `rust/` 执行 `cargo run --features webui,axum --example webui` 体验回环示例，按回车结束。主题与语言见[共享控制台](../webui/README.md)。
