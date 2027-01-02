# Go 接入与 CLI

以下命令针对 v0.8.0 的 `go/` 模块，要求 Go 1.24+。先按 [独立示例](../go/README.md) 用 Memory 跑通注册、入队和 `RunOnce`。后端由宿主持有：`Open` 成功后通过 `jl.New(jl.WithBackend(store))` 注入，停止接单并等待在途任务和宿主事务结束后再 `Close`。切换后端或前缀不会搬迁任务。

## 选择存储

下文 `jl` 指 `github.com/mudssky/jobloom/go`，驱动分别位于该模块的 `backend/sqlite`、`backend/postgres` 和 `backend/redis`。

| 场景 | 打开方式 | 注意事项 |
| --- | --- | --- |
| 进程内测试 | `jl.New()` 或 `jl.NewMemoryBackend()` | 进程退出即丢失，不在实例间共享 |
| 单机文件 | `sqlite.Open(ctx, sqlite.Config{DSN: "queue.db", AutoMigrate: true})` | 示例为首次初始化。可写文件默认 WAL、外键、立即写事务及每连接 5 秒忙超时；宿主管理日志模式时用 `PreserveJournalMode: true` |
| 多实例 SQL | `postgres.Open(ctx, postgres.Config{DSN: dsn, EnableListenNotify: true})` | 示例假定已迁移。领取用 `SKIP LOCKED`，通知只加速唤醒，丢失后仍轮询 |
| 独立 Redis 7+ | `redis.Open(ctx, redis.Config{URL: dsn, KeyPrefix: "catalog"})` | 不支持 Cluster。使用独立命名空间、禁止淘汰，按可承受的丢失窗口配置持久化 |

SQL 的 `Config.Naming` 接受 `jl.DatabaseNamingConfig{Schema: "ops", TablePrefix: "catalog_"}`。SQLite 忽略 schema；默认表前缀为 `jobloom_`。只用小写 ASCII 标识符，最终表名和索引名不超过 63 字节。所有实例须对齐命名与迁移版本；先用 CLI 迁移，或仅在受控初始化时启用 `AutoMigrate`。无版本旧表、未知版本或校验漂移不能自动接管。Redis 的 `KeyPrefix` 是完整键前缀，默认 `jobloom`。

PostgreSQL 的 LISTEN 和每个活跃的 `PostgresLeaderLock` 分别使用查询池以外的专用会话；为它们预留连接，不能经事务级连接池复用。连接身份、安全参数和物理命名空间一致时，监听句柄共享专用会话，最后一个订阅者关闭时释放。断连或租约失效会触发 `guard.Lost()`。自动派发仍在数据库内核对租约代次、时效及本次触发时间，不能凭本地领导状态决定执行。

SQLite 自管写入在进程内按文件排队。等待可由上下文取消，表前缀不隔离文件锁。等待数据库连接时不占用文件写入名额。宿主自己开启的事务、其他进程和其他语言仍须遵守 SQLite 的单写者限制。

## 业务事务与 Worker

下面的 SQLite 示例把业务更新和入队放进同一个事务。宿主为每次业务变更提供稳定、非空的 `changeID`，并确保 `apply` 自身幂等。生产者和 Worker 使用相同的队列名。

```go
package catalog

import (
    "context"
    "database/sql"
    "encoding/json"

    jl "github.com/mudssky/jobloom/go"
    "github.com/mudssky/jobloom/go/backend/sqlite"
)

// Publish 将业务变更和对应的 Job 一起提交。
func Publish(ctx context.Context, store *sqlite.Backend, changeID string,
    payload json.RawMessage, apply func(*sql.Tx) error) error {
    tx, err := store.DB().BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()
    if err := apply(tx); err != nil {
        return err
    }
    _, err = store.EnqueueInTx(ctx, tx, jl.EnqueueRequest{
        Queue: "catalog", JobType: "catalog.refresh",
        SubmissionID: changeID, Payload: payload,
    })
    if err != nil {
        return err
    }
    return tx.Commit()
}

// Serve 运行常驻 Worker，直到宿主取消 ctx。
func Serve(ctx context.Context, store jl.Backend, refresh jl.JobHandler) error {
    loom := jl.New(jl.WithBackend(store), jl.WithRuntime(jl.RuntimeOptions{
        Queue: "catalog", Concurrency: 4,
    }))
    if err := loom.RegisterJob("catalog.refresh", refresh); err != nil {
        return err
    }
    return loom.Start(ctx)
}
```

PostgreSQL 对应 `store.Pool().Begin(ctx)`、`store.EnqueueInTx(ctx, tx, req)`、`tx.Commit(ctx)` 和 `tx.Rollback(ctx)`。两种后端都只借用同库事务，不替调用方提交、回滚或重试。SQLite 遇到 `errors.Is(err, sqlite.ErrBusySnapshot)` 须回滚并从头重做整个事务；不要在旧快照上反复入队。提交断连或 `jl.ErrOutcomeUnknown` 不代表回滚，应先核对原存储和业务记录。

- `WithSubmissionID` 在同一队列的回执保留期间识别同一提交，`WithDedupKey` 只合并活跃任务。独立任务的严格原子批量入队用 `EnqueueBatch`，需要统一暂停、并发上限和进度时用 `SubmitRun`。提交回执不替代外部副作用的幂等性。
- 先注册再 `Start(ctx)`；默认处理 `default` 队列、并发 1、租期 30 秒，约每 10 秒续租。取消启动上下文后停止领取，默认最多等待 30 秒。失租或超时会取消处理器上下文，Go 不会强杀宿主 goroutine。遇到 `jl.ErrFencingMismatch` 不可用旧凭证重写结果。
- 处理器通过 `job.Payload` 读取 JSON，可设置 `job.Result`；返回普通错误按策略重试，默认总计 3 次。用 `jl.RetryAfter(delay, err)` 覆盖退避，`jl.Permanent(err)` 直接进入死信。不要在错误中写入敏感数据。用 `jl.IsCode` 或 `errors.Is` 判断错误，不匹配提示文本。
- 对重复开销高的计算，在处理器内调用 [`jl.Step(ctx, "parse@v1", parse)`](../go/README.md#reuse-completed-steps-checkout)。传入函数，不要提前启动计算。业务语义变化就换版本，外部写入仍须幂等。存储错误原样返回或用 `%w` 包装。
- `WithRateLimit` 按同一 Loom 的资源名共享额度，不是集群配额。`WithCache` 需要正 TTL 和显式版本化 `WithCacheKey`。`Observe()` 是有界、可能丢事件的摘要流，不是审计日志。
- `RegisterSchedule` 接受 `jl.Every` 或 `jl.Cron`，默认 UTC 和 CAS；可指定 IANA 时区与 `jl.ScheduleModeLeader`。`TriggerScheduleNow` 等待结果，`AcceptScheduleNow` 仅等待受理，后者需要宿主保持运行。

## Redis 断连与恢复

启用队列治理或步骤存档须使用默认 `jl.FallbackFailClosed`。从 0001–0003 升级时，先隔离旧写入端，再用 `redis.UpgradeStorage(ctx, cfg, 16)` 逐页处理，直到 `Done` 为真且 `Version` 为 0004，不能用 SQL 的 `db upgrade` 替代。见[切换与回滚](best-practices.md#6-启用队列治理与回滚)。下面的可丢弃任务回退仅适用于另设的非治理前缀。

默认 `jl.FallbackFailClosed`。使用 `redis.Config{URL: dsn, Fallback: jl.FallbackMemory}` 后，还须在入队时显式传入 `jl.WithDisposable()`。只有已确认断连、尚未发送且没有提交回执的新独立任务才能进入本进程 Memory。进程退出可能丢失这些任务；不同进程、Redis 和 Memory 不共享去重与 fencing。已发请求丢失响应时不要转投本地；不能接受丢失的业务应维持默认策略并使用持久化 outbox。

断连时不接管远端任务、批次、调度、领导权或共享缓存。恢复后新任务走 Redis，本地延迟、重试、运行中任务仍在原 Memory 实例处理，不回灌。排空期间健康状态仍为 `redis_memory_fallback`、`degraded=true`，但 Redis 上的调度和租约回收可以先恢复，不必等本地延迟任务到期。详见 [Redis 边界](../spec/v1/redis-model.md)。

## 运维挂载与 CLI

`loom.HTTPHandler()` 默认只读，**不等于已鉴权**；可信本地以外的读取也要通过 `jl.WithOpsAuthorizer` 校验。开放写入还需 `jl.WithOpsWrites()` 和相应权限。只查询时可用 `jl.ReadOnlyHTTPHandler(reader, health)`，无需注册处理器。用 `http.StripPrefix` 挂载时，客户端基址保留完整挂载前缀，不附加 `/api/v1`。

在 `go/` 构建。以下 SQLite 示例只操作当前目录的示例文件；真实连接串和凭据使用环境注入，不放在参数或日志里。

```sh
CGO_ENABLED=0 go build -o jobloom ./cmd/jobloom
./jobloom help
export JOBLOOM_DSN=sqlite:queue.db
./jobloom db upgrade
./jobloom job list --queue catalog --status dead --limit 20 --json
./jobloom run list --json
# 空库初始化和已有库升级是两种不同的脚本，按需选一种
./jobloom db upgrade-sql --driver postgres --schema ops --prefix catalog_ > init.sql
./jobloom db upgrade-sql --driver postgres --schema ops --prefix catalog_ --from 0002 > upgrade.sql
```

从列表选定任务后，用 `./jobloom job steps "$JOB_ID" --json` 查看[提交和最近复用的尝试号](../spec/v1/ops.md#step-timeline-m10)。不返回步骤键或结果。`present:false` 表示任务不存在，和存在但还没有存档不同。

- 直连用 `--dsn` 或 `JOBLOOM_DSN`，支持 SQLite 的 `sqlite:`、`file:` 和 PostgreSQL、Redis URL。查询默认只读，不启动 Worker。用 `--prefix`、`--schema` 对齐宿主；Redis 只用 `--prefix`。
- **通常用 `db upgrade`**：停写并备份后，让 CLI 连接 SQL 库，自动核对并补齐缺少的迁移；可重复执行。
- **需要审查脚本时用 `db upgrade-sql`**：离线生成，不连接数据库。省略 `--from` 只适用于空库。已有库填当前 SQL 修订号（如用 `SELECT max(version) FROM ops.catalog_schema_migrations;` 查得的 `0002`），不是 SDK 版本。SQLite 用 `--driver sqlite`。
- 增量脚本自带事务，须在同一连接执行，遇错立即停止并回滚（如 `psql -v ON_ERROR_STOP=1` 或 `sqlite3 -bail`）。它用临时表校验迁移记录、校验和及已知表集合，需要临时表权限。起点已是最新版时仅校验；升级成功后不能重放旧起点脚本。
- 远端使用 `--endpoint`，仅支持 HTTPS 或字面回环 IP 的 HTTP 地址。写操作必须注入 `JOBLOOM_TOKEN`，由上游授权。`ops:read`、`ops:control`、`ops:replay`、`ops:dispatch` 和仅限量作废的 `ops:maintenance` 相互独立。以下命令会变更目标服务，请先确认资源 ID：

```sh
./jobloom schedule run "$SCHEDULE_ID" --endpoint "$OPS_BASE" --json
./jobloom run pause "$RUN_ID" --endpoint "$OPS_BASE"
./jobloom job retry-batch "$JOB_A" "$JOB_B" --endpoint "$OPS_BASE" --json
```

`schedule run` 仅用于回调，成功只表示已受理，用 `schedule runs ID` 查询完成状态。`job retry-batch` 按输入顺序逐条返回，需检查每项 `ok`，重排队不代表执行成功。`--json` 正常结果写 stdout，错误写 stderr；无效参数退出码 2，其他错误 1。

### 定时入队与收尾

[Go 调度器示例](../go/README.md#declarative-delivery-and-run-finishes-checkout)不需要本地业务处理器。使用 `WithDispatchPolicy` 独立授权。联邦模式还需要调用者、网关和上游均允许派发。用以下只读命令核对**同一服务**：

```sh
./jobloom schedule definitions --id "$SCHEDULE_ID" --endpoint "$OPS_BASE" --json
./jobloom schedule deliveries "$SCHEDULE_ID" --endpoint "$OPS_BASE" --json
./jobloom run finishes "$RUN_ID" --endpoint "$OPS_BASE" --json
```

`schedule declare|set-paused|unregister|dispatch` 只对已授权端点开放，从标准输入读取[完整 JSON 请求](../spec/v1/ops.md#dispatch-operations-m9)。必须核对 `expected_revision`，不能将注销记录当新建。派发响应丢失时用原 `request_id` 核对 `srun_<request_id>`；历史已清理不能证明未派发。不要把输入放进命令行或日志。

### 暂停与确认重放

```sh
./jobloom queue pauses --queue catalog --endpoint "$OPS_BASE" --json
./jobloom queue pause --queue catalog --job-type catalog.refresh --endpoint "$OPS_BASE"
./jobloom queue resume --queue catalog --job-type catalog.refresh --endpoint "$OPS_BASE"
./jobloom job dead --queue catalog --job-type catalog.refresh --limit 20 --endpoint "$OPS_BASE" --json
```

省略 `--job-type` 控制整条队列；解除类型暂停不影响整队列暂停。最后一条命令仅预览独立死信，不能直接把响应管道传给写操作。核对服务、范围、ID 和十进制令牌，手动生成固定选择，例如：

```json
{"targets":[{"id":"job_example","fencing_token":"3"}],"max_per_second":5}
```

再执行 `./jobloom job replay --endpoint "$OPS_BASE" --json < reviewed-selection.json`。逐条核对入队、冲突与未知结果，不更新原令牌再试，也不用旧的 ID 批重试作为回退。按业务键定位及条件取消仅限 SDK，见 [Go SDK](../go/README.md)。

### 本地查看与联邦

`jobloom ui` 独立启动内置的[正式控制台](../webui/README.md)，不需要 Node、Web 框架或上网。默认监听 IPv4 回环端口 8787；`--addr` 仅接受字面回环 IP 与端口，端口 0 表示动态分配。打开启动输出中的 `console` 地址，服务会校验 Host 和来源；`--json` 仍返回 `mode/address/inventory`。CLI 使用 Cobra，`jobloom help job` 和 `jobloom job list --help` 可查看子命令；以连字符开头的 ID 使用 `--id=-value`。

```sh
# 二选一：只读直连使用上面的 JOBLOOM_DSN；联邦使用固定服务列表。
./jobloom ui
./jobloom ui --endpoints "catalog=$CATALOG_BASE,media=$MEDIA_BASE"
```

`GET /services` 不接受查询参数。每个服务只列出 ID、相对挂载路径和调用方与目标共同允许的权限提示。直连的服务为 `local`，路径 `/api/v1/...`，始终只读；联邦请求使用 `/services/{id}/api/v1/...`，不会将浏览器凭据、Cookie 转发给上游。静态页面不携带密钥，可以在登录前显示；服务清单与 API 单独鉴权。

- `JOBLOOM_UI_TOKEN` 为调用方 Bearer 凭据，设置后清单和读取都须鉴权。每个上游单独配置，如 `JOBLOOM_UPSTREAM_CATALOG_TOKEN`。
- 调用方 `JOBLOOM_UI_SCOPES` 与上游 `JOBLOOM_UPSTREAM_CATALOG_SCOPES` 各自默认仅 `ops:read`，使用逗号分隔。联邦写操作要求 `--allow-writes`、双方凭据和双方对应授权同时满足，且只发给选中的一个服务。写入结果未知时先核对该服务，不盲重试。完整路径、分页和权限见 [Ops 契约](../spec/v1/ops.md)。

### 在已有 Go 后台中挂载

只在宿主入口导入 `github.com/mudssky/jobloom/go/webui`，不需要引入 CLI。下例默认只读，外层应先验证用户身份。挂载路径以斜杠结尾，剥离前缀时保留请求开头的 `/`。

```go
ops := loom.HTTPHandler()
mux.Handle("/_jobloom/", http.StripPrefix("/_jobloom", webui.Handler(ops)))
```

若已有带鉴权和写控制的 `ops`，可传 `webui.Handler(ops, jl.OpsControl, jl.OpsReplay)` 显示相应操作。这里的权限只影响按钮，不能替代宿主侧的鉴权、授权与 CSRF 防护。运行 `go run ./webui/example` 可在回环临时端口体验此挂载。
