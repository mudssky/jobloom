# JobLoom for Rust

A queue, batch runner and cron scheduler with fenced attempts. In-memory by
default. No external broker or web framework required.

## Install in an application

Use [crates.io](https://crates.io/crates/jobloom) and [API docs](https://docs.rs/jobloom/).
In a Cargo application choose `cargo add jobloom@0.9.0` for Memory, **or** use
the following for the standalone SQLite example (stable Rust and a C toolchain):

```sh
cargo add jobloom@0.9.0 --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
```

In a new demo project, save [reading_sqlite.rs](https://github.com/mudssky/jobloom/blob/main/rust/examples/reading_sqlite.rs)
as `src/main.rs` and run `cargo run`. This creates `reading.db` and prints
`completed | 海边散步 | 5 s`. Default features do not link SQL, Redis,
HTTP adapters or the console.

## Run one job from source

In the directory containing `Cargo.toml`, use stable Rust and choose **one**:

- [Memory](examples/basic.rs): `cargo run --locked --example basic`. No storage driver.
- [SQLite](examples/reading_sqlite.rs): `cargo run --locked --features sqlite --example reading_sqlite`. This creates `reading.db` and requires a C toolchain to build SQLite.

The worker estimates reading time and retrieves the stored result by ID.
Expect `completed | 海边散步 | 5 s`.

For a separate publisher and worker, use the same directory for both:

```sh
cargo run --locked --features sqlite --example publish
cargo run --locked --features sqlite --example index_article
```

The [publisher](examples/publish.rs) exits after admission to `articles.db`.
The [worker](examples/index_article.rs) writes `search-index.json` and
prints the same job ID.

Use `loom.start(stop)` with a `jobloom::CancellationToken` to run continuously.
`start_with(RuntimeOptions { concurrency: 4, ..Default::default() }, stop)`
sets the slot count. Callbacks must use nonblocking I/O or spawn_blocking;
honor `ctx.cancellation` when spawning additional work. Production side
effects must be idempotent. A lost lease blocks a state update, not an HTTP
request that was already sent.

To supervise startup, pass a fresh `tokio::sync::oneshot::channel()` sender
to `loom.start_with_started(options, stop, sender)`. Only `Ok(())` from the
receiver signals that checks passed and loops launched. A closed channel
without a value is **not** success. Race notification against runtime exit,
cancellation and a startup timeout. Keep supervising the runtime after
startup; the signal does not guarantee leadership or ongoing health.

| Cargo feature | Entry point |
| --- | --- |
| `sqlite` | `JobLoom::sqlite("queue.db").await?` for a managed file, or `SqliteBackend::from_pool` for host transactions |
| `postgres` | `PostgresBackend::connect(PostgresConfig { dsn, ..Default::default() }).await?` |
| `redis` | `RedisBackend::connect(RedisConfig { url, ..Default::default() }).await?` |
| `http-service` | `OpsService::new(loom.clone())` as a read-only-by-default Tower service |
| `axum` | `OpsService::new(loom).into_router()` |
| `webui` | `WebUiService::new(OpsService::new(loom))` embeds the shared console as a Tower service |

With both `webui,axum`, use `Router::new().nest("/_jobloom/", ui.into_router())`.
The default UI advertises reads only. Optional `with_permissions` hints do not
grant access to the underlying API. For a local example, run
`cargo run --features webui,axum --example webui` and press Enter to stop.

Initialize an empty SQL namespace explicitly with `auto_migrate: true` on
the first connection. Shared pools retain their owner’s connection settings.
Do not enable local Redis fallback for durable work; only newly submitted
disposable jobs are eligible. Consult the [contract](https://github.com/mudssky/jobloom/tree/main/spec/v1)
for storage, recovery, safety and compatibility.

## Reuse a step on retry

Start with a stable, versioned key. Supply a closure, not a spawned task:
the closure is never invoked on a hit. No extra store operations are
needed for handlers that do not call `step`.

```rust
use jobloom::{ExecutionResult, JobLoom};

fn register(loom: &JobLoom) -> jobloom::Result<()> {
    loom.register_job("index", |ctx, job| async move {
        let words = ctx.step_with_label("parse@v1", "parse", || async {
            // Replace this with expensive, idempotent work.
            Ok(job.payload_json["text"].as_str().unwrap_or_default()
                .split_whitespace().count())
        }).await?;
        Ok(ExecutionResult::completed(Some(words.into())))
    })
}
```

Use `ctx.step("parse@v1", || async { Ok(42) }).await?` without a label.
Return `jobloom::Result<ExecutionResult>` for automatic step handling.
A propagated commit refusal (capacity or conflict) sends the Job directly
to `dead` with `invalid_state_transition`. Failed lookups and uncertain
writes surface from `run_once` without settlement. Callback failures use
the usual retry policy. You can still return an explicit `ExecutionResult`.

A new format, input or meaning needs a new version. The owned (`'static`) result must
round-trip through serde as portable JSON: null, booleans, strings, safe
integers (±9007199254740991), arrays or objects with unique string names,
depth at most 16. Encode decimals and larger identifiers as strings. Each
Job retains at most 32 successful steps of up to 4096 UTF-8 bytes each,
16384 bytes total, including JSON quotes. Never store credentials.

A failed, cancelled or fenced call cannot publish a late success. Overlapping
calls with the same key are rejected. Capacity is checked at commit, **after**
the closure may have run. Protect external effects separately, e.g. with a
downstream idempotency key based on Job ID and full step key. After
`outcome_unknown`, let a later attempt load that key on the original store;
do not repeat the effect or the commit blindly. An incompatible saved value
fails with `invalid_state_transition`, never a silent recomputation.

Automatic retry, rescue and in-place dead replay preserve steps. A clone or
failed-member rerun starts empty. Cleanup removes steps with their Job, not
on a separate timer. Memory lasts only for the process. Explicit Redis
`FallbackMemory` handles reject both owner operations and timeline reads
even when connected; use a separate `FailClosed` handle. The read-only
`GET /api/v1/jobs/{id}/steps` timeline contains no private key or result;
`OpsService::with_public_labels` controls which labels appear.

## Claim protection and recovery

**Upgrade the whole namespace together.** Stop old producers, consumers,
controllers and maintenance processes, drain or fence active work and take
a recoverable backup. SQL revision `0006` uses the normal migration ledger;
apply it once before restarting any reader, scheduler or Worker. Older
clients already connected are not forcibly evicted. To undo a storage
upgrade, restore the backup offline; never edit ledger versions in place.
For a quiescent Redis `0001`, `0002` or `0003` prefix call
`RedisBackend::upgrade_storage(&config, 16).await?` one page at a time until
`done` and `version == "0004"`. The script selects the source from storage.
Never infer completion from an empty page.
A reader does not upgrade. Keep every governed Redis client on `FailClosed`;
reserve a separate prefix for disposable fallback traffic. Reconcile a lost
response on its original authority rather than automatically retrying it.

```rust
use jobloom::{JobLoom, ResourceLimitRequest};

async fn submit(loom: &JobLoom) -> jobloom::Result<()> {
    loom.set_resource_limit(ResourceLimitRequest::new("catalog").max_concurrency(2)).await?;
    loom.pause_job_type("bulk", "fetch").await?;
    let now = loom.backend().now().await?;
    loom.enqueue("fetch", 42)?
        .queue("bulk").concurrency_key("catalog").dedup_key("article:42")
        .execution_timeout_ms(30_000)
        .expires_at(now + std::time::Duration::from_secs(3600))
        .send().await?;
    loom.resume_job_type("bulk", "fetch").await?;
    Ok(())
}
```

- `pause_queue` and `pause_job_type` are independent and idempotent. Admission
  continues; already reserved Attempts may finish. `list_queue_pauses` shows
  active scopes, not a claimability prediction. A bounded claim can return
  empty; keep polling. SQL rechecks the current priority head on every
  call, including newly eligible work between closed resource streams.
  It does not reuse a previous claim's position to bypass a resumed type
  or Run.
- On shared backpressure, call `cooldown_resource("catalog", 5000)` explicitly.
  It only extends the store-clock gate. Replacing a limit with a zero or
  omitted interval removes ordinary pacing, not the cooldown. A Job retry
  delay never imposes a shared gate.
- Time bounds are optional on standalone admissions, chunks and Run items.
  Use integral milliseconds (timeout and cooldown: 1–86400000). Expiry
  prevents new starts, not completion. A timeout begins at reservation,
  including waits on a gate or cache fill. Watch `ctx.execution_deadline`
  and `ctx.cancellation`. A dropped future cannot undo external side effects.
  The reconciler rescues expired leases and runs `expire_jobs(16)` even
  without handlers; a host may also run a single expiry pass explicitly.
- Use `get_job_by_dedup_key(queue, key)` then
  `cancel_by_dedup_key(queue, key, &job.id, job.fencing_token)` to guard
  against a later claim or a replacement. Neither key is exposed via Ops.
- Review standalone deaths with `preview_dead_jobs(DeadJobFilter::default())`.
  Submit only confirmed `ReplayTarget { id, fencing_token }` pairs to
  `replay_dead_jobs(targets, max_per_second)`. The rate and number of
  distinct targets are each 1–100. Inspect each outcome in order. Success
  means requeued, not executed. Do not replay the query or refresh tokens.

Tower and Axum require a controller, `with_writes()` and explicit grants.
`Permission::Read` covers pause and dead-letter pages; `Control` covers
pause/resume; `Replay` covers confirmed requeue; `Maintenance` permits only
a bounded expiry pass. None grants physical deletion. Allowlist reviewed
error codes with `with_public_labels` before filtering dead letters.

PostgreSQL listening is opt-in via `enable_listen_notify`. Compatible handles
on the same Tokio runtime share a dedicated listener per database, identity,
connection security settings and physical namespace. Use polling with
transaction-pooling proxies. Notifications are commit-time hints only;
polling and lease heartbeats still protect recovery after a disconnect.

## Dispatch without a local callback

Keep `register_schedule` and `trigger_schedule_now` for local callbacks.
For a durable Job target, declare a **different ID** once, not on every
startup. A host policy authorizes each action against the exact stored
target. A declaration is not a grant to execute Jobs.

```rust
use jobloom::{DispatchAction, DispatchAuthorization, EnqueueTarget, JobLoom, ScheduleDef};

async fn install(loom: JobLoom) -> jobloom::Result<JobLoom> {
    let cadence = ScheduleDef::every("catalog-refresh", 60);
    let target = EnqueueTarget::new("bulk", "refresh");
    let approved = (cadence.clone(), target.clone());
    let dispatcher = loom.with_dispatch_policy("catalog", move |request| {
        matches!(request, DispatchAuthorization::Schedule {
            namespace: "catalog",
            action: DispatchAction::Declare | DispatchAction::Automatic,
            schedule, target,
        } if schedule == &approved.0 && target == &approved.1)
    })?;
    dispatcher.declare_schedule(cadence, target, 0).await?;
    Ok(dispatcher)
}
```

- Start the authorized instance with `start_with` and `concurrency: 0`
  for scheduler-only operation. A separate Worker can claim the standalone
  Job. Both targets accept up to 16 KiB of original JSON text. Inspect
  `list_schedule_deliveries` for admission (including a dedup hit) and the
  current Job status; a successful delivery is not successful execution.
- Each built-in scheduler tick seeks one page of 1–64 due definitions
  (default 64). A full page advances the local cursor even when every row
  is blocked. A short page resets the cutoff; no tick wraps. External
  drivers can reuse a `ScheduleSweep` with `scheduler_tick`. Only the Ops
  inventory reads all active definitions.
- Use `canonical_timezone("US/Pacific")?` to get the spelling used by
  policy, storage and receipts (`America/Los_Angeles`). The SDK bundles
  the same pinned IANA names and rules as the other SDKs, independent of
  host tzdata. Omit the zone for UTC. Case and listed aliases are accepted;
  ambiguous abbreviations and surrounding whitespace are not. Intervals
  validate the name but stay fixed-rate in UTC. Cron skips missing wall
  times and only fires at the earlier instant of an overlap.
- Use [numeric Cron](../spec/v1/README.md#14-schedule-and-schedulerun):
  `*/5 * * * *` every five minutes or `30 0 9 * * 1-5` for weekdays at
  09:00:30. Use `*/N` or `A-B/N` for steps and `*` for unrestricted days.
- An unsupported stored zone or Cron remains visible in inventory. Each
  inspection emits an `invalid_state_transition` observation without
  claiming or advancing the row. Manual execution is also rejected.
  Use a revision-guarded edit to repair it; policy sees the original
  spelling of the invalid target and the canonical replacement.
- All managed starts verify every locally bound callback by ID before
  publishing worker presence or starting any loops, even for paused or
  future schedules. Propagate startup errors to the host; spawning a task
  is not proof of readiness. On `invalid_state_transition`, review the
  current definition and use `register_schedule_with_revision` to rebind
  an appropriate handler before restarting the same instance. Advancing
  the occurrence cursor alone must not change the definition revision.
  A stale callback discovered on a due page emits the same code through
  `observe()` without consuming the occurrence or blocking other schedules.
- Use CAS for heterogeneous callbacks. For leader-mode Enqueue also set
  `enqueue_leader: true`. Holding a lease for a callback does not opt a
  managed runtime into Enqueue. Hosts driving `scheduler_tick` directly
  pass the current proof explicitly. Contenders need the same leader callback revisions
  and authorized targets. Renewal is independent of page contents. The
  authority rechecks the proof and cursor at admission.
- Enable additional actions explicitly. `set_schedule_paused`, replacement
  and `unregister_schedule` require the observed revision. A replacement
  checks both targets. Retirement preserves history, the revision and the
  automatic high-water mark, not the private target. Already delivered
  Jobs are not cancelled. Look up an exact ID with
  `list_schedule_definitions(Some(id))` before recreating the same kind;
  a retired callback needs `register_schedule_with_revision` even to rebind.
- `dispatch_schedule_now(id, revision, request_id)` uses 32 lowercase hex
  digits, bypasses pause and never advances the automatic cursor. Reuse
  returns the original receipt **only while retained** (default 100
  finished executions per schedule, also subject to `schedule_runs_ms`).
  On `outcome_unknown`, reconcile on the same authority; never blindly
  retry or mint a new intent. To roll back behavior, pause or retire the
  new definition and restore a callback under its own ID, not an old binary
  on upgraded storage.

For batch summaries, configure `SubmitRunRequest::on_finish` with
`Some(RunFinishPolicy::new("reports", "summarize"))` and explicitly allow
`DispatchAuthorization::Finish` at admission. This policy is immutable;
maintenance and settlement need no host callback. Set `when` to select
terminal statuses (default all). Each terminal generation records either
a skip or an independent Job with `input` and the frozen `run` summary.
Retrying a dead member can reopen that Run; the next terminal edge is a
new generation. Clones and failed-item children never inherit this policy.
`list_run_finishes` keeps the newest 16 summaries with the parent. Cleaning
the parent does not delete the target; a removed target has a null status.
Use a separate authority without disposable Redis fallback.

Tower/Axum adds `Permission::Dispatch` (`ops:dispatch`), independent of
read, control, replay and maintenance. It requires an enabled controller
**and** the host policy above. The new POSTs under `/api/v1/schedules/`
are `declare`, `set-paused`, `unregister` and `dispatch`. Read definitions,
schedule deliveries and Run finishes with `ops:read`. An HTTP declaration
accepts a non-sensitive `input` object up to 16 KiB of original JSON,
128 members per object and value depth 8 (declaration at 0, `input` at 1,
including scalar leaves and array elements). Private input and
business keys are never part of these views. Only the SDK can configure
keys, replace a keyed definition or install a Run finish policy.

## Opt-in throughput and retention

Workers consume one strict-priority queue by default. To isolate downloads
from short tasks, use `start_with` and set
`RuntimeOptions { fair_queues: Some(vec!["fast".into(), "bulk".into()]), concurrency: 4, ..Default::default() }`.
All free slots share a rotating starting position across 1–64 distinct
queues. This overrides the worker's `queue`, not producer defaults or an
explicit `run_once`. Claims still enforce priority and Run caps within each
queue. This is not a cluster-wide quota.

Alternatively use one explicit policy, without a legacy queue list or
a custom single queue:

```rust
use jobloom::{QueuePolicy, QueueStrategy, RuntimeOptions};

let options = RuntimeOptions {
    queue_policy: Some(QueuePolicy {
        strategy: QueueStrategy::Weighted,
        queues: vec!["fast".into(), "bulk".into(), "archive".into()],
        weights: Some(vec![3, 2, 1]),
    }),
    concurrency: 2,
    ..Default::default()
};
```

`Strict` always starts at the first queue (starvation is possible).
`RoundRobin` rotates one ticket at a time. Both omit weights.
`Weighted` requires one integer in 1–64 per queue; the example starts
at fast, fast, fast, bulk, bulk, archive under continuous eligible
backlog. Each slot tries distinct queues once at most, stopping at the
first claim, shutdown, draining or any storage error. No lock spans a
storage await. Ratios concern local claims, not completion time or global
ordering. For explicit single passes share a `QueueSelector` across calls
to `run_next`; a named `run_once` bypasses it without consuming a ticket.

For an import, pull one confirmed chunk at a time. Each chunk is an atomic
standalone batch, **not** an append to a Run or one transaction for the
whole input.

```rust
use jobloom::JobLoom;

async fn import(loom: &JobLoom) -> jobloom::Result<usize> {
    let mut pages = 0..500;
    let mut chunks = loom.enqueue_chunks(64, async || {
        pages.next().map(|n| loom.enqueue("fetch", n)?
            .submission_id(format!("import-v1:{n}")).build()).transpose()
    })?;
    let mut confirmed = 0;
    while let Some(chunk) = chunks.next().await {
        let jobs = chunk?;
        confirmed += jobs.len();
        // Persist progress or deliver these IDs before requesting more.
    }
    Ok(confirmed)
}
```

Choose 1–1024 inputs per chunk (Redis: at most 8 MiB encoded). Stop polling
if delivery fails. Input/storage errors and cancelling an in-flight `next()`
close the stream. Reconcile an uncertain chunk by its stable submission IDs
at the original authority; never blindly replay it.

To coalesce fills, register a handler with
`JobOptions { cache: CachePolicy { enabled: true, ttl_seconds: Some(60) }, coalesce_cache: true, ..Default::default() }`
and set an explicit versioned `.cache_key("catalog:v2:42")` on each Job.
The same runtime and cache authority coordinate fills, not separate
processes. Waiters retain their own leases. Only a confirmed completion can
populate the cache. No key, disabled cache or Redis-local fallback bypasses
coalescing. Use `..Default::default()` in public options literals to pick up
new optional fields without changing existing defaults.

Cleanup is **off by default**. For automatic deletion opt in on a writable
runtime with `RuntimeOptions::maintenance`, for example
`Some(MaintenanceOptions { interval: Duration::from_secs(60), policy })`.
A separate `maintenance` lease fences every pass, independent of the
scheduler. An explicit pass cannot bypass a live automatic maintainer.
Use `workers_ms` to remove offline registrations from their recorded expiry;
this never revokes a Job lease. Readers and the UI start no maintenance.
For manual operation run one bounded pass at a time:

```rust
use jobloom::{JobLoom, RetentionPolicy};

async fn maintain(loom: &JobLoom) -> jobloom::Result<()> {
    if let Some(store) = loom.backend().retention_store() {
        let report = store.cleanup(RetentionPolicy {
            jobs_ms: 86_400_000,
            schedule_runs_ms: 604_800_000,
            ..Default::default()
        }).await?;
        println!("Removed {} jobs in total, {} whole runs", report.jobs, report.runs);
    }
    Ok(())
}
```

Each window accepts 0–315360000000 milliseconds; zero keeps that class
indefinitely. The example protects dead letters and submission receipts.
Set `dead_ms` independently and `receipts_ms` beyond the longest recovery
horizon: removing a receipt ends its idempotency guarantee. Runs expire only
as whole groups after all member windows and their own `jobs_ms` window.
The limit is 1–64 per class (default 16), with at most 1024 Run members
per pass. Larger Runs require offline maintenance. A short or empty result
does not prove exhaustion. Redis never cleans its local fallback instead.

## Optional monitoring

Call `let monitor = loom.monitor();` before starting workers. Clones share
per-runtime counters. `monitor.metrics().await?` collects the seven portable
Prometheus families and two local scheduler gauges. Queue depth and schedule
lag are sampled store gauges, so don't sum replicas of one store. A failed
read fails the entire scrape.

`jobloom_scheduler_scan_in_progress_seconds` measures an active managed
due-page scan, not sleep, election, manual `scheduler_tick` calls or callback
execution. `jobloom_scheduler_consecutive_failures` counts failed passes until
a clean sweep, including an empty one. Finishing the tail after skipping a
failed tuple does not count as recovery. Both gauges reset on shutdown.

Use `monitor.with_payload_redactor(...).private_payload(&job)` only for an
explicit local diagnostic; without a successful filter it returns nothing.
Worker callbacks still receive the original optional `job.trace_parent`.

Enable **http-service** to mount a separate `MonitorService` (Tower).
It does not modify `OpsService` or start a server. Authenticate in the host
and insert a verified principal or read grant into request extensions:

```rust
use jobloom::{JobLoom, JobLoomError, MonitorService, Permission};

fn mount(loom: &JobLoom) -> jobloom::Result<MonitorService> {
    let service = MonitorService::new(loom.monitor())
        .with_subscriber_limit(16)?
        .with_authorizer(|parts, permission| {
            let grant = parts.extensions.get::<Permission>()
                .ok_or(JobLoomError::Unauthorized)?;
            if *grant != permission { return Err(JobLoomError::Forbidden); }
            Ok(())
        });
    Ok(service)
}
```

Without an authorizer both GETs return 403. Mount just
`/api/v1/metrics` and `/api/v1/events`; neither accepts query parameters.
Each SSE reader has its own cursor in the bounded observation ring. Lag
closes the stream, overload returns 429. Refresh snapshots after reconnect.

Enable **webhook** separately for best-effort outbound alerts:

```rust
use jobloom::{CancellationToken, JobLoom, Webhook, WebhookOptions};

async fn supervise(loom: JobLoom, endpoint: &str, stop: CancellationToken)
    -> Result<(), Box<dyn std::error::Error>>
{
    let sender = Webhook::new(loom.monitor(), endpoint, WebhookOptions::default())?;
    let status = sender.status();
    let task = tokio::spawn(sender.run(stop.clone()));
    let result = loom.start(stop.clone()).await;
    stop.cancel();
    task.await?;
    println!("Unconfirmed deliveries: {}", status.failed());
    Ok(result?)
}
```

The host must approve a fixed HTTPS endpoint, enforce egress policy and
supervise cancellation. HTTP is restricted to literal loopback IPs. Never
accept a target from a job or request. One in-flight POST, a bounded queue,
finite request deadlines and no redirects or retries isolate workers from
the receiver. `DeliveryStatus` records outcomes and drops, not diagnostics.
Cancellation abandons outstanding work; this is not a transactional outbox.
