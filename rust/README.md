# JobLoom for Rust

A queue, batch runner and cron scheduler with fenced attempts. In-memory by
default. No external broker or web framework required.

## Install in an application

Use [crates.io](https://crates.io/crates/jobloom) and [API docs](https://docs.rs/jobloom/).
In a Cargo application choose `cargo add jobloom` for Memory, **or** use
the following for the standalone SQLite example (stable Rust and a C toolchain):

```sh
cargo add jobloom --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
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

## Claim protection and recovery

**Upgrade the whole namespace together.** Stop old producers, consumers,
controllers and maintenance processes, drain or fence active work and take
a recoverable backup. SQL revision `0004` uses the normal migration ledger.
For a quiescent Redis `0001` prefix call
`RedisBackend::upgrade_storage(&config, 16).await?` one page at a time until
`done` and `version == "0002"`. Never infer completion from an empty page.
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
  empty while advancing past a saturated prefix; keep polling.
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

## Opt-in throughput and retention

Workers consume one strict-priority queue by default. To isolate downloads
from short tasks, use `start_with` and set
`RuntimeOptions { fair_queues: Some(vec!["fast".into(), "bulk".into()]), concurrency: 4, ..Default::default() }`.
All free slots share a rotating starting position across 1–64 distinct
queues. This overrides the worker's `queue`, not producer defaults or an
explicit `run_once`. Claims still enforce priority and Run caps within each
queue. This is not a cluster-wide quota.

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
per-runtime counters. `monitor.metrics().await?` collects seven fixed
Prometheus families. Queue depth and schedule lag are sampled store gauges,
so don't sum replicas of one store. A failed read fails the entire scrape.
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
