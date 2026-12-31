# JobLoom

[中文文档](./README.zh-CN.md) · [Official Topologies & Best Practices](./docs/best-practices.md) · [Spec v1](./spec/v1/README.md)

**JobLoom** is a lightweight, polyglot **job queue, batch run engine, cron scheduler, and federated ops UI** built on a single open specification (`spec/v1`).

Start in 5 lines with an **in-memory** backend, flip one line to **SQLite** for single-node durability, switch to **PostgreSQL** for multi-node distributed execution (`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY` + Leader Election), or run standalone **Redis** with optional **local memory fallback** — without changing a single line of business code.

## Why JobLoom?

| Capability | JobLoom | Typical Queue Libs |
| --- | --- | --- |
| Progressive Backends | `Memory` → `SQLite` → `PostgreSQL` → `Redis` (+ optional memory fallback) | Usually locked to 1 DB or mandatory Redis |
| Single Jobs **and** Batch Runs | Unified `Run → Job → Attempt` with `pause`, `cancel`, `rerun-failed`, `clone` | Single jobs only (batching often paid) |
| First-Class Cron Schedules | Cron / Interval, manual **Run Now**, pause/resume, run history, CAS or Leader lock | Minimal cron enqueuer without ops control plane |
| Priority Jump-Queue | `dedup_key` deduplication + **in-place priority bump** on re-enqueue | Duplicate drop only |
| Reliability Primitives | Lease heartbeat + monotonic **Fencing Token**, crash rescue, DLQ replay, `Retry-After` | Varies |
| Polyglot + Shared Ops UI | Pure Rust, Pure Go (zero CGO), Python, TypeScript + shared embeddable/federated WebUI + CLI | Single language |

## Architecture Overview

```text
  Rust SDK (sqlx/tokio)   Go SDK (zero-CGO)   Python SDK   TypeScript SDK
           \                     |                |             /
            +--------------------+----------------+------------+
                                 |
                        spec/v1 Contract
         (Schemas · State Machine · OpenAPI · Conformance Suite)
                                 |
       +-------------------------+-------------------------+
       |                         |                         |
   Backends                Control Plane              Companion CLI
 • Memory (0-dep)        • Embedded HTTP API        • jobloom ui
 • SQLite (1-file)       • Shared React WebUI       • jobloom schedule
 • PostgreSQL (dist.)    • Federated Multi-Node     • jobloom run / job
 • Redis (+ fallback)    • Webhook Notifications    • jobloom db upgrade
```

## Quick Start

### Rust (Pure Rust)

```rust
use jobloom::{JobLoom, Job, Priority, Schedule};

let loom = JobLoom::memory(); // or JobLoom::sqlite("app.db").await? / postgres / redis

loom.register_job("scrape.song", |ctx, job: Job<ScrapeReq>| async move {
    ctx.report_phase("fetching").await;
    scrape(job.payload).await
})?;

loom.register_schedule(Schedule::every("library.scan", 1800), |ctx| async move {
    scan_library(ctx).await
})?;

// Dedup + in-place priority bump if already queued at a lower priority
loom.enqueue("scrape.song", ScrapeReq { song_id: 42 })
    .dedup_key("song:42")
    .priority(Priority::High)
    .send()
    .await?;
```

### Go (Pure Go, Zero CGO)

```go
loom := jobloom.New(jobloom.WithMemory()) // or WithSQLite / WithPostgres / WithRedis

loom.RegisterJob("download.video", func(ctx context.Context, j *jobloom.Job) error {
    return download(ctx, j.Payload)
})

_, _ = loom.RegisterSchedule(ctx, jobloom.Every("live.check", 5*time.Minute), func(ctx context.Context) (string, error) {
    return checkLiveRooms(ctx)
})

_, _ = loom.Enqueue(ctx, "download.video", payload,
    jobloom.WithDedupKey("item:123"),
    jobloom.WithPriority(jobloom.PriorityHigh),
)

// Mount standard Ops API (+ WebUI) on any net/http mux (zero framework lock-in)
mux.Handle("/_jobloom/", http.StripPrefix("/_jobloom", loom.HTTPHandler()))
```

## Design Lineage & Scope Boundaries

JobLoom synthesizes battle-tested patterns while staying intentionally small:
- **SQL-first durability & transactional enqueue** inspired by **River (Go)** and **Oban (Elixir)**.
- **Standalone Redis atomic ZSET/Lua queues** inspired by **BullMQ** and **Asynq**, extended with explicit `FallbackMemory` resilience.
- **First-class schedule control plane** (Run Now, pause/resume, run history, CAS/Leader safety) inspired by **Hangfire** and **Jellyfin Scheduled Tasks**.
- **Batch `Run → Job → Attempt` (`pause`, `cancel`, `rerun-failed`, `clone`) + Lease/Fencing Token** for crawlers, scrapers, and data pipelines.
- **Zero Web-Framework Lock-In**: Go `net/http`, Rust framework-agnostic `OpsService` + `http`/`tower` (thin optional `axum` glue), Python ASGI 3.0, TS Web Fetch API.
- **Non-goals (v1)**: No DAG workflow engine, no arbitrary script sandbox, no mandatory central broker daemon.

## Repository Layout

```text
jobloom/
├── spec/v1/              # Single Source of Truth: SQLite/PG DDL, Redis model, OpenAPI, Conformance suite
├── rust/                 # Pure Rust crate (`jobloom`) + Memory reference impl & conformance tests
├── go/                   # Pure Go module (`github.com/mudssky/jobloom`) + Memory impl + net/http Ops API
├── cmd/jobloom/          # Lightweight single-binary companion CLI
├── python/               # Python 3.10+ SDK skeleton (`import jobloom as jl`)
├── ts/                   # TypeScript SDK & typed Ops API client skeleton
├── webui/                  # Shared embeddable & federated React Ops UI skeleton
├── docs/best-practices.md  # Official deployment topologies, backend selection & anti-patterns
└── docs/codex-handoff.md   # Detailed milestone implementation guide
```

## License

[MIT](./LICENSE)
