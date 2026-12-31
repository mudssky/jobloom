# JobLoom

[中文文档](./README.zh-CN.md) · [Deployment guide (中文)](./docs/best-practices.md) · [Spec v1](./spec/v1/README.md)

**JobLoom** is a lightweight, polyglot **job queue, batch run engine, cron scheduler, and federated ops UI** built on a single open specification (`spec/v1`).

On the development branch Rust, Go, Python and TypeScript support Memory,
SQLite, PostgreSQL and standalone Redis, with workers, scheduling and a
framework-independent Ops API. The separate Go CLI supports migrations,
operations and a loopback federation gateway with a built-in console. See the
[roadmap](.fernflow/roadmaps/v0-polyglot-release/roadmap.md) for milestones.
This is not a release announcement.

Use one authoritative backend per logical queue. A configuration change can
reuse handlers; it does not migrate pending work. Delivery is at least once
within the retry budget. External effects must be idempotent.

## Design goals

| Capability | JobLoom | Typical Queue Libs |
| --- | --- | --- |
| Alternative backends | `Memory`, `SQLite`, `PostgreSQL` or `Redis` (optional disposable-job fallback) | Usually locked to 1 DB or mandatory Redis |
| Single Jobs **and** Batch Runs | Unified `Run → Job → Attempt` with `pause`, `cancel`, `rerun-failed`, `clone` | Single jobs only (batching often paid) |
| First-Class Cron Schedules | Cron / Interval, manual **Run Now**, pause/resume, run history, CAS or Leader lock | Minimal cron enqueuer without ops control plane |
| Priority Jump-Queue | `dedup_key` deduplication + **in-place priority bump** on re-enqueue | Duplicate drop only |
| Reliability Primitives | Lease heartbeat + monotonic **Fencing Token**, crash rescue, DLQ replay, `Retry-After` | Varies |
| Polyglot + Shared Ops UI | Native Rust, pure Go (zero CGO), Python, TypeScript + shared embeddable/federated WebUI + CLI | Single language |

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
 • Memory (in process)        • Embedded HTTP API        • jobloom ui
 • SQLite (1-file)       • Shared React WebUI       • jobloom schedule
 • PostgreSQL (dist.)    • Federated Multi-Node     • jobloom run / job
 • Redis (+ fallback)    • Webhook Notifications    • jobloom db upgrade
```

## Quick Start

### Rust

From `rust/`, run `cargo run --example basic`. See the [Rust guide](rust/README.md)
and [storage notes (中文)](docs/rust.md) for optional features.

```rust
use jobloom::{ExecutionResult, JobLoom, Priority};

#[tokio::main]
async fn main() -> jobloom::Result<()> {
    let loom = JobLoom::memory();
    loom.register_job("catalog.refresh", |_ctx, job| async move {
        ExecutionResult::completed(Some(job.payload_json))
    })?;
    let admission = loom
        .enqueue("catalog.refresh", 42)?
        .dedup_key("catalog:42")
        .priority(Priority::HIGH)
        .send()
        .await?;
    let processed = loom.run_once("default", 1).await?;
    println!("{}: {processed} settled", admission.job.id);
    Ok(())
}
```

### Go (pure Go, zero CGO)

See the [standalone example](go/README.md) and [Go & CLI guide (中文)](docs/go.md).
Use module `github.com/mudssky/jobloom/go`. A worker is not needed to query
health and history. An unauthenticated read-only mount is for a trusted local
environment only.

```go
loom := jobloom.New()
if err := loom.RegisterJob("catalog.refresh", func(ctx context.Context, j *jobloom.Job) error {
    return refresh(ctx, j.Payload)
}); err != nil { return err }
if _, err := loom.Enqueue(ctx, "catalog.refresh", 42, jobloom.WithDedupKey("catalog:42")); err != nil {
    return err
}
if _, err := loom.RunOnce(ctx, "default", 1); err != nil { return err }
mux.Handle("/_jobloom/", http.StripPrefix("/_jobloom", loom.HTTPHandler()))
```

### Python

Install from this checkout with `python -m pip install ./python`.
The [Python SDK](python/README.md) requires Python 3.10+ and no database
driver for Memory. Pass `app.asgi()` to an ASGI host to mount Ops.

```python
import asyncio
from jobloom import JobLoom

app = JobLoom()

@app.task("catalog.refresh")
async def refresh(job):
    return {"updated": job.payload_json["id"]}

async def main():
    await app.enqueue("catalog.refresh", {"id": 42})
    await app.run_once()

asyncio.run(main())
```

### TypeScript

From `ts/`, run `npm ci --ignore-scripts && npm run build`, then use ESM
with Node 22+ or Bun. The [TypeScript SDK](ts/README.md) keeps database
drivers and the Worker out of its browser client.

```ts
import { JobLoom, createFetchHandler } from 'jobloom/worker'

const app = new JobLoom()
app.registerJob('catalog.refresh', async job => ({ updated: job.payload }))
await app.enqueue('catalog.refresh', 42)
await app.runOnce()
const ops = createFetchHandler(app) // give the Fetch handler to your host
```

### Browser console

Run `go run ./webui/example` in `go/` or
`cargo run --features webui,axum --example webui` in `rust/`. Each example
prints a temporary loopback URL; press Enter to stop. The CLI's
`jobloom ui` also works without a Node installation. Supply an initialized
store via `JOBLOOM_DSN` for read-only inspection or a fixed
`--endpoints "catalog=$CATALOG_BASE,media=$MEDIA_BASE"` for federation.

To reuse an existing host sidebar, mount the same [WebUI](webui/README.md)
at `/_jobloom/?layout=embed&theme=auto&lang=en`. The standalone and embedded
layouts share one production bundle. Permissions are always enforced by
the host or gateway, not by browser state.

The console uses React, Vite, TypeScript, pnpm, Tailwind, shadcn/ui,
TanStack Router and Query, and i18next (English and Simplified Chinese).
It consumes the same 18 Ops operations as the native SDK clients. Cobra
and the embedded SPA belong to the Go tool, not to your application's
handler registry. Neither a second business API nor a JS server is required.

### Optional production controls

- [Throughput and retention](spec/v1/retention.md): rotate across local
  queues, admit a stream in individually atomic chunks, coalesce cache
  fills or run bounded terminal cleanup. No TTL deletion is enabled by
  default. Keep receipts longer than your reconciliation window.
- [Monitoring](spec/v1/observability.md): separately authorize metrics
  and SSE with `ops:read`. Outbound webhooks are opt-in, bounded and
  best effort. The core Ops routes do not expose private payloads or
  trace headers, and federation does not proxy these extensions.

## Design Lineage & Scope Boundaries

JobLoom synthesizes battle-tested patterns while staying intentionally small:
- **SQL-first durability & transactional enqueue** inspired by **River (Go)** and **Oban (Elixir)**.
- **Standalone Redis atomic ZSET/Lua queues** inspired by **BullMQ** and **Asynq**, extended with explicit `FallbackMemory` resilience.
- **First-class schedule control plane** (Run Now, pause/resume, run history, CAS/Leader safety) inspired by **Hangfire** and **Jellyfin Scheduled Tasks**.
- **Batch `Run → Job → Attempt` (`pause`, `cancel`, `rerun-failed`, `clone`) + Lease/Fencing Token** for crawlers, scrapers, and data pipelines.
- **Zero Web-Framework Lock-In**: Go `net/http`, Rust `OpsService` + `http`/`tower` (optional `axum` glue), Python ASGI 3.0 and TS Fetch handlers. Your host owns listeners, authentication and the Worker lifecycle.
- **Non-goals (v1)**: No DAG workflow engine, no arbitrary script sandbox, no mandatory central broker daemon.

## Repository layout

- [spec/v1](spec/v1/README.md) — storage, state transitions, HTTP and conformance scenarios.
- [rust](rust/README.md) — native implementation with optional drivers, Tower and Axum.
- [go](go/README.md) — zero-CGO module; CLI entry point in [go/cmd/jobloom](go/cmd/jobloom/).
- [python](python/README.md) and [ts](ts/README.md) — async SDKs, optional stores, ASGI and Fetch.
- [webui](webui/README.md) — embedded and standalone React console.
- [Verification](docs/verification.md) — local isolated gates, release artifacts and tag policy.

## License

[MIT](./LICENSE)
