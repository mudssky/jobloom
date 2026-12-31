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

## Run one job

Choose **one** row and open a terminal in that SDK's directory in this
checkout. These commands are for macOS/Linux. They use the local SDK, not
an assumed registry release. Use a checkout without an existing demo file;
the commands create `reading.db` in the current working directory.

| SDK directory | Prerequisite | Run with SQLite | Complete example |
| --- | --- | --- | --- |
| [ts/](ts/README.md) | Node.js 22.16+ and npm | `npm ci --ignore-scripts && npm run build && node examples/reading_sqlite.mjs` | [Node ESM](ts/examples/reading_sqlite.mjs) |
| [python/](python/README.md) | Python 3.10+, venv and pip | `python3 -m venv .venv && .venv/bin/python -m pip install '.[sqlite]' && .venv/bin/python examples/reading_sqlite.py` | [Python](python/examples/reading_sqlite.py) |
| [go/](go/README.md) | Go 1.24+, zero CGO | `go run ./examples/reading_sqlite` | [Go](go/examples/reading_sqlite/main.go) |
| [rust/](rust/README.md) | Current stable Rust and a C toolchain for SQLite | `cargo run --locked --features sqlite --example reading_sqlite` | [Rust](rust/examples/reading_sqlite.rs) |

The worker estimates the reading time for the 24-character article
*海边散步* at five characters per second, rounded up. The program reads
the stored job back by ID before printing **`completed | 海边散步 | 5 s`**.
Edit the article to change the result. Acknowledging an attempt is not
the same as completing a job.

## Connect a publishing endpoint

After the Node build above, run `node examples/publish_server.mjs` in
`ts/`, open the loopback URL and submit an article. The host saves
`article.json` and enqueues `search.index` in `articles.db`. Follow the
status link: the job is pending. In another terminal in the same folder,
run `node examples/index_worker.mjs`, then refresh the status and inspect
`search-index.json`. Publish again without restarting the worker. Stop both processes with Ctrl+C. These are single-article
demo files, not a production index or an atomic file-and-database transaction.

## Browser console

Run `go run ./webui/example` in `go/` or
`cargo run --features webui,axum --example webui` in `rust/`. Each example
prints a temporary loopback URL; press Enter to stop. No Node installation
is required. To inspect a real job, run these commands from `go/`:

```sh
go run ./examples/publish &&
JOBLOOM_DSN=sqlite:articles.db go run ./cmd/jobloom ui --addr 127.0.0.1:0
```

Open the printed console URL. In a second terminal in `go/`, run
`go run ./examples/index_article` and refresh the Jobs view. The CLI is a
read-only observer, not the worker. Stop it with Ctrl+C. See the
[Go guide](docs/go.md) for connecting existing stores or federating services.

To reuse an existing host sidebar, mount the same [WebUI](webui/README.md)
at `/_jobloom/?layout=embed&theme=auto&lang=en`. The standalone and embedded
layouts share one production bundle. Permissions are always enforced by
the host or gateway, not by browser state.

The console uses React, Vite, TypeScript, pnpm, Tailwind, shadcn/ui,
TanStack Router and Query, and i18next (English and Simplified Chinese).
It consumes the same 18 Ops operations as the native SDK clients. Cobra
and the embedded SPA belong to the Go tool, not to your application's
handler registry. Neither a second business API nor a JS server is required.

## Optional production controls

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
- [website](website/README.md) — bilingual static site, in-browser job and downloadable examples.
- [webui](webui/README.md) — embedded and standalone React console.
- [Verification](docs/verification.md) — local isolated gates, release artifacts and tag policy.

## License

[MIT](./LICENSE)
