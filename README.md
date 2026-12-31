# JobLoom

[中文文档](./README.zh-CN.md) · [Deployment guide (中文)](./docs/best-practices.md) · [Spec v1](./spec/v1/README.md)

[npm](https://www.npmjs.com/package/jobloom) · [crates.io](https://crates.io/crates/jobloom) · [Go](https://pkg.go.dev/github.com/mudssky/jobloom/go) · [CLI](https://github.com/mudssky/jobloom/releases/tag/go/v0.1.0)

JobLoom runs work outside the request that creates it. A publishing endpoint can return a job ID while a worker builds a search index. Embed the queue in your existing application or run producers and workers separately, without changing web frameworks.

Use a SQLite file on one machine, PostgreSQL or standalone Redis across hosts, or in-process Memory for tests. Workers in different languages can share the same durable queue.

## Install in your project

Choose **one** SDK. No JobLoom checkout is needed. The examples use SQLite only. TypeScript, Rust and Go have public packages. Python installs from a pinned GitHub commit, not PyPI. Run the commands in your own project.

**TypeScript**

```sh
npm install jobloom
```

**Rust**

```sh
cargo add jobloom --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
```

**Go**

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite@v0.1.0
```

**Python** · GitHub

```sh
python -m pip install "jobloom[sqlite] @ git+https://github.com/mudssky/jobloom.git@1a8d478010414530b27d93783ea547a065ff2728#subdirectory=python"
```

## Run one SQLite job

After installing, save the linked example under the indicated name in a **new demo project**, then run the last column. Do not overwrite an existing application entry point.

| SDK | Requirements | Copy the linked file to | Run |
| --- | --- | --- | --- |
| [TypeScript](ts/README.md) | Node.js 22.16+ | [`reading.mjs`](ts/examples/reading_sqlite.mjs) | `node reading.mjs` |
| [Rust](rust/README.md) | Cargo project, stable Rust, C toolchain | [`src/main.rs`](rust/examples/reading_sqlite.rs) | `cargo run` |
| [Go](go/README.md) | Go 1.24+, go.mod, no CGO | [`main.go`](go/examples/reading_sqlite/main.go) | `go run main.go` |
| [Python](python/README.md) | Python 3.10+, active virtual environment, Git | [`reading.py`](python/examples/reading_sqlite.py) | `python reading.py` |

Here is the complete Node.js example, `reading.mjs`. The sample has 24 characters. At five characters per second, that rounds up to five seconds.

```js
import { JobLoom } from 'jobloom/worker'
import { SQLiteBackend } from 'jobloom/sqlite'

const backend = await SQLiteBackend.open({ path: 'reading.db', autoMigrate: true })
try {
  const app = new JobLoom({ backend })
  app.registerJob('article.reading_time', ({ payload }) => {
    const characters = Array.from(payload.body).length
    return { title: payload.title, seconds: Math.ceil(characters / 5) }
  })

  const { job } = await app.enqueue('article.reading_time', {
    title: '海边散步',
    body: '清晨的海风吹过松林，小路的尽头是一片蓝色的大海。',
  })
  await app.runOnce()

  const saved = await app.backend.getJob(job.id)
  if (saved.status !== 'completed') throw new Error('Job did not complete')
  console.log(`${saved.status} | ${saved.result.title} | ${saved.result.seconds} s`)
} finally {
  await backend.close()
}
```

All four examples should print **`completed | 海边散步 | 5 s`**. Each initializes `reading.db` in the current directory, enqueues an article, processes one job and reads the result back by ID. Admission alone does not mean success. Use an empty demo queue with no competing consumers.

## Inspect the job in the console

[Download the CLI](https://github.com/mudssky/jobloom/releases/tag/go/v0.1.0) and put `jobloom` on PATH, or install it with Go:

```sh
go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.1.0
```

In the folder containing `reading.db`, run the following on macOS/Linux. Open the printed loopback URL and look for `article.reading_time` under Jobs. The CLI is a read-only observer, not a worker. Stop it with Ctrl+C.

```sh
JOBLOOM_DSN=sqlite:reading.db jobloom ui --addr 127.0.0.1:0
```

## Embed the console

To reuse an existing host sidebar, mount the same [WebUI](webui/README.md)
at `/_jobloom/?layout=embed&theme=auto&lang=en`. The standalone and embedded
layouts share one production bundle. Permissions are always enforced by
the host or gateway, not by browser state.

The console uses React, Vite, TypeScript, pnpm, Tailwind, shadcn/ui,
TanStack Router and Query, and i18next (English and Simplified Chinese).
It consumes the same 19 Ops operations as the native SDK clients. Cobra
and the embedded SPA belong to the Go tool, not to your application's
handler registry. Neither a second business API nor a JS server is required.

## Use case: index an article after publication

This HTTP demo uses files from a **source checkout**, not files installed by npm. In [ts/](ts/), run:

```sh
npm ci --ignore-scripts && npm run build && node examples/publish_server.mjs
```

Open the printed URL, submit an article and follow the status link. It should show `pending`. From another terminal in the same `ts/` directory, run `node examples/index_worker.mjs`. Refresh the link to see the same ID marked `completed`, then open `search-index.json`. The worker handles subsequent posts automatically. Stop both processes with Ctrl+C.

This demo overwrites `article.json` and `search-index.json`. File writes and queue admission are not atomic. Use transactional admission or an outbox in production. Delivery is at least once within the retry budget: make indexing idempotent by article ID and version.

## Jobs, batches and schedules

- Submit a single job or group related jobs into a Run. Pause, resume or cancel a batch, then rerun only failed items.
- Schedule recurring work by cron or interval. Manual triggers do not move the automatic schedule.
- Workers renew leases and fence stale attempts. Switching stores does not migrate existing jobs.
- [Polyglot workers and shared limits](docs/polyglot-workers.md): register worker presence/capabilities (`GET /api/v1/workers`), throttle cross-process work by `concurrency_key` (`max_concurrency` + `min_interval_ms`), report fenced `phase` updates and fail permanently with custom low-cardinality error codes.
- Use one embedded console or federate several services under separate access policies.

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
