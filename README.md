# JobLoom

[中文文档](./README.zh-CN.md) · [Polyglot Workers Guide](./docs/polyglot-workers.md) · [Deployment Guide (中文)](./docs/best-practices.md) · [Spec v1](./spec/v1/README.md)

[npm](https://www.npmjs.com/package/jobloom) · [crates.io](https://crates.io/crates/jobloom) · [Go](https://pkg.go.dev/github.com/mudssky/jobloom/go) · [Releases](https://github.com/mudssky/jobloom/releases)

**Zero extra broker. One shared database. Four languages working on the same queue.**

JobLoom is an MIT-licensed, embeddable job queue, batch `Run` engine, cron scheduler, and lightweight dynamic runtime config layer for **Rust, Go, Python, and TypeScript**. Point your existing **PostgreSQL**, **SQLite**, or standalone **Redis** at JobLoom (or use **Memory** in tests) to coordinate multi-process, cross-language workers — for example, a Go API control plane dispatching jobs to Python crawler/AI workers and TypeScript workers — without deploying RabbitMQ, Kafka, Temporal, or a separate config center.

## Why JobLoom?

Capabilities that usually require paid Pro tiers or multiple standalone services come built in under MIT:

- **Cross-language multi-process coordination**: Rust, Go, Python, and TypeScript SDKs share one canonical wire/storage specification (`spec/v1`), identical verbs, and cross-language PostgreSQL `LISTEN/NOTIFY` wakeups.
- **Cluster-wide `global_limit` + per-worker `local_limit` hot controls**: Tune concurrency ceilings, `draining` mode, and poll/scheduler intervals live from the database or Ops WebUI without restarting containers (strict ceiling semantics — JobLoom never starts or stops your containers).
- **Per-resource cross-process throttling**: Attach `concurrency_key` to jobs and enforce durable `max_concurrency` + `min_interval_ms` limits across all languages and hosts without starving unrelated queues.
- **Zero-middleware dynamic config + JSON Schema guard**: Layered `global < service < queue < worker` (RFC 7396 merge) for non-sensitive runtime and business defaults, with write-time schema validation, automatic secret/password/cookie/token rejection, and schema-driven Ops UI forms.
- **Backend-aware defaults out of the box**: PostgreSQL with `LISTEN/NOTIFY` uses a gentle `2s` fallback poll; SQLite uses in-process wakeups plus `750ms` fallback to avoid write-lock contention; explicit caller overrides always win.
- **Batch `Run` engine & differentiated retention**: Group jobs into a `Run` with pause/resume/cancel, one-click `rerun_failed`, and `clone`. Opt-in bounded cleanup supports independent windows per class (e.g., keep completed jobs for 1 day, keep dead-letter failures for 7 days for debugging).
- **Embedded & federated Ops WebUI**: Mount the zero-dependency React console inside your Go/Rust/Python/TS host or run the standalone Go CLI (`jobloom ui`) with strict `ops:read` / `ops:control` / `ops:replay` separation.

## Honest Comparison

| Framework | Languages | Extra Middleware | Cross-Node Concurrency & Hot Limits | Dynamic Config & Schema UI | Primary Sweet Spot |
| --- | --- | --- | --- | --- | --- |
| **JobLoom (MIT)** | **Rust, Go, Python, TS** | **None** (SQLite / PG / Redis) | **Built-in** (`global_limit`, `local_limit`, `concurrency_key`, `draining`) | **Built-in** (DB-backed + secret guard + UI form) | Polyglot services, crawlers, AI/media pipelines, self-hosted & mid-scale async workloads (hundreds of thousands of jobs/day) |
| River / River Pro | Go only | Postgres | Pro (paid) for global/partitioned limits | No | Go-only Postgres services |
| Oban / Oban Pro | Elixir only | Postgres | Pro (paid) `DynamicQueues` + Smart Engine | Partial (queue config) | Elixir / Phoenix ecosystems |
| Asynq | Go only | Redis | Single-process concurrency; cluster caps manual | No | Go + Redis low-latency queues |
| Celery / Dramatiq | Python only | Broker + Result backend | Manual / broker-specific | No | Pure-Python worker clusters |
| Temporal | Polyglot | Dedicated Temporal cluster + DB | Task queue rate limits | Dynamic config via cluster | Mission-critical financial/billing durable execution with deterministic event replay |

**Scope boundary**: JobLoom v1 is deliberately a **durable job queue, batch engine, and scheduler** — not a heavy deterministic event-sourcing workflow engine like Temporal. Handlers run at-least-once with fencing tokens (`fencing_token`) and should keep external side effects idempotent.

## Polyglot Architecture in Practice

A Go control plane enqueues crawler/AI jobs into PostgreSQL and adjusts limits live; an external Python worker consumes the same queue with real-time `LISTEN/NOTIFY` wakeup:

**Go control plane (enqueues work & hot-tunes concurrency)**

```go
// Enqueue work with a shared per-site concurrency_key
_, _ = loom.Enqueue(ctx, "crawl.feed", map[string]any{"source_id": "news"},
    jobloom.WithConcurrencyKey("site:news"),
)

// Hot-cap cluster concurrency for queue "default" without restarting workers
_, _ = loom.UpsertConfig(ctx, jobloom.UpsertConfigRequest{
    ScopeType: jobloom.ConfigScopeQueue,
    ScopeID:   "default",
    Namespace: jobloom.ConfigNamespaceRuntime,
    Config:    json.RawMessage(`{"global_limit": 4, "local_limit": 2}`),
})
```

**Python worker (same Postgres DB, real-time `LISTEN/NOTIFY`, hot config callback)**

```python
backend = await PostgresBackend.open(dsn, auto_migrate=True)  # LISTEN/NOTIFY on by default
app = JobLoom(backend, service_name="crawler-worker", concurrency=2)

@app.task("crawl.feed")
async def crawl(payload):
    await set_phase("fetching")
    ...
    return {"fetched": 42}

app.on_config_change("crawler", lambda eff: print("hot defaults:", eff.config))
await app.start()
```

## Install in your project

Choose **one** SDK. No repository checkout is needed.

**TypeScript**

```sh
npm install jobloom
```

**Rust**

```sh
cargo add jobloom --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
```

**Go** (pure Go, zero CGO)

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite
```

**Python**

```sh
python -m pip install "jobloom[sqlite] @ git+https://github.com/mudssky/jobloom.git#subdirectory=python"
```

## Run your first SQLite job

| SDK | Requirements | Example | Run |
| --- | --- | --- | --- |
| [TypeScript](ts/README.md) | Node.js 22.16+ | [`reading_sqlite.mjs`](ts/examples/reading_sqlite.mjs) | `node reading.mjs` |
| [Rust](rust/README.md) | Stable Rust, Cargo | [`reading_sqlite.rs`](rust/examples/reading_sqlite.rs) | `cargo run` |
| [Go](go/README.md) | Go 1.24+, zero CGO | [`reading_sqlite/main.go`](go/examples/reading_sqlite/main.go) | `go run main.go` |
| [Python](python/README.md) | Python 3.10+, venv | [`reading_sqlite.py`](python/examples/reading_sqlite.py) | `python reading.py` |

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
    title: 'Seaside Walk',
    body: 'Morning breeze across the pines toward a blue horizon.',
  })
  await app.runOnce()

  const saved = await app.backend.getJob(job.id)
  console.log(`${saved.status} | ${saved.result.title} | ${saved.result.seconds} s`)
} finally {
  await backend.close()
}
```

## Inspect & tune in the Ops Console

Install the standalone Go CLI (`jobloom`) from [Releases](https://github.com/mudssky/jobloom/releases) or with Go:

```sh
go install github.com/mudssky/jobloom/go/cmd/jobloom@latest
JOBLOOM_DSN=sqlite:reading.db jobloom ui --addr 127.0.0.1:0
```

Or mount the same embedded [WebUI](webui/README.md) inside your application at `/_jobloom/?layout=embed&theme=auto&lang=en`. Default mounts are strictly **read-only** (`ops:read`); control mutations (`ops:control`, including dynamic config updates) and dead-letter replays (`ops:replay`) require explicit host opt-in and authorization.

## Storage Backends & Default Cadence

| Backend | Dependencies | Best For | Default Poll / Scheduler | Wakeup Mechanism |
| --- | --- | --- | --- | --- |
| **Memory** | None | Tests, prototypes, Redis fallback | `250ms` / `1s` | In-process |
| **SQLite** | Single `.db` file | Single-host apps, desktop, self-hosted | `750ms` / `2s` | In-process commit wakeup + fallback poll |
| **PostgreSQL** | Postgres | Multi-instance & polyglot clusters | `2s` (`1s` w/o NOTIFY) / `2s` | Cross-language `LISTEN/NOTIFY` + fallback poll |
| **Redis** | Standalone Redis 7+ | Low-latency ephemeral/durable queues | `500ms` / `2s` | Atomic Lua `dispatch.lua` + explicit `FailClosed`/`FallbackMemory` |

## Documentation

- [Spec v1](./spec/v1/README.md) — Domain model, fencing tokens, migrations (`0001`–`0003`), dynamic configs, and verb parity
- [Polyglot Workers & Shared Limits](./docs/polyglot-workers.md) — Worker discovery, `concurrency_key`, `set_phase`, custom permanent error codes
- [Retention & Throughput](./spec/v1/retention.md) — Differentiated cleanup windows, fair queues, atomic chunking, cache coalescing
- [Observability Extensions](./spec/v1/observability.md) — Metrics, SSE stream, outbound alert webhooks
- [WebUI Embedding](./webui/README.md) — Standalone, embedded, and federated console setup
