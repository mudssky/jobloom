# JobLoom

[中文文档](./README.zh-CN.md) · [Polyglot Workers Guide](./docs/polyglot-workers.md) · [Deployment Guide (中文)](./docs/best-practices.md) · [Spec v1](./spec/v1/README.md)

[npm](https://www.npmjs.com/package/jobloom) · [crates.io](https://crates.io/crates/jobloom) · [Go](https://pkg.go.dev/github.com/mudssky/jobloom/go) · [Releases](https://github.com/mudssky/jobloom/releases)

**Zero extra broker. One shared database. Four languages working on the same queue.**

JobLoom is an MIT-licensed, embeddable job queue, batch `Run` engine, cron scheduler, and lightweight dynamic runtime config layer for **Rust, Go, Python, and TypeScript**. Point your existing **PostgreSQL**, **SQLite**, or standalone **Redis** at JobLoom (or use **Memory** in tests) to coordinate multi-process, cross-language workers — for example, a Go API control plane dispatching jobs to Python crawler/AI workers and TypeScript workers — without deploying RabbitMQ, Kafka, Temporal, or a separate config center.

> **Upgrading to 0.9.0?** The optional Monitor adds [two scheduler gauges](./spec/v1/observability.md#get-apiv1metrics). Update strict metric allowlists before upgrading.
> Use the optional [startup notification](./spec/v1/sdk.md#managed-startup-notification) to gate readiness. The runtime [rejects stale schedule callbacks at startup](./spec/v1/sdk.md#callback-binding-preflight).
> Storage is unchanged from 0.6.0 (SQL `0006` or Redis `0004`). From an older layout:
> [Drain, back up and upgrade the whole namespace](./docs/polyglot-workers.md#5-upgrading-the-shared-store).
> Do not mix old and new processes. Review stored schedules against the
> [portable Cron rules](./spec/v1/README.md#14-schedule-and-schedulerun) before switching.

## Why JobLoom?

Capabilities that usually require paid Pro tiers or multiple standalone services come built in under MIT:

- **Cross-language coordination**: All four SDKs share `spec/v1`. For PostgreSQL, Go, Rust and TypeScript opt into `LISTEN`; Python listens by default on writable connections. All four publish commit-time hints and keep polling.
- **Worker discovery**: Inspect registered handlers, queues, slot counts and presence in the Workers view without exposing raw worker metadata.
- **Cluster-wide `global_limit` + per-worker `local_limit` hot controls**: Tune concurrency ceilings, `draining` mode, and poll/scheduler intervals through the SDK or an authorized Ops WebUI without restarting containers (strict ceiling semantics — JobLoom never starts or stops your containers).
- **Queue and resource controls**: Pause a queue or one job type without interrupting active attempts. Use `concurrency_key` for shared concurrency, pacing and explicit 429 cooldowns. A stable backlog on one blocked key cannot [permanently hide other work](./docs/polyglot-workers.md#2-cross-process-shared-concurrency-and-pacing-concurrency_key).
- **[Scheduled delivery and batch finishes](./docs/polyglot-workers.md#7-from-a-local-callback-to-enqueue)**: A scheduler can enqueue for a different language without a local callback. Inspect the receipt separately from Job execution. An optional finish Job follows each matching terminal generation of a Run.
- **Local queue selection**: Choose strict priority, round-robin or weighted starts. Each claim still respects queue pauses, type eligibility and resource caps.
- **[Resume a Job across languages](./docs/polyglot-workers.md#8-resume-a-job-with-steps)**: Save a small JSON value under a versioned key. A replacement worker can skip the committed step without replaying an event log. The console shows commit and reuse metadata, not the result.
- **Bounded recovery**: Set a per-attempt execution timeout or an absolute last-start time. Preview standalone dead jobs and replay an exact selection at a controlled rate. Handlers still need idempotent external effects.
- **Zero-middleware dynamic config + JSON Schema guard**: Layered `global < service < queue < worker` (RFC 7396 merge) for non-sensitive runtime and business defaults, with write-time schema validation, automatic secret/password/cookie/token rejection, and schema-driven Ops UI forms.
- **Backend-aware defaults out of the box**: PostgreSQL with `LISTEN/NOTIFY` uses a gentle `2s` fallback poll; SQLite uses in-process wakeups plus `750ms` fallback to avoid write-lock contention; explicit caller overrides always win.
- **Batch `Run` engine & differentiated retention**: Group jobs into a `Run` with pause/resume/cancel, one-click `rerun_failed`, and `clone`. Opt-in bounded cleanup supports independent windows per class (e.g., keep completed jobs for 1 day, keep dead-letter failures for 7 days for debugging).
- **Embedded & federated Ops WebUI**: Serve the prebuilt console from your host or run the Go CLI (`jobloom ui`). Read, control, replay, maintenance and dispatch grants are independent.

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

Go caps the `default` queue before submitting a job. A Python worker listens in the same PostgreSQL namespace. Set `global_limit` at `global/default` to cap the whole namespace or `queue/<name>` for a single queue. Both ceilings apply together.

Both sides must use SQL `0006`. The install commands below are for the introductory SQLite example.

```text
Go control plane ── config + job ──► PostgreSQL ◄── claim + heartbeat ── Python worker
                                         └───── NOTIFY after commit ───► worker
```

**Go control plane** (`github.com/mudssky/jobloom/go` and its `backend/postgres` package)

```go
func submit(ctx context.Context, dsn string) error {
    db, err := postgres.Open(ctx, postgres.Config{DSN: dsn, EnableListenNotify: true})
    if err != nil {
        return err
    }
    defer db.Close()
    loom := jobloom.New(jobloom.WithBackend(db))
    _, err = loom.UpsertConfig(ctx, jobloom.UpsertConfigRequest{
        ScopeType: jobloom.ConfigScopeQueue,
        ScopeID:   "default",
        Namespace: jobloom.ConfigNamespaceRuntime,
        Config:    json.RawMessage(`{"global_limit": 4, "local_limit": 2}`),
    })
    if err != nil {
        return err
    }
    _, err = loom.Enqueue(ctx, "crawl.feed", map[string]any{"source_id": "news"},
        jobloom.WithConcurrencyKey("site:news"))
    return err
}
```

**Python worker (same PostgreSQL namespace)**

```python
from jobloom import JobLoom, set_phase
from jobloom.postgres import PostgresBackend

async def work(dsn):
    async with await PostgresBackend.open(dsn) as backend:
        app = JobLoom(backend, service_name="crawler-worker", concurrency=2)

        @app.task("crawl.feed")
        async def crawl(job):
            await set_phase("fetching")
            return {"source_id": job.payload_json["source_id"]}

        app.on_config_change("runtime", lambda cfg: print("runtime revision:", cfg.revision))
        await app.start()
```

## Install in your project

Choose **one** SDK. No repository checkout is needed.

**TypeScript**

```sh
npm install jobloom@0.9.0
```

**Rust**

```sh
cargo add jobloom@0.9.0 --features sqlite && cargo add tokio --features macros,rt-multi-thread && cargo add serde_json
```

**Go** (pure Go, zero CGO)

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite@v0.9.0
```

**Python**

```sh
python -m pip install "jobloom[sqlite] @ git+https://github.com/mudssky/jobloom.git@e98d06a485414d32da704bb867dfe45fc5144a84#subdirectory=python"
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

## Inspect & tune in the Ops Console

Install the standalone Go CLI (`jobloom`) from [Releases](https://github.com/mudssky/jobloom/releases) or with Go:

```sh
go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.9.0
JOBLOOM_DSN=sqlite:reading.db jobloom ui --addr 127.0.0.1:0
```

Or mount the [WebUI](webui/README.md) inside your application at `/_jobloom/?layout=embed&theme=auto&lang=en`. A direct viewer is read-only. Default mounts are also **read-only** (`ops:read`). Authorize queue or config changes (`ops:control`), replay (`ops:replay`), bounded expiry (`ops:maintenance`) and schedule delivery (`ops:dispatch`) separately. Dispatch also requires host approval for the exact action and target. None allows physical deletion.

## Storage Backends & Default Cadence

| Backend | Dependencies | Best For | Default Poll / Scheduler | Wakeup Mechanism |
| --- | --- | --- | --- | --- |
| **Memory** | None | Tests, prototypes, Redis fallback | `250ms` / `1s` | In-process |
| **SQLite** | Single `.db` file | Single-host apps, desktop, self-hosted | `750ms` / `2s` | In-process commit wakeup + fallback poll |
| **PostgreSQL** | Postgres | Multi-instance & polyglot clusters | `2s` (`1s` w/o NOTIFY) / `2s` | Cross-language `LISTEN/NOTIFY` + fallback poll |
| **Redis** | Standalone Redis 7+ | Low-latency queues | `500ms` / `2s` | Atomic Lua; `FailClosed` on governed prefixes, disposable fallback on a separate prefix only |

## Documentation

- [Spec v1](./spec/v1/README.md) — Domain model, fencing tokens, migrations (`0001`–`0006`), dynamic configs, and verb parity
- [Polyglot Workers & Shared Limits](./docs/polyglot-workers.md) — Worker discovery, `concurrency_key`, `set_phase`, custom permanent error codes
- [Retention & Throughput](./spec/v1/retention.md) — Differentiated cleanup windows, fair queues, atomic chunking, cache coalescing
- [Observability Extensions](./spec/v1/observability.md) — Metrics, SSE stream, outbound alert webhooks
- [WebUI Embedding](./webui/README.md) — Standalone, embedded, and federated console setup
