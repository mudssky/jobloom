# JobLoom Specification v1 (`spec/v1`)

This directory is the **Single Source of Truth** for all JobLoom SDKs (`rust/`, `go/`, `python/`, `ts/`), the companion CLI, and the shared/federated WebUI.

## 1. Core Domain Entities

### 1.1 `Run` (Optional Batch Container)
A `Run` groups a batch of related jobs (e.g., crawling 500 URLs, scraping 200 library tracks). Single ad-hoc jobs MAY omit `run_id` (`NULL`).
- **Control status (`control_status`)**: `active | paused | cancelled`
- **Lifecycle status (`status`)**: `pending | running | completed | failed | partial_failed | cancelled`
- **Derived progress**: `total_items`, `completed_items`, `failed_items`, `retry_pending_items`, `running_items`, `pending_items`, throughput, and ETA.
- **Control operations**:
  - `pause`: sets `control_status = 'paused'`, preventing new claims for items in this run while letting in-flight attempts finish gracefully.
  - `resume`: transitions `paused` back to `active`.
  - `cancel`: sets `control_status = 'cancelled'`, marks non-terminal jobs `cancelled`, marks active attempts `lost`, and invalidates their `fencing_token`.
  - `rerun-failed`: clones only `failed`/`dead` jobs from a source run into a new run with `parent_run_id` and `rerun_kind = 'failed'`.
  - `clone`: clones all original job inputs from a source run into a new run with `rerun_kind = 'clone'`.

### 1.2 `Job` (Durable Unit of Work)
- **Identity**: `id` (UUID/ULID), `queue` (default `"default"`), `job_type`, optional `run_id`, optional `item_key`, optional `dedup_key`.
- **Priority**: Signed integer where **higher value = higher priority**. Standard constants:
  - `Low = -10`
  - `Normal = 0`
  - `High = 10`
  - `Urgent = 100`
- **Statuses**: `pending | running | retry_wait | completed | dead | cancelled`
- **Deduplication & Priority Jump-Queue**:
  - When enqueuing with a non-empty `dedup_key` and an active (`pending` or `retry_wait`) job with the same `(queue, dedup_key)` already exists:
    - Do **NOT** create a duplicate row.
    - If `incoming.priority > existing.priority`, **bump `existing.priority` in place** (and pull `run_at` forward to `min(existing.run_at, incoming.run_at)` if urgent/immediate), returning `deduplicated: true, priority_bumped: true`.
    - If a matching job is currently `running`, return `deduplicated: true, priority_bumped: false` without disturbing the active attempt.
- **Lease & Fencing**:
  - `fencing_token` is a monotonically increasing 64-bit integer incremented on every claim.
  - Every `heartbeat`, `complete`, `retry`, or `fail` MUST check `(job_id, attempt_id, fencing_token)`. Mismatches return `fencing_mismatch` and MUST NOT mutate terminal state.
  - Reconciler rescues jobs in `running` whose `locked_until < now()` (incrementing `attempts` and moving to `retry_wait` or `dead` per retry budget, marking the stale attempt `lost`).

### 1.3 `Attempt` (Execution History per Job)
Records every execution attempt (`attempt_no`, `worker_id`, `fencing_token`, `phase`, `started_at`, `finished_at`, `status: running | completed | retry | failed | lost`, `error_code`, `error_message`, `result_summary_json`).

### 1.4 `Schedule` & `ScheduleRun` (First-Class Cron / Interval Control Plane)
- **Trigger**: Either standard 5/6-field `cron_expr` (with optional `timezone`, default `"UTC"`) OR fixed `interval_seconds`.
- **Control fields**: `enabled`, `paused`, `running_run_id` (re-entrancy guard), `next_run_at`, `last_run_at`, `last_status`, `last_duration_ms`, `last_summary`, `last_error`, `consecutive_failures`.
- **Execution modes (Distributed Safety)**:
  - `cas` (default): Any node atomically claims a due schedule via Compare-And-Swap (`WHERE id = ? AND enabled = 1 AND paused = 0 AND running_run_id IS NULL AND next_run_at <= now()`).
  - `leader`: Runs only on the instance currently holding the `LeaderLock` (e.g., PostgreSQL advisory lock or lease table), matching single-leader observability (`leadership: leader | standby | unavailable`).
- **Manual Trigger (`Run Now`)**: Creates a `ScheduleRun` with `trigger_source = 'manual'`, honoring the same `running_run_id` re-entrancy guard unless `allow_concurrent` is explicitly enabled.

### 1.5 Policies
- **`RetryPolicy`**: `max_attempts`, `backoff_mode: fixed | exponential`, `base_delay_ms`, `max_delay_ms`, `jitter_ms`. Handler-returned explicit `RetryAfter(duration)` takes highest precedence (no extra jitter added).
- **`RateLimitPolicy`**: Resource-scoped `max_concurrency` and/or `min_start_interval_ms` (pacing).
- **`CachePolicy`**: Optional `(cache_key, ttl_seconds)` lookup/store for idempotent crawl/scrape pipelines.

## 2. Host Database Isolation (`DatabaseNamingConfig`)

SQL backends MUST support embedding JobLoom tables inside a host application's existing database without collisions:
- `schema`: Optional PostgreSQL schema name (ignored on SQLite).
- `table_prefix`: Optional prefix (default `"jobloom_"`). Logical table names:
  - `<prefix>runs`
  - `<prefix>jobs`
  - `<prefix>attempts`
  - `<prefix>schedules`
  - `<prefix>schedule_runs`
  - `<prefix>leader_leases`
  - `<prefix>cache`

## 3. Backends & Fallback Contract

| Mode | Identifier (`backend_mode`) | Notes |
| --- | --- | --- |
| In-Memory | `memory` | Zero-dep default; non-durable across restarts |
| SQLite | `sqlite` | Single-file durable; WAL mode; supports transactional enqueue |
| PostgreSQL | `postgres` | Distributed `FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY`, advisory/lease leader lock, transactional enqueue |
| Redis (Standalone) | `redis` | ZSET + Hash + Lua atomic claim/lease/dedup; bounded history |
| Redis Fallback | `redis_memory_fallback` | Active ONLY when `FallbackPolicy::FallbackMemory` is configured and Redis is unreachable; `/api/v1/health` MUST report `degraded: true` |

## 4. Machine Error Codes

All SDKs and HTTP endpoints MUST emit stable machine-readable error codes:
- `not_found`
- `already_exists`
- `fencing_mismatch`
- `schedule_already_running`
- `invalid_state_transition`
- `rate_limited`
- `backend_unavailable`
- `registry_not_configured`
- `invalid_argument`

## 5. Polyglot API Vocabulary (Mandatory Verb Parity)

All SDKs MUST share the exact same domain verbs, mapped strictly to each language's idiomatic casing and parameter style (Rust builder, Go functional options, Python kwargs + optional decorator sugar, TS options object):

| Operation | Rust (`snake_case`) | Go (`PascalCase`) | Python (`snake_case`) | TypeScript (`camelCase`) |
| --- | --- | --- | --- | --- |
| Register job handler | `register_job` | `RegisterJob` | `register_job` (+ `@app.task`) | `registerJob` |
| Register schedule | `register_schedule` | `RegisterSchedule` | `register_schedule` (+ `@app.schedule`) | `registerSchedule` |
| Enqueue / dedup bump | `enqueue` | `Enqueue` | `enqueue` | `enqueue` |
| Submit batch run | `submit_run` | `SubmitRun` | `submit_run` | `submitRun` |
| Manual schedule run | `trigger_schedule_now` | `TriggerScheduleNow` | `trigger_schedule_now` | `triggerScheduleNow` |
| Rerun failed items | `rerun_failed` | `RerunFailed` | `rerun_failed` | `rerunFailed` |
| Process one batch / loop | `run_once` / `start` | `RunOnce` / `Start` | `run_once` / `start` | `runOnce` / `start` |
| Health snapshot | `health` | `Health` | `health` | `health` |

## 6. Zero Web-Framework Lock-In

Core SDK crates/packages MUST NOT depend on any opinionated Web framework:
- **Go**: expose standard library `net/http` (`http.Handler`) — works with stdlib, Chi, Gin, Echo, Fiber.
- **Rust**: implement framework-agnostic `OpsService` and standard `http` / `tower::Service` adapter; framework glue (e.g. `axum`) MUST remain a thin, optional feature flag.
- **Python**: expose a standard **ASGI 3.0** callable — works with FastAPI, Starlette, Litestar, Uvicorn with zero framework dependency.
- **TypeScript**: expose a Web-standard Fetch API handler `(req: Request) => Promise<Response>` — works with Hono, Bun, Deno, Next.js, Node 20+.

