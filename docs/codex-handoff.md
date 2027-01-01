# Historical handoff: JobLoom's initial implementation

> **Archived design notes, not current instructions.** The milestones and
> coverage below describe the initial scaffolding. For current behavior use
> [Spec v1](../spec/v1/README.md), the [roadmap](../.fernflow/roadmaps/v0-polyglot-release/roadmap.md)
> and the [verification guide](verification.md).

This document is the structured blueprint for implementing the concrete backends, HTTP adapters, CLI, WebUI, and Python/TS SDKs on top of the verified `spec/v1/` contract and compiling `MemoryBackend` scaffolds in `rust/` and `go/`.

## Baseline Already Verified in Repo
- `spec/v1/`: Authoritative domain spec, `schema/sqlite.sql`, `schema/postgres.sql`, `redis-model.md`, `openapi.yaml`, and 16 conformance scenarios (`conformance/scenarios.yaml`).
- `rust/`: Compiles cleanly (`cargo test --all-targets`) with `JobLoom`, `Backend` / `LeaderLock` traits, full `MemoryBackend`, and passing conformance tests (`C01`–`C14`, `C16`).
- `go/`: Compiles cleanly (`go vet ./... && go test -race ./... && go build ./cmd/jobloom`) with zero CGO, `Loom`, `Backend` / `LeaderLock` interfaces, full `MemoryBackend`, working `net/http` Ops API (`httpapi.go`), and passing conformance tests.
- `python/`, `ts/`, `webui/`: Interface & package skeletons aligned 1:1 with `spec/v1`.

---

## Milestone M1 — Rust Persistent/Distributed Backends, Scheduler Runtime & Axum Adapter (`rust/`)

### Scope
1. **Shared Rust Conformance Test Harness**:
   - Extract `tests/conformance_memory.rs` into a reusable async test suite function `run_conformance_suite(backend: Arc<dyn Backend>)` covering all 16 scenarios (`C01`–`C16`), so Memory, SQLite, Postgres, and Redis all prove identical semantics.
2. **SQLite Backend (`--features sqlite`)**:
   - Implement `SqliteBackend` on `sqlx 0.9` (`sqlite`) applying `spec/v1/schema/sqlite.sql` with `DatabaseNamingConfig.table_prefix` substitution, `WAL` + `busy_timeout = 5000`, atomic claim (`UPDATE ... RETURNING`), dedup + in-place priority bump, fencing-checked writes, lease rescue, and transactional enqueue helper `enqueue_in_tx(&mut Transaction<Sqlite>, ...)`.
3. **PostgreSQL Backend (`--features postgres`)**:
   - Implement `PostgresBackend` + `PostgresLeaderLock` (PG advisory lock / `leader_leases` table) on `sqlx 0.9` (`postgres`) using `FOR UPDATE SKIP LOCKED`, optional `LISTEN/NOTIFY` wake-up, `schema` + `table_prefix` isolation, and transactional enqueue.
4. **Redis Standalone + Fallback Backend (`--features redis`)**:
   - Implement `RedisBackend` per `spec/v1/redis-model.md` with embedded Lua scripts (`enqueue_dedup`, `promote_and_claim`, `complete_or_fail_fenced`, `rescue_expired_leases`, `claim_schedule_cas`).
   - Implement `FallbackPolicy`: default `FailClosed`; opt-in `FallbackMemory` wraps `MemoryBackend::as_redis_fallback(...)` with background reconnect probe.
5. **Background Runtime (`Worker` + `Scheduler` + `Reconciler`)**:
   - `croner`-powered Cron expression calculation (with timezone support), CAS & Leader scheduling modes, worker concurrency + `RateLimitPolicy` (concurrency + pacing) + `CachePolicy` + heartbeat renewal + graceful shutdown (`CancellationToken`).
6. **Framework-Agnostic Ops Service & Optional Axum Glue (`--features http-service` / `--features axum`)**:
   - Implement framework-agnostic `OpsService` and a standard `http` / `tower::Service` adapter serving all endpoints in `spec/v1/openapi.yaml`.
   - Keep `--features axum` (and optional `--features webui`) as a thin forwarding wrapper (~50 LOC) with zero core coupling to Axum.

### Acceptance Gate
- `cd rust && cargo test --all-targets --features sqlite,axum` passes all 16 conformance tests (plus PG/Redis tests gated by `JOBLOOM_TEST_PG_DSN` / `JOBLOOM_TEST_REDIS_URL`).

---

## Milestone M2 — Go Persistent/Distributed Backends, Scheduler Runtime & Companion CLI (`go/`)

### Scope
1. **Shared Go Conformance Suite**:
   - Refactor `go/jobloom_test.go` into `RunBackendConformance(t, factory)` executed against `Memory`, `SQLite`, `Postgres`, and `Redis`.
2. **Pure-Go SQLite Backend (`go/backend/sqlite`, zero CGO)**:
   - Implement on `modernc.org/sqlite` + `database/sql` matching `spec/v1/schema/sqlite.sql` and `DatabaseNamingConfig`.
3. **PostgreSQL Backend & LeaderLock (`go/backend/postgres`)**:
   - Implement on `github.com/jackc/pgx/v5/pgxpool` with `FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY`, `PostgresLeaderLock` (advisory lock with `Lost()` semantics aligned with multi-instance standby failover), and transactional enqueue.
4. **Redis Standalone + Fallback Backend (`go/backend/redis`)**:
   - Implement on `github.com/redis/go-redis/v9` with the exact same 5 Lua scripts from `spec/v1/redis-model.md` and `FallbackPolicy` (`FailClosed` / `FallbackMemory`).
5. **Background Runtime (`Start(ctx)`, Worker, Scheduler, Reconciler)**:
   - `robfig/cron/v3` cron scheduling, rate limit / pacing, cache lookup, lease heartbeat, graceful shutdown.
6. **Companion CLI (`go/cmd/jobloom`)**:
   - Implement `ui` (serve embedded WebUI against `--dsn` or federated `--endpoints`), `schedule`, `run`, `job`, `db upgrade` / `db upgrade-sql` with `--json` output for human and agent usage.

### Acceptance Gate
- `cd go && CGO_ENABLED=0 go vet ./... && go test -race ./... && CGO_ENABLED=0 go build ./cmd/jobloom` all pass.

---

## Milestone M3 — Shared & Federated React Ops WebUI (`webui/`)

### Scope
- React + Vite + TypeScript + Tailwind UI consuming `ts/src/index.ts` (`JobLoomOpsClient`).
- Support both single-node embedded mode (relative base path) and federated multi-service mode (tabs/switcher across `melo`, `xdl`, `lifeops`, crawlers).
- Export compact static build artifacts for Go `go:embed` and Rust `rust-embed`.

---

## Milestone M4 — Python & TypeScript Full SDKs (`python/`, `ts/`)

### Scope
1. **Python SDK (`python/`)**:
   - Ergonomic `@app.task(retry=..., limit=..., cache=...)`, `@app.schedule(...)`, `app.run(...)`, `app.submit(...) + app.work(...)`, adaptive Rich/plain progress reporter, plus `Memory` / `SQLite` / `PostgreSQL` / `Redis (fallback)` backends passing the 16 `spec/v1` conformance scenarios.
2. **TypeScript SDK (`ts/`)**:
   - Expand `JobLoomOpsClient` with full Run/Schedule/Job mutations + optional Node/Bun `Memory` / `SQLite` / `Postgres` / `Redis` worker runtime.
3. **Cross-Language Interop Test**:
   - Prove a job enqueued by Rust into SQLite/PG/Redis can be inspected by the Go CLI/WebUI and claimed/completed by Go or Python with identical schema & JSON wire format.
