# JobLoom Contributor & Agent Guide (`AGENTS.md`)

## Repository Positioning

`jobloom` is an **open-source (MIT)** polyglot job queue, batch run engine, cron scheduler, and federated ops UI library (`github.com/mudssky/jobloom`).

### Hard Open-Source-Ready Rules (Mandatory)
- Never commit secrets, API tokens, credentials, cookies, internal hostnames, private IP addresses, or personal absolute paths anywhere in source, docs, fixtures, or git history.
- Keep all dependencies compatible with MIT open-source distribution.
- Go code MUST remain **pure Go (zero CGO)** (`modernc.org/sqlite`, `pgx/v5`, `go-redis/v9`, standard `net/http`).
- Rust code MUST keep default features lightweight (`memory` enabled by default; `sqlite`, `postgres`, `redis`, `axum`, `webui` strictly behind feature flags).

## Single Source of Truth (`spec/v1/`)

All language implementations (`rust/`, `go/`, `python/`, `ts/`) and UI/CLI (`webui/`, `cmd/jobloom/`) MUST conform to `spec/v1/`:
1. `spec/v1/README.md` — Domain model, state transitions, Lease/Fencing semantics, naming isolation, fallback policy.
2. `spec/v1/schema/sqlite.sql` & `spec/v1/schema/postgres.sql` — Authoritative SQL schemas.
3. `spec/v1/redis-model.md` — Authoritative Redis keyspace, Lua atomicity, and fallback contract.
4. `spec/v1/openapi.yaml` — Authoritative HTTP Management & Federated Ops API contract.
5. `spec/v1/conformance/scenarios.yaml` — Authoritative cross-language behavioral test matrix.

When adding or changing any public behavior, **update `spec/v1/` first**, then align SDKs and conformance tests.

## Architectural Red Lines

1. **No DAG / Arbitrary Workflow Orchestration in v1**: Keep JobLoom focused on single-step durable jobs, batch `Run`s, and cron/interval `Schedule`s.
2. **Fencing Token Guard on Every Terminal Write**: Every `complete`, `fail`, `retry`, and `heartbeat` call MUST verify `(job_id, attempt_id, fencing_token)`. Stale workers MUST receive `FencingMismatch` and never overwrite newer attempts.
3. **Explicit Fallback Policy for Redis**: Default is `FailClosed`. Only when the caller explicitly opts into `FallbackMemory` may Redis connectivity failures degrade to local in-memory execution, and `/api/v1/health` MUST report `backend_mode: "redis_memory_fallback"` and `degraded: true`.
4. **Host Database Isolation**: SQL backends MUST honor `DatabaseNamingConfig` (`schema` for Postgres, `table_prefix` for SQLite & Postgres) without hardcoding table names.
5. **Read-Only Ops API Decoupling**: Listing runs, jobs, schedules, health, and history MUST work without registering business handlers.
6. **Cross-Language Verb Parity & Zero Web-Framework Lock-In**: Follow the canonical method vocabulary in `spec/v1/README.md` §5. Core libraries MUST remain Web-framework agnostic (Go `net/http`, Rust `OpsService` + `http`/`tower` with optional thin `axum` glue, Python ASGI 3.0, TS Fetch API).

## Verification Commands

- **Rust**: `cd rust && cargo test --all-targets`
- **Go**: `cd go && go vet ./... && go test -race ./... && go build ./cmd/jobloom`
- **Docs / Secrets**: Verify no internal hostnames or secrets before committing.

## Milestone Implementation Guide

See the [roadmap](./.fernflow/roadmaps/v0-polyglot-release/roadmap.md) for milestone scope and the [verification guide](./docs/verification.md) for local checks and release criteria.
