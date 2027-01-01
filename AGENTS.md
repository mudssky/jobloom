# JobLoom contributor guide

JobLoom is an MIT-licensed embedded job queue, batch runner and scheduler with a federated Ops UI. See the [roadmap](.fernflow/roadmaps/v0-polyglot-release/roadmap.md) for scope.

## Change workflow

- **Spec first:** update [spec/v1](spec/v1/README.md) and its conformance scenarios before changing public behavior. Align all four SDKs, the [CLI](go/cmd/jobloom/) and WebUI with the canonical API verbs.
- Append migrations and test upgrades. Never edit a released revision.
- Never hand-edit generated copies. Run `python3 scripts/sync-contracts.py` (SQL/Lua) or `python3 scripts/sync-webui.py` (built WebUI) with `--write`, then `--check`.
- Follow the [verification guide](docs/verification.md). Report contract checks, native SDK tests and cross-language interop separately. Skipped checks are not passes.

## Guardrails

- Keep dependencies MIT-compatible. Never commit secrets, credentials, cookies, internal hostnames, private IPs or personal absolute paths, including in docs and fixtures.
- Keep [SDKs](spec/v1/sdk.md) framework-neutral. Ship pure Go (`CGO_ENABLED=0`). Rust defaults to `memory` only; drivers, HTTP adapters and WebUI are opt-in.
- Prefer Jobs, Runs and Schedules. Any DAG design must be static, reject cycles, limit size, depth and work, and define failure handling. No replay engine or separate orchestrator.
- Honor `DatabaseNamingConfig` for PostgreSQL schemas and SQL table prefixes. Never hardcode table names.
- Atomically check running state, live lease and `(job_id, attempt_id, fencing_token)` on every heartbeat, completion, failure and worker retry. Stale writes return `fencing_mismatch` without mutation.
- Redis defaults to `FailClosed`. Explicit `FallbackMemory` covers only unsent, disposable standalone jobs without receipts. Report `backend_mode=redis_memory_fallback` and `degraded=true` in health.
- Keep [Ops](spec/v1/ops.md) read-only by default. Reads require no business handlers. Authorize control and replay separately.
