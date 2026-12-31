# Polyglot Workers, Discovery and Shared Limits (v0.6 / rev 0002)

JobLoom revision `0002` adds three additive capabilities designed for services
where a host scheduler/API process coordinates independent Workers written in
different languages (Go, Python, TypeScript, Rust) over a shared store
(PostgreSQL, SQLite, or standalone Redis).

## 1. Worker presence and capability discovery

Workers automatically register themselves on `start`, refresh their lease on
heartbeat (`lease / 3`), transition to `draining` on shutdown and mark
themselves `offline` on exit.

- **Host-side discovery (`ListWorkers` / `list_workers` / `listWorkers`)**:
  returns full `Worker` records including optional non-sensitive
  `metadata_json` (for example capability descriptors or parameter schemas) so
  a host control plane can discover available external workers dynamically.
- **Public Ops view (`GET /api/v1/workers`)**: requires `ops:read`, supports
  exact conjunctive filters `status`, `queue` and `job_type`, projects expired
  `online` / `draining` rows as `offline`, and omits raw `metadata_json` to
  preserve JobLoom's zero-leak wire boundary.
- **CLI & WebUI**: inspect workers read-only with `jobloom worker list` or the
  **Workers** tab in the embedded/federated WebUI.

## 2. Cross-process shared concurrency and pacing (`concurrency_key`)

While `RateLimitPolicy` remains process-local, revision `0002` adds an optional
`concurrency_key` on Jobs (and batch `Run` items, preserved across `clone` and
`rerun_failed`) paired with durable `resource_limits`:

- `set_resource_limit` / `SetResourceLimit` / `setResourceLimit` configures
  `max_concurrency` (positive integer) and/or `min_interval_ms` (nonnegative
  milliseconds) per `resource_key`.
- Claims enforce `max_concurrency` against live `running` rows and
  `min_interval_ms` against the store clock (`next_allowed_at`), skipping
  saturated keys within a bounded scan window so unrelated keys are never
  starved.
- PostgreSQL claims acquire locks in `ResourceLimit → Run → Job → Attempt`
  order; completion, cancellation and expired lease rescue release slots
  automatically.

## 3. Handler phase updates and structured permanent errors

All four SDKs expose consistent handler ergonomics:

- **Fenced phase updates**: call `SetPhase(ctx, label)` (Go),
  `await set_phase(label)` / `set_phase(label)` (Python), `setPhase(label)`
  (TypeScript), or `ctx.set_phase(label)` (Rust) to update the active attempt
  `phase` (`<= 64` safe characters) under the current fencing token.
- **Custom permanent error codes**: return `PermanentWithCode(code, err)` (Go),
  raise `PermanentError(msg, code=...)` (Python), throw
  `new PermanentError(msg, { code })` (TypeScript), or return
  `ExecutionResult::permanent_with_code(code, msg)` (Rust) with a low-cardinality
  ASCII code matching `^[a-z][a-z0-9_.-]{0,63}$` (for example `auth_required`).
  The job transitions straight to `dead` without burning retry attempts and
  records the code in `last_error_code` and `attempt.error_code`.

## 4. Upgrading from revision `0001` to `0002`

Revision `0002` (`spec/v1/schema/{sqlite,postgres}_0002.sql`) is strictly
additive and never modifies `0001` bytes or checksums:

- Existing `0001` SQLite or PostgreSQL databases upgrade cleanly when opened
  with `auto_migrate=true` (or via `jobloom db upgrade`), recording both `0001`
  and `0002` SHA-256 checksums in `jobloom_schema_migrations`.
- Read-only openings (`auto_migrate=false`) fail closed until upgraded.
- Redis `dispatch.lua` remains backward-compatible with layout `0001` while
  serving the new additive worker and resource-limit operations.
