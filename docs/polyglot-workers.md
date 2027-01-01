# Polyglot Workers, Discovery and Shared Limits (revisions 0002–0003)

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
  saturated keys within a bounded scan window. A large blocked backlog can
  hide later work outside the window. Use separate queues when isolation
  is required; an empty claim is not proof that a queue is empty.
- PostgreSQL claims lock applicable global and queue caps first, then
  `ResourceLimit → Run → Job → Attempt`; completion, cancellation and expired lease rescue release slots
  automatically.

## 3. Handler phase updates and structured permanent errors

All four SDKs expose consistent handler ergonomics:

- **Fenced phase updates**: call `SetPhase(ctx, label)` (Go),
  `await set_phase(label)` / `set_phase(label)` (Python), `setPhase(label)`
  (TypeScript), or `ctx.set_phase(label)` (Rust) to update the active attempt
  `phase` under the current fencing token. Use 1–64 Unicode scalar values,
  not bytes. Controls and surrounding whitespace are rejected, not trimmed.
  A label is private unless explicitly reviewed and allowed in Ops.
- **Custom permanent error codes**: return `PermanentWithCode(code, err)` (Go),
  raise `PermanentError(msg, code=...)` (Python), throw
  `new PermanentError(msg, { code })` (TypeScript), or return
  `ExecutionResult::permanent_with_code(code, msg)` (Rust) with a low-cardinality
  ASCII code matching `^[a-z][a-z0-9_.-]{0,63}$` (for example `auth_required`).
  The job transitions straight to `dead` without burning retry attempts and
  records the code in `last_error_code` and `attempt.error_code`.

## 4. Hot controls and business defaults (revision `0003`)

Use `runtime.global_limit` at `global/default` for the whole store namespace
or at `queue/<name>` for one queue. Both ceilings apply at claim time, even
when different SDKs compete. `local_limit` changes the number of slots per
worker; shrinking it or setting `draining` does not cancel running attempts.
Use separate namespaces for non-sensitive business defaults. See the
[merge, schema and CAS rules](../spec/v1/README.md#17-dynamic-configuration-and-hot-runtime-controls-revision-0003).

PostgreSQL configuration changes notify listeners on commit. Go and Rust
opt into LISTEN, Python enables it on writable connections by default,
and TypeScript polls. Use the same schema and table prefix for all peers.
Notifications are hints, not an acknowledgment that every worker has applied
a change.

For different sets of local schedule callbacks in one namespace, use the
default CAS mode. The single `scheduler` lease does not route work: only
use leader mode when every contender can run every leader-mode callback.

The scheduler also renews leadership. At startup, `leader_ttl` must cover
at least three scheduler intervals. The default TTL (15 s) supports both
the 1 s memory interval and the 2 s durable-store interval. If you set
a 3 s TTL, either explicitly set the scheduler interval to 1 s or raise
the TTL to at least 6 s. Changing the job poll interval cannot fix this.
A hot interval above a worker's TTL / 3 leaves it using its validated
startup interval.

## 5. Upgrading the shared store

Coordinate the rollout: old SDKs can reject an unknown SQL revision or
claim work without enforcing the new limits. Upgrade all claimers before
relying on these ceilings. For SQLite or PostgreSQL, use `jobloom db upgrade`
or opt into automatic migration on a writable handle. Revisions `0002`
and `0003` are additive; the migration ledger retains earlier checksums.
Read-only access never upgrades a database. Redis uses the packaged Lua
dispatcher, not SQL migrations.
