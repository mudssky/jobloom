# SDK embedding and packaging (v1)

These are integration contracts, not a capability or release report. The
[domain verbs](README.md#5-polyglot-api-vocabulary-mandatory-verb-parity),
[Ops projections](ops.md) and [native vectors](conformance/README.md) apply
unchanged. There is no mandatory JobLoom daemon.

## Host boundary

The producer, Worker, Ops reader, controller and UI are separate roles.
Importing a package, constructing a handler or mounting Ops must not listen on
a port, install signal handlers, migrate storage or start background workers.
The host owns its event loop, router, credentials, start/stop and transaction
boundaries. A read-only deployment needs neither handlers nor business code.
The CLI is a separate Go executable, not a dependency of any SDK.

| Host | Mount relative to the configured base, e.g. `/_jobloom` |
| --- | --- |
| Go | `http.Handler`; strip the mount once with `http.StripPrefix` |
| Rust | `OpsService` with optional HTTP/Tower and Axum glue |
| Python | ASGI 3.0 callable; handle a stripped path or an ASGI `root_path` prefix exactly once |
| TypeScript | Web Fetch `(request: Request) => Promise<Response>`; strip the configured mount on a segment boundary |

All serve `/api/v1/...` relative to that base. Preserve raw path segmentation
where provided; never reinterpret an encoded slash as a resource separator.
Return a safe error rather than a stack trace. Apply independent read, control,
replay and maintenance grants **before** storage access. A host can protect the entire
mount with its middleware. Cookie-authenticated writes require host CSRF
protection. Neither UI assets nor the CLI's service inventory are prerequisites
for a single-service API.

## Async SDKs

- Python 3.10+: `from jobloom import JobLoom`. Keyword arguments and optional
  `@app.task(...)` / `@app.schedule(...)` decorators use the same policies as
  explicit registration. A decorator declares work; it must not perform I/O
  on module import. Install database extras separately. Progress rendering is
  opt-in, plain on non-TTY streams, and never consumes the raw payload.
- TypeScript: the package root retains the browser-safe `JobLoomOpsClient`,
  with no Worker, Node builtins or database driver imports. Import
  `JobLoom` from `jobloom/worker`. Store adapters have separate subpaths;
  do not eagerly import a database driver the application did not select.
- Use async calls for storage and execution. Default to an isolated Memory
  instance, queue `default`, one execution slot and a 30-second lease. Accept
  JSON values, not executable objects. Keep ownership separate from mutable
  handler data. Use exact integers internally (Python int; JS bigint or
  decimal string for int64), never JS Number for a fencing token. The wire
  format remains UTC milliseconds and decimal strings as specified in v1.
- Register before starting. The host can run one bounded pass or a cancellable
  loop. Keep heartbeats alive independently of progress. Signal cancellation
  on ownership loss; callbacks may ignore cancellation, so always fence final
  writes. CPU-bound work must yield or run outside the event loop. A failed
  acknowledgement is not an instruction to invoke a handler again.
- Keep storage capabilities replaceable: a reader need not implement claims,
  and a Worker must not depend on HTTP types. A caller-owned SQL transaction
  is never committed, retried or rolled back by the SDK. Use the same
  migration ledger, clock and Redis failure policy as Rust and Go.

## Governance capabilities (M8)

The [M8 verbs](README.md#5-polyglot-api-vocabulary-mandatory-verb-parity)
are available on the built-in governed stores, not requirements on an
existing reader or third-party adapter. A missing capability cannot be
emulated by a client-side read, sleep and unconditional write.

- Use explicit nonempty queue and, for type controls, job type. Return the
  current state of **that scope** on pause/resume. The HTTP adapter maps
  `pauseClaims`/`resumeClaims` to the queue verb when the type is omitted,
  otherwise to the queue-local type verb. The pause list and dead preview are
  read capabilities; their [filters and ordering](ops.md#governance-operations-m8)
  apply before pagination in storage.
- The resource key and dedup key never cross Ops. The host passes
  `(queue, dedup_key, expected_job_id, expected_fencing_token)` to conditional
  cancel. Cooldown is a separate shared write, even inside a handler;
  do not repeat it after a lost response or turn it into a Job retry.
- Pass timeout duration and absolute expiry on enqueue, atomic batch/chunk
  inputs and Run items. Use exact milliseconds; native optional durations
  must distinguish absence from an invalid explicit zero. Start an Attempt's
  timeout at reservation, including time spent waiting for a local permit
  or cache fill. Stop renewing at the cutoff, signal the handler and discard
  late results; cancellation is not confirmation of a storage transition.
- Replay consumes an immutable ordered selection of ID/token pairs and
  a rate, not a resumable query. Return the same per-ID outcomes as Ops.
  In particular neither a privileged SDK caller nor a CLI may replace
  guarded replay with a loop of legacy ID-only retries.
- Run [expiry and retention](retention.md#expiry-and-maintenance-m8)
  independently of handler registration and queue pauses. Enabling a
  controller does not enable a maintenance loop.
- Worker registration replaces capabilities; a heartbeat patches them.
  Preserve omitted lists, concurrency and metadata. An explicit empty
  list clears it, and explicit JSON null clears private metadata. Do not
  collapse these into omission or expose metadata in Ops. A heartbeat
  for a removed registration returns `not_found`, never an implicit upsert.

On PostgreSQL, keep polling-only configurations valid. With listening
enabled, share one **dedicated** LISTEN session per compatible process/runtime,
database, credential identity, connection security settings and physical
namespace. Do not share across principals or transaction pools. Fan out
bounded wakeups to independent subscribers; the last unsubscribe releases
the session. Enqueue, cancellation and config changes signal only on commit;
rollback sends nothing. A lost socket or dropped notification never disables
polling/heartbeat checks. After reconnect, resubscribe then reconcile the
store before relying on hints. Never put keys, credentials or payloads into
channel names, notification bodies or diagnostics. Resolve the physical schema
on the connection, including when using `search_path`. Send an empty payload
on `jlq_` followed by the first 32 lowercase hex digits of SHA-256 over the
UTF-8 string `physical_schema:table_prefix`. A subscriber need not own a
scheduler or maintenance lease.

## Dispatch capabilities (M9)

Use separate optional store capabilities for [atomic dispatch and
finishes](README.md#19-declarative-dispatch-and-run-finishes-m9).
Ordinary Workers and readers do not need scheduling capabilities. All
schedulers, including callback-only ones, require indexed due discovery.
Reject a missing capability with `backend_unavailable` **before** persisting
a callback or starting an authorized dispatcher. Never scan the Ops list
as a substitute or emulate admission with two calls. An incompatible
stored layout is `invalid_state_transition`. Preserve the browser-safe TS root.

- Keep `register_schedule` for callbacks and support an explicit expected
  revision for guarded registration. Keep the old Run Now API callback-only.
  Enqueue uses distinct declaration and manual verbs. Require an explicit
  host policy for the namespace, action, schedule ID, cadence, mode, target
  queue/type and exact private input. Default deny. Authorize replacements
  against **both** the current and proposed definitions. A local handler,
  leadership or Ops read/control grant supplies none of these rights.
- An authorized scheduler can start with no local callbacks or Job handlers.
  Do not issue wildcard Job claims. Before automatic or manual Enqueue,
  evaluate the immutable definition against current dispatch policy outside
  storage locks; submit only its exact revision and trigger proof, never
  caller-replaced Job fields. A policy denial cannot spend an occurrence.
  Do not run application code inside a transaction or Lua script.
- Validate and detach `on_finish` when admitting a Run. The host authorizes
  that target for every selected terminal generation, including outcomes
  caused by later authorized cancellation or retry. No Ops command can
  install or edit a finish. All settling stores, including maintenance-only
  processes, must honor the stored policy without a local registry.
- Use a single immutable [queue policy](retention.md#local-queue-policies-m9)
  per consuming runtime. Validate before registration or claims. Keep
  handler eligibility, availability, admission stop and hot slot checks
  on each sweep. The registry advertises queue names once, not weights.

### Callback binding preflight

- Bind to the revision **returned by registration**. A guarded stale
  registration fails without replacing the working binding. Reject a missing
  bounded due-page capability at registration (`backend_unavailable`, name
  the missing capability locally). Never infer a conflict from an uncertain write.
- At managed startup, before any worker presence, election, claims or
  background loops, check each locally bound callback by ID against the
  authority, including paused and future schedules. No inventory scan.
  Bound concurrency, honor cancellation and serialize or recheck local
  replacements/removals before failing a binding. On failure unwind startup
  so the caller can correct the registration and start the same instance.
- A missing/retired definition, wrong kind or different revision for a local
  callback fails startup with `invalid_state_transition`. Propagate other
  read errors as such. Provide local diagnostics (stage, schedule ID, bound
  and observed revision when available); keep public wire errors and metric
  labels bounded, with no inputs, credentials or connection details.
- Preflight is not a lease. Keep atomic claim checks. Reject a stale manual
  trigger directly. When a due callback row proves a local binding obsolete,
  report `invalid_state_transition` through low-cardinality error observation and
  continue the page without claiming it. Do not flag an unregistered ID,
  a busy slot, an older page than the current local binding, or ordinary CAS
  contention. Never silently rebind. No new
  per-tick inventory reads or cross-process invalidation protocol.

### Managed startup notification

Each managed start may take a fresh, one-shot `started` notification. Signal
once after mandatory startup checks (including callback preflight) pass and
the configured loops have been launched, even on a scheduler-only node or
with no local callbacks. Never signal on startup failure or if cancellation
has already been observed. Do not wait for a receiver, reuse a previous
attempt's signal or turn a dropped receiver into an error. The original
start call still reports errors and completes only on exit.

This is a local lifecycle milestone, not an admission barrier, a health
probe or proof of leadership, worker presence or successful processing.
Retryable background failures remain retryable. Race the notification
against exit, cancellation and a startup deadline; an already known exit
or cancellation takes precedence. Disarm only the deadline on success,
keep supervising exit and drain the old runtime before retrying.

When applying the existing shutdown rules, distinguish stopping admissions
from draining admitted work. Propagate stop to cancellable admission reads,
discard late startup configuration and check stop before the next operation.
Do not initiate registration after observing stop. A blocked presence update
must not postpone the cancellation deadline for active handlers. This is not
a promise that a driver can interrupt an in-flight write: preserve ownership
checks, serialize cleanup and never infer rollback from cancellation.
Stopping admission must not silence failures of already admitted Jobs
during graceful drain. Report failed renewals and rejected or uncertain
settlements through the existing best-effort local error observation, not
as confirmed settlements or a reason to replay the handler.

In async runtimes, cancellation of a callback's own dependency is not a
shutdown request. In Python, an independently cancelled handler leaves the
Attempt unacknowledged for lease recovery; a cancelled automatic dispatch
policy cannot authorize delivery or consume that occurrence. Neither should
terminate the managed loop. Preserve cancellation of the supervising task.

### Bounded due discovery

Scheduler ticks must **not** call the complete Ops inventory.
Use one indexed page per tick, across both modes and kinds. Use defaults
and bounds below in every language; track the continuation in the local
scheduler, never on the Schedule itself.

1. At sweep start sample the authority clock (`cutoff`). Select enabled,
   unpaused, non-deleted definitions with a non-null `next_run_at <= cutoff`
   and strictly after the previous `(next_run_at, id)` tuple, in ascending
   instant then bytewise ID order. Default and maximum page 64, minimum 1.
   Use a seek, not OFFSET, a full sort or an unbounded read before slicing.
2. Inspect at most the requested rows. Advance past **every inspected**
   tuple, including absent callbacks, denied targets, busy guards and stale
   observations. A full page continues next tick with this fixed cutoff.
   A short or empty page ends the sweep; resample and restart next tick.
   Never wrap or fetch a second page in the same tick. A continuously due
   prefix cannot hide later stable rows. An insertion behind the cursor
   waits for the next sweep. A restart may rescan, never redispatch a tick.
   Resolve stored [time zones](timezone/README.md) per row. A recognized
   alias participates using its canonical name. Advance the local tuple
   and report an unrecognized zone or unsupported stored Cron expression
   without poisoning the page, invoking
   host policy or spending an occurrence. Keep inventory readable.
3. Use the current store clock, not the sweep cutoff, for missed ticks and
   the atomic claim. Recheck §1.4/§1.9 even for a just-read row. Compute
   the proposed next time outside the write; a stale proposal loses CAS.
   Process each tuple at most once per page. On shutdown stop before the
   next operation. On store failure stop the pass and report it; keep the
   last inspected position, not the end of an unread page. No retry of an
   uncertain write. A read failure is not an empty result.
4. Elect/renew independently of page contents, including empty, future-only
   and entirely ineligible pages. Drive eligibility from configured leader
   callbacks or explicit Enqueue leader participation, not a full scan.
   Having the callback proof does not opt a managed scheduler into Leader
   Enqueue: require the explicit flag as well as proof and policy.
   Renewal must not wait for callbacks or a long page. Loss immediately
   invalidates local leadership; the store still checks each proof. Standby
   may run CAS. All leader contenders must cover the same callback revisions
   **and** authorized leader targets. Use CAS for heterogeneous registries.

Count one due-page request (≤64 records, no lookahead), at most one cutoff
sample and at most one dispatch/claim per inspected row. Count renewal,
clock reads, actual driver statements and callback work separately. Include
the approved private definition for policy evaluation in the internal
page, not in Ops. Use **no** per-future-schedule or per-skipped-row fetch.

## Step capabilities (M10)

Follow [§1.10](README.md#110-job-step-checkpoints-m10) and the shared
[step fixtures](conformance/steps.json). Use the Job handler's existing
execution context. Provide separate optional step
read and owner capabilities (or equivalent default trait methods). The
absence of either owner operation fails **before** user code. Ordinary
Jobs must not require them. Do not add a registry lookup or extra I/O to
claim, heartbeat or settlement. A read-only adapter can serve the public
timeline without exposing the owner operations.

| SDK | Lazy call in a Job handler |
| --- | --- |
| Go | `jobloom.Step(ctx, "fetch@v1", fn)` using the handler context |
| Rust | `ctx.step("fetch@v1", || async { … }).await`, sharing the guard across context clones |
| Python | `await current_context().step("fetch@v1", fn)`; sync work must not block the loop |
| TypeScript | `await context.step("fetch@v1", () => work())`, never a prestarted Promise |

Expose a way to supply a separate optional reviewed label. It must meet
the existing phase-label grammar, and must not equal the private key.
No automatic key-to-label mapping. Bind the captured lease, not mutable
handler values or ambient last-Job state. The in-flight guard is per
Attempt, not per SDK handle, machine or queue. Reject expired handler
contexts. Cancellation/termination releases local bookkeeping and must
not submit late results. A storage error is not a callback exception to
silently retry. Preserve the existing shutdown, lease renewal and final
settlement protocol.

Distinguish the source of a propagated step error. A confirmed commit
refusal with `invalid_state_transition` is a permanent handler failure.
An unavailable store, an unconfirmed write, a rejected lookup or a lost
lease instead surfaces to the worker without a business settlement. A
callback failure uses the ordinary handler policy. Explicitly handling
a step error inside a handler still lets the handler choose its outcome.
In Rust return `jobloom::Result<ExecutionResult>` to propagate with `?`;
returning an explicit `ExecutionResult` still selects the outcome.

Owner-only `load_step(proof, step_key)` returns a miss or the exact
private `result_json` text. `commit_step(proof, step_key, result_json,
label?)` confirms the insert or identical replay. Never expose these on
Ops. Only `list_job_steps(job_id)` is a reader capability: a coherent
[timeline](ops.md#step-timeline-m10) without key or result, in ordinal
order, with a distinct missing Job state. Reject unsupported or degraded
step storage rather than consulting another backend.

## Packaged data and evidence

The ordered SQLite/PostgreSQL pairs in `spec/v1/schema/`, the portable
calendar in `spec/v1/timezone/` and `spec/v1/redis/dispatch.lua` are authoritative.
`python3 scripts/sync-contracts.py --write` refreshes the
four package-local copies. The default check compares bytes including final
newlines. Build the wheel and npm tarball with these resources; drivers
must not access the repository, current working directory or network to find
them. Do not use a package's rendered SQL for migration checksums.

Handlers receive a cancellation-aware execution boundary that supports fenced
`set_phase` progress labels ([1–64 Unicode scalar values](README.md#16-worker-registry-and-handler-ergonomics-revision-0002)) and
structured permanent error codes matching `^[a-z][a-z0-9_.-]{0,63}$` alongside
explicit `RetryAfter` overrides. Workers automatically register presence and
capabilities when configured, apply backend-aware default poll/scheduler
intervals unless overridden, hot-reload `runtime` and subscribed dynamic
configs via PostgreSQL `LISTEN/NOTIFY`
or heartbeat revision checks, and deregister on graceful shutdown.

Use pytest for Python, and the Node test runner after TypeScript compilation.
Native test identities contain a case ID and a backend (e.g.
`test_C01_complete[memory]`, `memory C01 complete`); parameterize one suite
over actual adapters, not a Memory emulation of a durable store. Test-only
process drivers for C30 implement `produce`, `consume` and `inspect` using
the same isolated environment and JSON protocol as the Go fixture in
`scripts/interop-go.go`. The external harness alone may seed a token.
The separate [governance exchanges](conformance/README.md#governance-exchanges)
use ordinary SDK operations, including actual claims and a guarded replay.
No skipped test or source-only inventory counts as execution evidence.
