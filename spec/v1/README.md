# JobLoom Specification v1

The normative contract for Rust, Go, Python, TypeScript, the CLI and the WebUI.
This is a queue and a scheduler, not a workflow engine. A durable backend provides
**at-least-once delivery within the retry budget**, not exactly-once side effects.
A process may die between a side effect and its acknowledgement. Handlers must
use an idempotent business key, an outbox, or a downstream conditional write;
per-job fencing is not a global lock on an external resource.

**Compatibility boundary:** the [M10 profile](#110-job-step-checkpoints-m10)
in this source tree requires SQL revision `0006` or Redis layout `0004`.
Apply the [offline cutover](#step-cutover-m10) before sharing a store.
Neither the `v1` protocol label nor an older published package implies
support for these operations.

## 1. Domain and atomic transitions

### 1.1 Run (optional batch)

A standalone Job has no run_id. A Run groups a nonempty batch of jobs of the
same task_type and queue. Control is independent of lifecycle.

| Operation | Preconditions | Atomic effect |
|---|---|---|
| submit_run | nonempty, valid inputs, no active key conflict | all jobs and Run become visible together or nothing changes |
| pause | active, nonterminal | paused; existing attempts may finish, no new claims |
| resume | paused, nonterminal | active |
| cancel | nonterminal | cancelled control and lifecycle; only pending/retry_wait/running jobs become cancelled, running attempts become lost, their tokens invalidated |
| rerun_failed | at least one dead item | child Run with dead inputs only, parent_run_id and rerun_kind=failed |
| clone | nonempty | child Run with all original inputs and rerun_kind=clone |

Preserve task, queue, metadata_json, item/dedup keys, trace context, priority,
retry budget, execution_timeout_ms, expires_at and run_concurrency in children.
Reject expired inputs rather than extending their lifetime. Generate fresh identities and
clear execution state and submission receipts. Do not share membership across
Runs. A batch admission or child with conflicting active keys fails atomically
with already_exists; do not silently shrink the batch. Guarded replay of
standalone deaths instead returns one result per Job. Empty sets are
invalid_argument. Reject unknown parent IDs. An existing Run is not an append
target; no implicit attachment to a closed or unrelated Run.

The number of running jobs must never exceed run_concurrency (default 1).
Reserve/release a slot with the corresponding Job and Attempt transition.
Expose total, completed, failed (=dead), cancelled and running counts; pending
and retry_wait counts may be derived. The sum of the six disjoint Job states
equals total. Before any start the Run is pending; after starting it is running
while any nonterminal item remains, including retry waits. Terminal outcome:
cancelled by Run control, otherwise completed if all succeeded, failed if none
succeeded, partial_failed for a mix. Set finished_at only on transition into a
terminal state. Only an explicit dead-job retry may reopen a terminal,
non-cancelled parent: clear finished_at and recompute counters and status.
Other terminal Run controls fail with invalid_state_transition.

### 1.2 Job, deduplication and receipt

Job IDs are opaque, globally unique ASCII strings (UUID, ULID or a typed
random identifier); do not parse a timestamp from them. queue defaults to
"default", job_type must be nonempty. Optional empty keys become null.
Priority is signed int32 (Low -10, Normal 0, High 10, Urgent 100). Among
eligible, unlocked rows order by priority DESC, run_at ASC, id ASC (byte
order); restore that order after UPDATE RETURNING. Limit must be positive.
A worker advertises its accepted types before claim; an unregistered handler
must not consume another worker's retry budget. No empty registry wildcard.
A raw backend claim with no type restriction is an explicit administrative
primitive, not the default runtime behavior.

* A nonempty (queue, dedup_key) is unique among pending, retry_wait and
  running jobs. A single enqueue for an existing key returns the existing
  job (deduplicated=true); never overwrite its payload or membership.
  Running jobs and jobs past start expiry remain untouched. Only a strictly higher priority bumps
  pending/retry_wait jobs in place (priority_bumped=true); bring pending
  run_at forward to min(old,new), never bypass a retry delay. Do not
  conflate a dead item with an active one.
* Optional submission_id identifies one standalone enqueue request per
  queue for the retained lifetime of the row, including terminal states.
  The same receipt returns the existing job without modifying it. A fresh
  submission_id colliding with a different active dedup receipt is a
  conflict, not a second receipt. Clients must reuse IDs only for identical
  intent. Retrying an uncertain write is a lookup/retry on the **original**
  authority, never a second enqueue on a different backend.
* A nonempty batch enqueue must declare atomic or per-item semantics. Do
  not simulate atomic submission with a loop over network calls. Large
  streaming batches and non-strict priority policies are separate extensions.

### 1.3 Attempts, leases and fencing

| From | Operation | To and side effects |
|---|---|---|
| pending / retry_wait | eligible claim, run_at <= now | running; create one running Attempt, increment attempts **once** and fencing_token, retain active_attempt_id, owner and deadline |
| running | heartbeat | renew the lease, optionally update phase; locked_until = min(execution_deadline or infinity, max(old, now + lease)) |
| running | complete | completed, Attempt completed |
| running | retryable failure with budget left | retry_wait at retry_at, Attempt retry; if start expiry elapsed, cancel the Job and record a failed Attempt |
| running | permanent failure or no budget | dead, Attempt failed |
| running | rescue when locked_until <= now | Attempt lost; dead if exhausted, otherwise retry_wait now or cancelled if expired; no extra budget consumption |
| pending / retry_wait | expiry pass at or after expires_at | cancelled without another Attempt, even in a paused Run |
| pending / retry_wait / running | cancel | cancelled, invalidate token, active Attempt lost |
| dead | manual retry | pending now, reset budget count only, clear terminal data, respect parent, start expiry and active dedup rules |

Every heartbeat, complete, fail or worker retry is a **single conditional
transition** on running status, job_id, active_attempt_id, fencing_token and
locked_until > backend_now. Otherwise fencing_mismatch and no changes, even
before rescue. A missing ID is not_found. Clear owner, active attempt and
lease expiry atomically on exit from running. Attempt records include worker,
phase, started_at, finished_at, immutable execution_deadline when configured,
error_code, error_message and result_json. See [the three clocks](#three-independent-clocks).
Attempt number is a lifetime ordinal (the claim token may be used); neither
it nor the signed 64-bit token resets on DLQ replay. Never wrap a token.
If any selected Job already has token **9223372036854775807**, reject the
entire claim with `invalid_state_transition` before reserving a slot,
creating an Attempt or changing any selected Job's ownership or budget.
Cancellation, including whole-Run cancellation, is still allowed: increment
the token unless already at that maximum, where it stays saturated. The
terminal state, cleared ownership tuple and lost active Attempt revoke the
old proof even when the numeric token cannot advance.
A completion with an uncertain result must surface an error; do not re-run
the handler just to retry writing the result.

Default lease 30 seconds. A runtime claims only its free slots and renews
automatically around lease/3, independently of progress reporting. Signal
cancellation on loss; stop acquiring work on shutdown, drain with a bounded
deadline and let unacknowledged leases expire. A run_once result must not
silently count failed ownership/finalization as success.

When a caller omits poll or scheduler intervals, SDKs select backend-aware
defaults (explicit caller overrides always take precedence):
- `memory`: `poll_interval = 250ms`, `scheduler_interval = 1s`.
- `sqlite`: `poll_interval = 750ms` (with in-process wakeup on local enqueue),
  `scheduler_interval = 2s`.
- `postgres` with `LISTEN/NOTIFY` enabled: `poll_interval = 2s`
  (fallback alongside real-time `NOTIFY`), `scheduler_interval = 2s`.
- `postgres` without `LISTEN/NOTIFY`: `poll_interval = 1s`,
  `scheduler_interval = 2s`.
- `redis`: `poll_interval = 500ms`, `scheduler_interval = 2s`.

Validate the resolved scheduler interval before starting any work. Leader
renewal runs on this cadence, so `leader_ttl >= 3 * scheduler_interval`
is required even when the interval is implicit. Fail with `invalid_argument`
on a conflict; do not silently adjust either setting. The independent job
poll interval does not participate in this check.

### 1.4 Schedule and ScheduleRun

These are the callback rules. The [Enqueue target](#enqueue-occurrences)
shares the calendar and automatic CAS, not the callback execution lease.

Use exactly one positive integral `interval_seconds` or a portable numeric
Cron expression. This is a **subset** of [OCPS 1.2](https://github.com/open-source-cron/ocps/blob/main/specifications/OCPS-1.2.md),
not the full dialect of any scheduler library.

- Up to 4096 ASCII bytes, space-separated `[second] minute hour day month weekday`.
  Five fields imply second 0. Bounds: 0–59, 0–59, 0–23, 1–31, 1–12, 0–6 (Sunday 0).
  Allow surrounding and repeated spaces. Numbers are unsigned decimal.
- A field is `*`, `*/N`, or a nonempty comma-separated list of numbers,
  inclusive ranges `A-B` or stepped ranges `A-B/N`. Require `A <= B`.
  Count steps from the lower bound; N is 1 through the field's cardinality.
  No wildcard in a list, lone-number step (`15/20`), year, names, macros or
  embedded zone. Use `15-59/20 9 * * *` for 09:15, 09:35 and 09:55.
- Only a bare `*` is unrestricted. Reject `*/1` (including `*/01`) in
  **day and weekday** fields rather than guessing the intended frequency.
  When both are restricted match either (OR); otherwise match the restricted
  one. Month always applies. Examples: `0 9 * * 1` on Mondays;
  `30 0 9 * * 1-5` on weekdays at 09:00:30.

Reject unsupported new definitions with `invalid_argument` before writing.
Do not change a stored expression on read or let one unsupported expression
break an inventory or due page. As with unknown zones, reject execution with
`invalid_state_transition`, preserve its occurrence, and allow authorized
revision-guarded repair or retirement. Do not reinterpret it as another dialect.
An impossible date (e.g. February 31 alone) is syntactically valid but has no
next occurrence. IANA timezone defaults to UTC.
Skip nonexistent local times, choose the earlier UTC instant for a repeated
wall time. Intervals are fixed-rate from the scheduled instant, not handler
completion. Coalesce missed ticks into one fire and advance strictly beyond
now. A definition change advances revision and recomputes next_run_at, not
paused/enabled, ownership or history; identical registration is idempotent.

Calendar authority is the [pinned IANA data](timezone/README.md), not the
machine zone, ICU, or the DB session. Resolve ASCII case and listed aliases
to the same name **before** comparing definitions, authorizing, persisting
or checking receipts. This applies to both kinds, including intervals.
Only omission defaults to UTC. Reject unknown names and ambiguous
abbreviations such as CST. A stored, unsupported zone is a row-local
calendar error: never assume UTC, fire it, change its revision or advance
its persisted occurrence. Report it and continue the local due sweep.
This is not permission to skip storage errors or other corrupt state.

An automatic claim compares observed revision and scheduled_for (= observed
next_run_at) against an enabled, unpaused, non-null due schedule. Insert a
unique (schedule_id, scheduled_for) occurrence and advance next_run_at in the
same transaction. A stale CAS cannot occupy the next occurrence. The SDK
computes cron outside the transaction; the store validates the expected
revision, occurrence and proposed next time. A manual Run Now requires an
enabled schedule, may bypass pause, does not move the automatic cursor and
has no scheduled_for. A manual request requires a registered handler.
trigger_source is schedule, manual or event.

Default allow_concurrent=false: reserve running_run_id until the matching
execution finishes or expires; reject reentry with schedule_already_running.
For concurrent schedules use active ScheduleRun rows, not a single pointer.
Each running ScheduleRun owns its own lease (unique run ID, instance and
locked_until); renew while executing. Finish only once while live; late or
repeated finishes must not change summaries or failure counts. Expired runs
become failed with lease_expired and release their own guard, never another
run's. This is one dispatch record per occurrence, not exactly-once execution.
Keep active records separate from bounded finished history. Recovery skips
the missed execution rather than creating another record for the same tick.

Default mode cas. For leader mode the guard binds name, holder and a new
generation per acquisition; compare identity and expiry on renew/release and
on automatic dispatch in the same authority. Never infer leadership from a
cached boolean. Session advisory locks require a dedicated session, loss
notification and dispatch through that session or an independently verified
lease generation. A lost guard stops new dispatch immediately. Leader mode
still uses occurrence CAS; no leader/scheduler takeover via local fallback.
The `scheduler` guard covers the entire storage namespace, not one callback.
All contenders must register the same leader-mode callbacks. Use CAS for
disjoint callback sets: a leader cannot run another host's local handler.

### 1.5 Policies

Defaults: max_attempts 3, exponential base_delay_ms 1000, max_delay_ms 60000,
jitter_ms 250. Explicit enqueue override > registered policy > defaults;
persist the effective budget. Clamp policy backoff (fixed or base times
2^(attempts-1), overflow safe) plus uniform jitter to the maximum. Explicit
RetryAfter overrides both and adds no jitter. Permanent failures skip retries.
Reject invalid negative/out-of-range options. Go's zero-valued retry policy
fields select defaults. This does not extend to an explicit zero execution
timeout, which is invalid. Duplicate job registration is
already_exists, not silent replacement.

RateLimitPolicy is process/runtime-scoped in v1: per-resource concurrency
and minimum start interval. It must not be advertised as a cluster quota.
For cross-process or cross-language throttling, revision 0002 adds an optional
nonempty `concurrency_key` on Jobs (preserved across `submit_run`, `clone` and
`rerun_failed`, independent of `dedup_key`) and durable `resource_limits`
(`resource_key`, optional positive `max_concurrency`, optional nonnegative
`min_interval_ms`, at least one set, plus `next_allowed_at`). Claims must
atomically enforce both caps against the store clock and live `running` rows
(never relying on leaked counters). Also enforce [explicit cooldowns and
bounded progress](#eligibility-and-ordering) beyond the first scan window.
Jobs without `concurrency_key` or with no configured limit have no resource
gate. A missing limit must still be distinguished from a locked row.

### 1.6 Worker registry and handler ergonomics (revision 0002)

Independent workers sharing a durable backend may register presence and
capabilities in `workers` (`worker_id`, `service_name`, `queues_json`,
`job_types_json`, `concurrency`, optional non-sensitive `metadata_json`,
`status` in `online|draining|offline`, `started_at`, `last_heartbeat_at`,
`expires_at`, `updated_at`). A running worker refreshes its registration on
heartbeat (`lease/3`) and marks itself `offline` on graceful shutdown. Reads
project any `online` or `draining` row with `expires_at <= store_now` as
`offline`. Public Ops `GET /api/v1/workers` returns sanitized `WorkerView`
records without raw `metadata_json`; host applications inspect `metadata_json`
directly via backend/SDK reads.

Handlers may update the active attempt `phase` through a fenced heartbeat
helper. A safe label is **1–64 Unicode scalar values**, not UTF-8 bytes or
UTF-16 code units. Reject control characters (Cc), unpaired surrogates and
leading or trailing Unicode White_Space with `invalid_argument` before the
write. Do not trim or normalize; interior spaces are allowed. Apply the same
label rule to the public allowlist, never publishing unreviewed values.
Identical updates may be coalesced independently of lease renewal.
Handlers may signal permanent failure with a custom low-cardinality ASCII machine
code matching `^[a-z][a-z0-9_.-]{0,63}$` (persisted to `last_error_code` and
`attempt.error_code` without scheduling a retry), alongside explicit
`RetryAfter` delays.

### 1.7 Dynamic configuration and hot runtime controls (revision 0003)

Revision 0003 adds two strictly additive tables, `configs`
(`scope_type`, `scope_id`, `namespace`, `config_json`, `revision`,
`updated_by`, `updated_at`) and `config_schemas` (`namespace`, `schema_json`,
`description`, `updated_at`), enabling zero-middleware runtime tuning and
non-sensitive business default configuration across polyglot workers:

- **Exact targets**: use nonblank, control-free scope IDs for reads,
  upserts and deletes, including direct storage calls. Never trim an ID to
  find a different row. SDK defaults for an empty global ID (`default`)
  and an omitted namespace (`runtime`) do not apply to whitespace-only
  values. [Ops](ops.md) still requires an explicit scope type and ID.
- **Layered inheritance**: scopes merge in strict ascending precedence
  `global(scope_id="default") < service(<service_name>) < queue(<queue>) < worker(<worker_id>)`
  using RFC 7396 JSON Merge Patch (nested objects merge recursively, arrays and
  scalars replace, `null` removes an inherited key). Omission inherits; an
  explicit `null` clears the inherited value, unlike `false` or an empty string.
  For example, `draining: null` clears a global `true` for this worker and
  restores its non-draining default. Each write increments
  `revision`; an optional `expected_revision` enforces optimistic CAS
  (`invalid_state_transition` on mismatch). Zero means create only, including
  when independent writers race to create the first revision. A revision is
  local to one stored row; a sum across layers is not a change detector.
- **Built-in `runtime` namespace (ceiling semantics)**: the [shared schema](conformance/runtime-schema.json) controls live worker
  behavior without restarting containers:
  - `global_limit` (int `1..100000`): cluster-wide concurrent running job cap
    enforced atomically at `claim` time across processes and languages (queue
    and global caps both apply; if fewer workers are online than the cap, they
    claim normally — JobLoom never starts or stops containers).
  - `local_limit` (int `1..4096`): per-worker process concurrency ceiling hot-applied
    to new claims while in-flight jobs finish naturally.
  - `draining` (bool): stops new claims on matching workers and reports worker
    status `draining` until cleared; in-flight attempts finish normally.
  - `poll_interval_ms` / `scheduler_interval_ms` (int `1..86400000`): hot-applied
    polling/scheduler intervals (scheduler interval respects `leader_ttl/3`).
- **Schema registration and secret guard (mandatory)**:
  - Dynamic configs MUST NEVER store plaintext secrets, passwords, cookies,
    API keys, bearer tokens, private keys or embedded-credential DSNs. Every
    write recursively inspects object keys and values and rejects suspected
    credentials with `invalid_argument`.
  - The built-in `runtime` schema is enforced automatically and cannot be
    overwritten. Custom business namespaces (`^[a-z][a-z0-9_.-]{0,63}$`) may
    register a JSON Schema subset (`type`, `properties`, `required`, `minimum`,
    `maximum`, `minLength`, `maxLength`, `enum`, `default`, `title`,
    `description`, `additionalProperties`) for write-time validation (sparse
    non-global layers validate supplied fields while global validates required
    fields) and automatic Ops UI form rendering.
- **Hot reload**: PostgreSQL config writes and successful deletes emit a
  transaction-scoped `NOTIFY` on the namespace channel even when the writer
  is not listening. Python listens by default on writable handles; Go,
  Rust and TypeScript opt in. SQLite, Redis and non-listening workers
  check for changes on a bounded heartbeat/reconcile cadence. Check both the
  revision and the effective document: replacing a layer or deleting and
  recreating a row can leave the aggregate revision unchanged.

Cache is opt-in with an explicit, versioned cache_key (or registered key
extractor) and TTL, keyed separately from dedup. Cache hits within TTL skip
the handler but finish the claimed Attempt; never persist a stale worker's
result as a cache entry. Optional observers receive sanitized events after
commit, not in a storage lock. Observer failure cannot change job outcome.

### 1.8 Claim protection and recovery (M8)

#### Eligibility and ordering

All rows in this table must pass. Discovery is only a hint; recheck under
the authority's write guard **before** allocating an Attempt or a slot.
Recheck capacity against earlier selections in the same claim.

| Gate | Required for a new start |
| --- | --- |
| Worker | Local slots available, not draining, accepts the type. A raw administrative claim may omit the type filter, not the storage guards below. |
| Job | In the requested queue, pending or retry_wait, `run_at <= now`, no elapsed `expires_at`. |
| Pause | Neither the queue nor the exact `(queue, job_type)` is paused. No cross-queue wildcard. |
| Run | Standalone, or active nonterminal parent with a free slot. |
| Shared capacity | Both namespace and queue ceilings allow another running Job. |
| Resource | No applicable cap is full and both start-time gates below have opened. |

Pause and resume set the requested scope idempotently, including empty
queues. They do not change other scopes, Worker state, Run control, admission,
priority or retry budgets. Serialize with claim even when no pause row exists.
Claim first: its Attempt can start or finish after the pause response. Pause
first: no new reservation until that scope resumes. Removing a pause is not a
promise of capacity. A failed check never spends a retry.

Keep §1.2 ordering among eligible unlocked candidates. Across repeated calls
on the same handle, queue and accepted types, a stable prefix of N otherwise
eligible Jobs blocked on **one** key A must not hide the first eligible B.
With `limit=1`, reach B within `ceil((N+1)/64)` calls, including inside one
Run with a free slot. This is a progress bound, not a fixed page size.
Limit candidate inspections per call to `min(4096, max(256, 16 * limit))`
including inner Run members; count skipped candidates, not just returned Jobs.
Report due promotion and index lookups separately. Indexed exclusion or a
bounded continuation is fine; never restart forever on the same blocked page,
spin until empty or rely on an unbounded scan. Reconsider the head when the
gate opens; a continuation is not permission to skip a newly eligible head.
Changing arrivals and contended locks have no global fairness guarantee.

The [mixed windows](conformance/claim-windows.json) are also mandatory:
alternating or grouped A/B behind two closed gates must not hide an eligible
C. A seek hint tied only to the first ID does not prove the skipped range.
Reconsider eligibility across the entire gap on resume, including a newly
due Job, a new insertion and a resumed type/Run. Take all needed resource
locks in byte order before any Run or Job; recheck every excluded gate.

#### Pacing and explicit cooldown

Use the store clock and a namespace-wide resource key, not a queue-local
timer. A claim can start at equality with **both** deadlines. Admission,
completion, ordinary retries and skipped claims never move either deadline.

| Operation | Ordinary `next_allowed_at` | Explicit `cooldown_until` |
| --- | --- | --- |
| Successful claim | With positive interval, set to `now + min_interval_ms`; otherwise absent | Unchanged |
| Replace limit, positive interval | Keep any already issued gate; new interval applies at the next start | Unchanged |
| Replace limit, interval omitted or 0 | Clear immediately (replacement, not patch); §1.5 still requires at least one field | Unchanged |
| `cooldown_resource(key, delay)` | Unchanged | Atomically set to `max(previous, now + delay)` and return that instant |
| Delete limit | Remove ordinary state; recreation starts fresh | Reject with `invalid_state_transition` while cooldown is live |

Require a configured key (`not_found` otherwise); a concurrency-only limit
or an explicit zero interval suffices. Delay is an integer 1–86400000 ms.
Invalid keys, delays or timestamp overflow are `invalid_argument` without
mutation. An upstream 429 is a reason for the application to request a
cooldown, **not** an automatic conversion of a Job's `RetryAfter`.

#### Three independent clocks

Persist optional `execution_timeout_ms` (integer 1–86400000) and `expires_at`
(absolute UTC ms) on standalone Jobs and Run items. Omission means no such
bound. New admissions require expiry strictly after both now and effective
run_at; reject an invalid input/batch with `invalid_argument`. An existing
receipt still resolves its original intent. Dedup bumps never replace either
field. Clone and rerun copy both; neither children nor manual retries silently
refresh an elapsed expiry (reject with `invalid_state_transition`). Reject
non-integral durations and out-of-range deadline arithmetic with
`invalid_argument` before reserving any slots.

| Boundary | Storage decision at `now` |
| --- | --- |
| Start expiry | Only start if `now < expires_at` or absent. A running Attempt may still renew and finish. |
| Execution timeout | Each claim computes its own immutable `deadline = attempt.started_at + execution_timeout_ms`, not from the Job's first start. Absence means infinity. |
| Renewable lease | Initially `locked_until = min(now + lease, deadline)`. Only a live owner may renew to `min(max(old, now + lease), deadline)`. |

Apply §1.3 to **every** write, including progress and cache-hit completion.
At `now >= locked_until` even an unrescued owner gets `fencing_mismatch`:
no result, cache fill, budget or counter changes. Signal cooperative
cancellation; neither a timer nor a cancelled future proves a callback or
external effect stopped. A bounded rescue wins once, marks the Attempt
`lost` and records `execution_timeout` if the deadline was the effective
cutoff (including a tie), otherwise `lease_expired`, even on a late sweep.

On an accepted failure or rescue release running slots once. Permanent
failure or exhausted budget wins: Job dead. Otherwise retry normally
(rescue: now) **unless** start expiry has elapsed. In that case cancel
as expired instead; keep the losing Attempt's own cause and status
(`lost` for rescue, `failed` for an acknowledged failure). A retry scheduled
beyond expiry remains subject to expiry, never to an early start.

An [expiry pass](retention.md#expiry-and-maintenance-m8) atomically turns
elapsed pending/retry_wait Jobs into `cancelled` with private reason
`job_expired`, setting finished_at and releasing active dedup without
removing the receipt. No new Attempt, no budget charge. Until settlement
the key remains occupied; dedup cannot revive the Job. Count one cancelled
member, not a dead item; recompute §1.1 even for a paused Run. No new Job or
Attempt status. A competing cancellation, expiry or rescue cannot settle
the same transition twice.

#### Recovery targets

SDK-only lookup by nonempty `(queue, dedup_key)` returns the active Job or
absence. Cancellation requires the observed Job ID and exact fencing token.
Recheck key ownership, ID, token and cancellable state in one write; missing
binding is `not_found`, a changed binding/proof is `invalid_state_transition`.
Never resolve a replacement and cancel it on the caller's behalf.
For dead standalone Jobs use [preview and confirmed replay](ops.md#governance-operations-m8);
the preview is neither an authorization nor a lock.

### 1.9 Declarative dispatch and Run finishes (M9)

See the [capability boundary](sdk.md#dispatch-capabilities-m9),
[Ops grants](ops.md#dispatch-operations-m9) and
[executable inventory](conformance/README.md#m9-dispatch-inventory).
This adds two ways to admit an ordinary Job, not another execution engine.

#### Schedule identity and lifecycle

`id` is the durable identity within a namespace, not the display name.
Keep target kind (`callback` or `enqueue`) independent of election mode
(`cas` or `leader`). Existing schedules are callbacks. Kind is immutable,
even across deletion: use another ID to switch kinds. A live Enqueue
definition stores the calendar, mode and a private Job target. Require
explicit nonblank queue and job_type, validated payload_json (default
`{}`) and optionally dedup_key and concurrency_key. For both Enqueue and
finish targets, limit the supplied JSON text to 16 KiB of UTF-8 before
admission, excluding any generated finish envelope. Validate once at
definition/submission, not by reserializing in another language at fire
time. Use priority 0, max_attempts 3 and run_at = dispatch time. No caller
receipt, run_id, delayed start, expiry, cache or local fallback. No
implicit lookup of the dispatcher's registered Job policies.

Use one conditional write on the Schedule, including the missing-row case.
Use exact integer revisions 1–2147483647. Zero is a create precondition,
never a stored revision. Reject stale state, overflow and kind changes with
`invalid_state_transition` before mutation; never wrap or recycle revisions.

| Action | Required state | Effect |
| --- | --- | --- |
| Declare | Absent, expected_revision = 0 | Create at 1, enabled and unpaused |
| Replace Enqueue | Live, exact positive revision | Full replacement, increment even for equal input, preserve enabled/paused |
| Set Enqueue pause | Live, exact positive revision | Increment only on change; preserve automatic cursor |
| Unregister either kind | Live, exact positive revision | Increment, retain tombstone and history; remove target, next time and due entry |
| Recreate | Exact tombstone revision, same kind | Increment, fresh enabled/unpaused definition, no inherited inputs or cursor |

Creation, replacement and recreation compute a fresh first occurrence
strictly after store time per §1.4. Default name to ID, mode to CAS and
timezone to UTC. Reject an already stale proposal. For Enqueue, compute
the first instant after the later of now and the last automatic occurrence
of this ID, even after history trim or clock regression.
An explicit declaration is **not** an unconditional startup upsert. A
tombstone is not an absent ID. Keep it through cleanup. Removal never
cancels an admitted Job or rewrites a retained execution. For callbacks,
reject unregister while a ScheduleRun is running (`schedule_already_running`);
finish or rescue it first. Keep ordinary callback registration, manual
execution and pause behavior from §1.4 on never-retired IDs. After first
unregister require a matching revision even to rebind a callback; an old
process cannot recreate or overwrite it by replaying startup registration.
Bind local handlers to the observed definition revision, not just the ID.
A stale binding neither claims nor executes a newer definition.

#### Enqueue occurrences

Authorize the exact persisted definition, not a Job supplied at fire time.
A dispatcher may have **zero** business handlers. Automatic dispatch uses
§1.4 calendar, missed-tick coalescing and the same unique
`(schedule_id, scheduled_for)` across all revisions. Under one authority:

1. Recheck kind, enabled, revision, pause, exact due cursor, proposed
   next time strictly after now, and a live matching `scheduler` holder
   and generation for automatic leader mode. A stale occurrence is
   `invalid_state_transition`; a lost leadership proof is `fencing_mismatch`.
2. If there is no active dedup owner, admit one standalone Job. Otherwise
   bind that exact owner only if it is a non-expired standalone Job of the
   intended type. An incompatible owner means `already_exists` without
   consuming the occurrence. Never bump, reschedule or change a hit.
3. Commit the Job decision, a **finished** ScheduleRun, schedule summary
   and (automatic only) last fired scheduled_for and next cursor together.
   No intermediate visible lease or client-side enqueue after CAS.
   Store the definition revision, outcome (`enqueued` or `deduplicated`)
   and exact job_id. The record is `completed` even if the Job later dies.
   Neither completion nor failure
   of that Job changes the dispatch record or schedule failure count.

An Enqueue dispatch occupies only this atomic operation: no running_run_id
after admission, no execution callback or leased dispatch to rescue.
`allow_concurrent` is false for Enqueue; a distinct manual or later
automatic occurrence may enqueue while the earlier Job is running.
Use dedup for coalescing or a resource limit of one to serialize starts.
M8 pause and cooldown affect **claim**, never this admission.

Manual Enqueue requires a live enabled definition, exact revision and a
fresh opaque request_id (32 lowercase hex digits). It may bypass a schedule
pause, needs no leader, has no scheduled_for and never moves the cursor.
Use `srun_` plus the request_id as its ScheduleRun ID. Concurrent or
repeated requests for that same binding return the **same retained**
delivery, not a second Job, even without a dedup key. Recheck authorization
and current revision first. An ID collision with another binding is
`already_exists`; never return another schedule's receipt. A distinct
request is a new intent. Do not accept Enqueue through callback or
event claims.

Validation, authorization, storage conflicts or a failed CAS leave **no**
partial transition. After an ambiguous commit report `outcome_unknown`;
reconcile the original occurrence or manual ID on the same store. Never
blindly repeat, choose a fresh request ID or switch authority. See
[receipt lifetimes](retention.md#dispatch-history-m9).

#### One finish per terminal generation

`submit_run(on_finish=...)` may declare one private standalone target
(queue, job_type, payload_json, optional concurrency_key) and `when`:
a nonempty set of distinct terminal statuses, default all four. Reject
dedup keys, caller receipts, expiry and nested dispatch. Validate and
authorize the complete target at submission; it is immutable for that
Run. It cannot block settlement on a later host callback or an unrelated
active key. Runs without a policy have no finish history or generated Jobs.

For a configured Run start terminal_generation at 0. In the **same**
locked transition as the member, counters and Run, recompute §1.1 once
after all changes to that Run. Only a nonterminal → terminal edge
increments the generation. Seal one immutable summary keyed by
`(run_id, terminal_generation)`. Use exact signed 64-bit ordinals, decimal
strings on JSON boundaries. At maximum reject reopening, never wrap.

| Result of the transition | Summary | Standalone Job |
| --- | --- | --- |
| Any pending, running or retry_wait member remains | None | None |
| All succeeded | `completed` | Only if selected |
| No successes and not cancelled by Run control | `failed` | Only if selected |
| Some successes and some dead/cancelled members | `partial_failed` | Only if selected |
| Whole-Run cancellation | `cancelled` once, not per member | Only if selected |
| Rejected, stale or repeated settlement | No change | None |
| In-place dead member retry | Reopen per §1.1, keep prior summaries | None until the next terminal edge |
| Clone / rerun_failed | Independent child, no inherited policy | None |

Apply this to normal and cache-hit completion, permanent failure, exhausted
retry, timeout/lease rescue, start expiry, Job cancellation (including
conditional cancellation by key) and whole-Run cancellation. A cancelled
member is not a cancelled Run. Publish the summary even on a condition
miss (`skipped`, no job_id). On a match reserve a fresh Job ID and enqueue
immediately with the defaults above. Its
private payload is `{"input": <declared JSON>, "run": <snapshot>}`.
The snapshot contains run_id, terminal_generation, status, total_items,
completed_items, failed_items, cancelled_items and finished_at_ms (UTC
Unix milliseconds); running_items is zero. Never reconstruct an old
summary from a reopened Run. The Job has no run_id membership, consumes
no parent slot, and cannot change the parent's counts or terminal state.
This guarantees admission per selected generation, **not** exactly-once
execution or external effects.

### 1.10 Job step checkpoints (M10)

A step saves **one successful JSON result in one Job**. It does not enqueue
work, acquire a new lease, restore a stack, replay an event log, coordinate
other Jobs or change the six Job states. No step storage access on ordinary
claim, execution, heartbeat or settlement. A result is private business
data, not a log. Never persist credentials. Memory has process lifetime only.

#### Identity and capacity

- The full identity is `(job_id, step_key)` in one storage namespace. Use
  a stable ASCII key such as `extract@v1`. Require a full match of
  `[A-Za-z][A-Za-z0-9_.-]{0,47}@v[1-9][0-9]{0,8}`, case sensitive. No
  implicit version. Change the version when inputs, meaning or output type
  change. Different versions coexist and count independently. An optional
  display label is reviewed separately; it is not an identity or input.
- Use the [portable fixtures](conformance/steps.json). One JSON value,
  including `null`, encoded as UTF-8 without a BOM. Use strings, booleans,
  null, arrays, string-keyed objects with unique names, and decimal integer
  tokens in [−9007199254740991, 9007199254740991]. Store decimals and
  larger integers as strings. Reject malformed Unicode, cycles, unsupported
  values, non-finite numbers and excess depth (root 0, maximum 16,
  counting each array element or object value). Never silently coerce a
  missing result, executable object or unrepresentable number into null.
  All object names are literal data, including names used internally by
  a JSON library. A typed round trip must not turn an object into a scalar.
- Bound by **32 steps**, **4096 bytes per value** and **16384 bytes per
  Job**, inclusive. Count the actual stored JSON text including quotes,
  not decoded characters, envelope escapes, labels or database overhead.
  Validate a new value before committing (`invalid_argument` for invalid
  key, label, codec or single-result size). Exceeding aggregate count or
  bytes is `invalid_state_transition`. No eviction, truncation or partial
  reservation. The callback may already have run before a capacity error.
  This is not a bound on business calls, loop iterations or retry cost.

#### Lookup and commit

1. A handler supplies a lazy function. Bind the **original** Job, Attempt
   and exact token; mutating the handler's Job cannot retarget a step.
   Within one live execution context, overlapping or recursive calls for
   the same full key fail fast with `invalid_state_transition`; release
   that guard on every exit. Do not hold any lock across user work.
2. Load on the original authority. Both load and commit require the exact
   [active proof](#13-attempts-leases-and-fencing), a running Attempt with
   matching Job and token, and store time strictly before the renewable
   deadline **and** any execution deadline. A missing Job is `not_found`;
   otherwise a lost/expired proof is `fencing_mismatch`, even on a hit or
   duplicate commit. Recheck after lock waits and before mutation. SQL
   statements can also wait *during* an insert or reuse update. With the
   owner rows still locked, recheck store time after each such statement
   and roll the transaction back on expiry, before submitting COMMIT.
   Neither operation renews a lease, changes a Job/Attempt or charges a retry.
3. A hit returns a fresh decoding of the committed value without calling
   the function. Missing and the text `null` are distinct. On the first
   successful stored hit by a later Attempt, record its lifetime number
   and the store instant on that same row. This means the store supplied
   the result, not that a response arrived or that processing succeeded.
   Further hits in that Attempt do not change the timestamp. Invalid
   stored bytes or incompatible decoding fail with `invalid_state_transition`,
   never a miss or permission to overwrite.
4. Only a confirmed miss may invoke the function. Propagate its failure;
   no checkpoint for a failed or cancelled call. Check cancellation before
   work and submission, including when queued work actually starts. A
   cancelled or detached call must not start waiting user code. Work
   already running may need cooperative cancellation. The handler's
   usual retry policy still applies to callback failures.
   Commit assigns immutable ordinal `count+1`, bytes, optional label,
   committing lifetime Attempt number and time. Serialize count, byte
   budget and insert with the ownership check. Concurrent commits of the
   same key: first wins; identical bytes and label give idempotent success,
   a different result or label gives `invalid_state_transition`. A hit
   never changes the original label. No implicit compare by JSON equality.
   A definite `invalid_state_transition` **from commit** (full archive
   or conflicting result) cannot be fixed by retrying the same call.
   If propagated out of the handler, settle the still-owned Job as
   `dead` with that code even if retry budget remains. This is a separate
   fenced failure, not a change to the low-level step operation. Do not
   apply this rule to an exception from user code with the same code.
5. Do not retry an uncertain write or call the function again to produce
   its result. Report `outcome_unknown` for a lost commit acknowledgement;
   subsequent invocations first reconcile by loading the same key on the
   original authority. An unavailable adapter is `backend_unavailable`,
   not an empty cache. Do not switch to a Redis fallback generation.
   An external effect **before** commit can happen again after a crash.
   Use downstream idempotency or a business transaction for that window.

Same-Job retries, rescue and in-place dead replay preserve all checkpoints.
New Jobs from cloning, failed-item reruns, a scheduled delivery or a Run
finish never inherit any. [Cleanup](retention.md#step-lifetime-m10)
deletes checkpoints only with the Job. No graph, child job, independent
TTL, public output endpoint or step mutation command.

## 2. Storage and migration boundary

The seven domain tables and schema_migrations in schema/{sqlite,postgres}.sql
are the revision 0001 baseline. Revision 0002 in
schema/{sqlite,postgres}_0002.sql is strictly additive: it adds
`jobloom_jobs.concurrency_key` (with partial running index `idx_jobloom_jobs_conc`),
`jobloom_workers` (`idx_jobloom_workers_exp`) and `jobloom_resource_limits`.
Revision 0003 in schema/{sqlite,postgres}_0003.sql is strictly additive: it adds
`jobloom_configs` (`idx_jobloom_configs_rev`) and `jobloom_config_schemas`.
Revision [0004](schema/README.md) adds `jobloom_queue_pauses`, nullable Job
time bounds, an Attempt cutoff, an independent resource cooldown and bounded
access paths. It clears stale ordinary pacing **only** when the interval is
absent or zero. It does not create another lease table or rewrite tokens.
Revision [0005](schema/README.md) adds Schedule tombstones, dispatch
targets, a due index, delivery receipts and per-generation Run finishes.
Revision 0006 adds `jobloom_job_steps` with a cascading Job foreign key,
one primary key on the full identity and unique per-Job commit ordinals.
Physical names default to jobloom_ + fixed logical suffix. DatabaseNamingConfig accepts only lower ASCII identifiers
matching ^[a-z_][a-z0-9_]*$ for a supplied prefix/schema, empty prefix means
default. SQLite ignores schema. Validate final table/index names at most 63
bytes, use a fixed allowlist of logical names, quote identifiers separately,
qualify PostgreSQL tables and references, and bind every value. Generate
index names from the same prefix (PG index name itself is not qualified).
Use namespace-isolated locks and a validated notification channel, never
interpolate the queue or payload into SQL. Notifications are hints; poll
even if LISTEN drops. Do not log payloads, URLs, credentials or raw DSNs.

Explicit upgrade and opt-in auto_migrate share the same migrations. Lock
per namespace during upgrade, store the lowercase SHA-256 of the unrendered
canonical SQL bytes with version and applied_at, reject unknown revisions,
checksum drift and unversioned preexisting JobLoom tables. Only an empty
namespace or an exact prefix of the ordered ledger with its complete set of
known tables is eligible. A missing or precreated later table must fail.
Apply only the remaining revisions in order, failing on existing objects
(including a same-named index on a host table) rather than silently skipping
DDL and recording a false success. Roll back the entire failed upgrade.
CLI read-only access never upgrades. Future revisions
are ordered, immutable and additive (expand, backfill, then contract only
under a compatible version); do not edit a released revision in place.
Redis keys have a compatible layout revision and must reject unknown writes.
Release tags, storage revision and spec_version "v1" evolve independently.

SQLite 3.37+ (STRICT tables) stores instants as INTEGER Unix milliseconds; PostgreSQL as
TIMESTAMPTZ(3); Redis internal deadlines/scores as Unix milliseconds. Public
date-times use UTC RFC3339 millisecond precision. Compare against the store
clock after locking (PG clock_timestamp(), Redis TIME, SQLite host UTC);
a deterministic test clock is not a production client timestamp. Signed
64-bit fencing tokens use **decimal strings** on the HTTP/JSON boundary;
do not round via JS numbers or Lua tonumber. Business JSON is valid UTF-8
JSON; large application identifiers should be strings. Preserve optional
W3C trace_parent from traceparent on enqueue and consumption, not as an
index, log or metric label.

SQLite: WAL for managed databases; set foreign_keys and bounded busy_timeout
per connection. Short independent writes use BEGIN IMMEDIATE; bounded
backoff for busy, restart the whole transaction on BUSY_SNAPSHOT. Never
commit, roll back or replay a caller-owned enqueue_in_tx transaction.
PostgreSQL: when claiming, lock the applicable `runtime.global_limit`
configuration rows (global before queue) before counting running jobs in
a subsequent statement. The lock must cover the same physical namespace
even when clients use different schema spellings or a search path.
Then follow the [shared lock order](schema/README.md#claim-and-locking):
queue pause → resource limits → Run → Job → Attempt. Recheck eligibility
under lock, skip locked candidates and reserve capacity atomically. Never hold
a transaction during a callback. A transaction's RETURNING order is not a
claim-order guarantee. Do not report an ambiguous commit as a safe failure.

Delete only terminal records, preserving a Run and its members as a group
until its replay/clone window ends. DLQ retention is independent. Cleanup
must be bounded; never detach active jobs or prune live schedule executions.
See [retention and throughput](retention.md) for explicit windows, bounded
maintenance, queue rotation, per-chunk atomicity and cache coalescing.

### Governance cutover

M8 is a **namespace cutover**, not a rolling switch. A pre-M8 consumer
can ignore pauses or acknowledge timed-out work. An open-time version
check does not evict an already connected writer.

1. Inventory all writers (including dispatchers, control, rescue and
   maintenance), stop admission and claims, drain or fence in-flight work
   and stop old processes. Fence old connections at the host. Reconcile
   uncertain writes on their original authority; take a recoverable backup.
2. Upgrade SQL through the normal additive ledger or follow the
   [Redis barrier](redis-model.md#governance-layout-0002-m8). Existing work
   has no timeout, expiry or pause. Preserve IDs, receipts, Attempts and
   tokens. Keep an ordinary gate only for a positive interval. No implicit
   migration by a reader. Use an isolated namespace if versions must coexist.
3. Verify the revision and mixed-language probes before admitting only
   upgraded writers. Reject unsupported layouts with
   `invalid_state_transition`, not a local retry. Never advertise support
   from `spec_version` alone. On failure stop writers; prefer a compatible
   roll-forward. Restore a matched pre-cutover backup only after reconciling
   later writes and side effects. Never edit the ledger, strip the marker
   or run an older consumer against live governed work.

On PostgreSQL serialize applicable global then queue caps, pause scopes
(queue before types), resource gates, Runs, Jobs and Attempts, in that
order. Within each class acquire blocking locks in stable byte order,
independent of claim priority and queue. Alternatively use non-waiting
acquisition and **skip the contested work**, never treat a skipped gate as
absent. Protect absent-row races too. Recheck the store clock and capacity
after locking. A deadlock or ambiguous commit is not a successful empty claim.

### Dispatch cutover (M9)

Dispatch introduced SQL `0005` and [Redis `0003`](redis-model.md#dispatch-layout-0003-m9).
These are historical layouts, not selectable targets of the current SDK.
Use the [offline barrier](#governance-cutover) again. Older schedulers
could treat an Enqueue definition as a callback; older consumers could
settle the last member without its finish. Drain callback executions,
fence **all** writers including existing connections, back up, upgrade
once per namespace and verify before enabling only compatible clients.
Unsupported layouts fail closed; read-only handles never migrate. Keep
existing schedules as callbacks, exact revisions, pause state, cursors,
leader generations and history. No synthetic delivery or historical finish
for earlier work. Reverting a feature flag does not downgrade storage.

In PostgreSQL serialize Schedule changes before the scheduler lease
check and Job admission. Protect first creation and recheck after waits;
never take a Schedule or Leader lock while holding an admitted Job lock.
Retain M8 Run → Job → Attempt ordering for settlement. The finish insert
has no active-key conflict or dependency on any other Run. Roll back the
whole transition on failure; preflight all effects on non-rollback stores.

### Step cutover (M10)

Use SQL `0006` or [Redis `0004`](redis-model.md#step-layout-0004-m10).
There is one runtime layout per backend. Compare the storage contract,
not SDK package versions. Reject incompatible layouts instead of falling
back, dual-writing or negotiating an earlier protocol. Only the explicit
offline upgrader needs to understand earlier layouts.
Drain or fence all consumers, schedulers, cleanup writers and long-lived
connections first, back up, upgrade the namespace and verify compatible
handlers before resuming. This is an offline barrier, not a negotiation
by Job type. Keep existing attempts, deliveries, finishes and proofs;
there are no synthetic step rows. Fresh incompatible clients must refuse
the namespace. Read-only handles never upgrade. For rollback stop all
writers and restore the consistent backup; coordinate external effects
and post-backup admissions separately. Removing a callback or feature
flag is not a storage rollback.

## 3. Backends and fallback

memory is volatile; sqlite is single-host; postgres is multi-instance; redis
is standalone with deployment-dependent durability. Default FailClosed returns
backend_unavailable. FallbackMemory is opt-in best effort: only newly
submitted independent, disposable jobs not yet sent to Redis are eligible.
Never switch an uncertain write, lease, batch, schedule or shared control to
another authority. A Redis handle configured for disposable fallback
rejects step lookup, commit and listing even when connected. Use a
separate fail-closed reader for remote inspection.
[Governed Redis namespaces](redis-model.md#governance-layout-0002-m8)
require FailClosed. Redis recovery routes new work to Redis and drains all
local pending/retry_wait/running work on its original owner. Keep the local
view visible during drain. While serving local fallback health reports
backend_mode=redis_memory_fallback and degraded=true even with no reason.
No cross-instance dedup or durability is promised in this mode. See
redis-model.md for the wire protocol and failure matrix.

## 4. Stable machine error codes

not_found, already_exists, fencing_mismatch, schedule_already_running,
invalid_state_transition, rate_limited, backend_unavailable,
registry_not_configured, invalid_argument, outcome_unknown, unauthorized,
forbidden, internal_error. Errors exposed by Ops contain a safe message and
code, not the original backend error. The HTTP contract is openapi.yaml.
Reads require no handler registry. Mounting a handler does not authorize
control: enable and authorize writes separately; scope replay independently.
The [optional observability profile](observability.md) defines separate,
authenticated metrics and SSE endpoints and opt-in outbound alerts.

## 5. Polyglot API Vocabulary (Mandatory Verb Parity)

All SDKs MUST share the exact same domain verbs, mapped strictly to each language's idiomatic casing and parameter style (Rust builder, Go functional options, Python kwargs + optional decorator sugar, TS options object):

| Operation | Rust (`snake_case`) | Go (`PascalCase`) | Python (`snake_case`) | TypeScript (`camelCase`) |
| --- | --- | --- | --- | --- |
| Register job handler | `register_job` | `RegisterJob` | `register_job` (+ `@app.task`) | `registerJob` |
| Handler checkpoint | `step` | `Step` | `step` | `step` |
| Load / commit (owner only) | `load_step` / `commit_step` | `LoadStep` / `CommitStep` | `load_step` / `commit_step` | `loadStep` / `commitStep` |
| Step timeline (store / Ops) | `list_job_steps` | `ListJobSteps` | `list_job_steps` | `listJobSteps` |
| Register schedule | `register_schedule` | `RegisterSchedule` | `register_schedule` (+ `@app.schedule`) | `registerSchedule` |
| Enqueue / dedup bump | `enqueue` | `Enqueue` | `enqueue` | `enqueue` |
| Atomic standalone batch | `enqueue_batch` | `EnqueueBatch` | `enqueue_batch` | `enqueueBatch` |
| Stream of atomic chunks | `enqueue_chunks` | `EnqueueChunks` | `enqueue_chunks` | `enqueueChunks` |
| Submit batch run | `submit_run` | `SubmitRun` | `submit_run` | `submitRun` |
| Manual schedule run | `trigger_schedule_now` | `TriggerScheduleNow` | `trigger_schedule_now` | `triggerScheduleNow` |
| Rerun failed items | `rerun_failed` | `RerunFailed` | `rerun_failed` | `rerunFailed` |
| Process one batch / loop | `run_once` / `start` | `RunOnce` / `Start` | `run_once` / `start` | `runOnce` / `start` |
| Health snapshot | `health` | `Health` | `health` | `health` |
| Bounded cleanup (store) | `cleanup` | `Cleanup` | `cleanup` | `cleanup` |
| Get local monitor | `monitor` | `Monitor` | `monitor` | `monitor` |
| Collect metrics (monitor) | `metrics` | `Metrics` | `metrics` | `metrics` |
| List workers (store/ops) | `list_workers` | `ListWorkers` | `list_workers` | `listWorkers` |
| Set shared resource limit | `set_resource_limit` | `SetResourceLimit` | `set_resource_limit` | `setResourceLimit` |
| Delete shared resource limit | `delete_resource_limit` | `DeleteResourceLimit` | `delete_resource_limit` | `deleteResourceLimit` |
| List shared resource limits | `list_resource_limits` | `ListResourceLimits` | `list_resource_limits` | `listResourceLimits` |
| Update active phase (handler) | `set_phase` | `SetPhase` | `set_phase` | `setPhase` |
| Upsert dynamic config | `upsert_config` | `UpsertConfig` | `upsert_config` | `upsertConfig` |
| Delete dynamic config | `delete_config` | `DeleteConfig` | `delete_config` | `deleteConfig` |
| List dynamic configs | `list_configs` | `ListConfigs` | `list_configs` | `listConfigs` |
| Resolve effective config | `get_effective_config` | `GetEffectiveConfig` | `get_effective_config` | `getEffectiveConfig` |
| Register config schema | `register_config_schema` | `RegisterConfigSchema` | `register_config_schema` | `registerConfigSchema` |
| List config schemas | `list_config_schemas` | `ListConfigSchemas` | `list_config_schemas` | `listConfigSchemas` |
| Subscribe config changes | `on_config_change` | `OnConfigChange` | `on_config_change` | `onConfigChange` |

Governance capabilities (see [SDK boundaries](sdk.md#governance-capabilities-m8)):

| Operation | Rust | Go | Python | TypeScript |
| --- | --- | --- | --- | --- |
| Queue control | `pause_queue` / `resume_queue` | `PauseQueue` / `ResumeQueue` | `pause_queue` / `resume_queue` | `pauseQueue` / `resumeQueue` |
| Queue-local type control | `pause_job_type` / `resume_job_type` | `PauseJobType` / `ResumeJobType` | `pause_job_type` / `resume_job_type` | `pauseJobType` / `resumeJobType` |
| Paused scopes | `list_queue_pauses` | `ListQueuePauses` | `list_queue_pauses` | `listQueuePauses` |
| Extend cooldown | `cooldown_resource` | `CooldownResource` | `cooldown_resource` | `cooldownResource` |
| Active key lookup | `get_job_by_dedup_key` | `GetJobByDedupKey` | `get_job_by_dedup_key` | `getJobByDedupKey` |
| Conditional key cancel | `cancel_by_dedup_key` | `CancelByDedupKey` | `cancel_by_dedup_key` | `cancelByDedupKey` |
| Dead-letter preview | `preview_dead_jobs` | `PreviewDeadJobs` | `preview_dead_jobs` | `previewDeadJobs` |
| Confirmed replay | `replay_dead_jobs` | `ReplayDeadJobs` | `replay_dead_jobs` | `replayDeadJobs` |
| Bounded expiry pass | `expire_jobs` | `ExpireJobs` | `expire_jobs` | `expireJobs` |

[Dispatch capabilities](#19-declarative-dispatch-and-run-finishes-m9):

| Operation | Rust | Go | Python | TypeScript |
| --- | --- | --- | --- | --- |
| Declare or replace Enqueue | `declare_schedule` | `DeclareSchedule` | `declare_schedule` | `declareSchedule` |
| Conditional pause | `set_schedule_paused` | `SetSchedulePaused` | `set_schedule_paused` | `setSchedulePaused` |
| Unregister | `unregister_schedule` | `UnregisterSchedule` | `unregister_schedule` | `unregisterSchedule` |
| Manual Enqueue | `dispatch_schedule_now` | `DispatchScheduleNow` | `dispatch_schedule_now` | `dispatchScheduleNow` |
| Read definitions | `list_schedule_definitions` | `ListScheduleDefinitions` | `list_schedule_definitions` | `listScheduleDefinitions` |
| Deliveries | `list_schedule_deliveries` | `ListScheduleDeliveries` | `list_schedule_deliveries` | `listScheduleDeliveries` |
| Terminal summaries | `list_run_finishes` | `ListRunFinishes` | `list_run_finishes` | `listRunFinishes` |
| Due discovery (store) | `list_due_schedules` | `ListDueSchedules` | `list_due_schedules` | `listDueSchedules` |
| Atomic dispatch (store) | `dispatch_schedule` | `DispatchSchedule` | `dispatch_schedule` | `dispatchSchedule` |

The names apply to the corresponding capability, not to every custom
adapter. In particular [retention and chunking](retention.md) do not add
mutations to a reader, and [monitoring](observability.md) does not change
the core [Ops operations](openapi.yaml).

## 6. Zero Web-Framework Lock-In

See [SDK embedding and packaging](sdk.md) for the async Worker boundary,
optional storage drivers and native test entry points. A host need not run
the CLI or mount any HTTP route to enqueue or consume work.
The [optional browser console](webui.md) shares one relative-path build
across standalone and embedded hosts.

Core SDK crates/packages MUST NOT depend on any opinionated Web framework:
- **Go**: expose standard library `net/http` (`http.Handler`) — mount directly in stdlib and Chi; use a compatible adapter in other frameworks.
- **Rust**: implement framework-agnostic `OpsService` and standard `http` / `tower::Service` adapter; framework glue (e.g. `axum`) MUST remain a thin, optional feature flag.
- **Python**: expose a standard **ASGI 3.0** callable — works with FastAPI, Starlette, Litestar, Uvicorn with zero framework dependency.
- **TypeScript**: expose a Web-standard Fetch API handler `(req: Request) => Promise<Response>` — works with Hono, Bun, Deno, Next.js, Node 20+.
