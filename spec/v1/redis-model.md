# JobLoom v1 — standalone Redis

[Domain invariants](README.md) apply. [dispatch.lua](redis/dispatch.lua) is
the executable contract; **all SDKs ship the same bytes**. One invocation is
one atomic operation, including multi-index updates. Never replace it with a
sequence of client reads and writes. This implementation targets standalone
Redis 7+; keys are derived inside the script and Redis Cluster is not supported.
This script implements [layout 0004](#step-layout-0004-m10).
Do not deploy it over earlier layouts without the explicit offline barrier below.

## Wire protocol

Load the script and issue `EVALSHA sha 1 prefix operation request_json` (or
`EVAL script 1 prefix operation request_json`). KEYS[1] is the namespace,
default `jobloom`, 1..128 ASCII letters, digits, underscores, dots, colons or
hyphens. ARGV[1] is a case-sensitive operation below; ARGV[2] a UTF-8 JSON
object, including `{}` for no arguments. Return one JSON bulk string:
`{"data":...}` or `{"error":"stable_code"}` (no raw errors). Empty collections
return `[]`, misses in nullable operations return `null`. A claim response
`{"data":[],"again":true}` is a **successful housekeeping-only** round; repeat
the same claim with cancellation/budget checks. Only NOSCRIPT is evidence
that an EVALSHA definitely did not execute; disable blind network retries
for non-idempotent commands.

* Names and flat record shapes mirror [the SQL columns](schema/sqlite.sql),
  including flat Schedule state. Omit optional input fields or send null;
  omitted optional response fields mean null. Empty optional keys normalize to
  absent. Do not send a Go zero time. Send JSON booleans, not 0/1.
* All instants are integral UTC Unix **milliseconds** (0..99999999999999);
  omitted run_at means immediate. The server samples TIME; client-supplied
  now is ignored. Use `time` when planning the next tick against server time.
  Lease durations are positive milliseconds (default 30000).
* **payload_json, result_json, metadata_json and value_json are strings**
  containing prevalidated JSON text. Never pass nested JSON objects here.
  Redis never decodes business JSON: null as data is `"null"`, not null.
  This preserves empty arrays, objects, large integers, and JSON spelling.
  Example: `{"id":"j1","job_type":"fetch","payload_json":"{\"ids\":[1]}"}`.
  **fencing_token, attempt_no, generation are canonical decimal strings**;
  all other numeric fields (including revision) are JSON integers.
* Callers supply fresh globally unique ASCII IDs for standalone Jobs, Runs
  and ScheduleRuns. The script derives child Job IDs from Run ID and ordinal,
  and Attempt IDs from Job ID and lifetime token; treat all as opaque. Do not
  truncate, parse or recycle IDs. Max request size 8 MiB, max 1024 items per
  atomic batch or Run. Larger imports must explicitly choose smaller units.
* In tables below, ? means optional. `page` means limit? (1..201, default 50;
  allow one extra for HTTP pagination), paired before_ms? and before_id?
  selecting strictly older tuples in descending (created_at, id) order, or
  (started_at, id) for histories. The HTTP cursor is decoded by the SDK.

### Jobs and Runs

`input` = job_type, queue? ("default"), priority? (signed int32, default 0),
max_attempts? (1..2147483647, default 3), payload_json? (default "{}"),
run_at?, dedup_key?, concurrency_key?, item_key?, cache_key?, trace_parent?, submission_id?,
execution_timeout_ms?, expires_at?.
`owner` = job_id, attempt_id, fencing_token. No appending to an existing
Run through enqueue. `outcome` = {job, deduplicated, priority_bumped}.

| Operation | Request | data |
|---|---|---|
| time | {} | server Unix ms |
| enqueue | id, input (flat) | outcome; matching receipt wins before active dedup |
| enqueue_batch | items = array of enqueue requests | Job[]; atomic strict insert, reject any duplicate receipt, ID or active key |
| claim | worker_id, queue?, limit? (1..256, default 1), lease_duration_ms?, accepted_job_types? (array, omitted = administrative wildcard; [] = none), attempt_limit? (1..1000, default 20) | [{job,attempt}, ...] in claim order, or housekeeping response |
| heartbeat | owner, lease_duration_ms?, phase? | true |
| complete | owner, result_json? | Job |
| fail_or_retry | owner, error_code?, error_message, retry_at? | Job; absent retry_at = permanent failure |
| rescue_expired_leases | limit? (1..1024, default 256) | rescued Job ID[] across queues; repeat full pages |
| retry_dead_job / cancel_job / get_job | job_id | Job |
| list_jobs | page, queue?, status?, job_type?, run_id? | Job[] |
| list_attempts | job_id, page | Attempt[] including the live one |
| queue_stats | {} | [{queue,pending,running,retry_wait,completed,dead,cancelled}, ...] by queue ASC |
| submit_run | id, task_type, queue?, max_attempts?, run_concurrency? (default 1), metadata_json?, items = nonempty array of {payload_json?, item_key?, dedup_key?, concurrency_key?, priority?, trace_parent?, cache_key?, execution_timeout_ms?, expires_at?} | Run |
| pause_run / resume_run / cancel_run / get_run | run_id | Run |
| clone_run / rerun_failed | id (new), source_run_id, reason? | Run |
| list_runs | page, status? | Run[] |
| cache_get | key | value_json text or null on miss |
| cache_set | key, value_json, expires_at? | true; elapsed expiry removes key |
| upsert_worker | worker_id, service_name? ("default"), queues? or queues_json?, job_types? or job_types_json?, concurrency? (1..4096, default 1), metadata_json?, status? ("online"), ttl_ms? (default 30000) | Worker; preserves started_at on update |
| heartbeat_worker | worker_id, status?, ttl_ms?, queues? or queues_json?, job_types? or job_types_json?, concurrency?, metadata_json? | Worker; not_found if missing |
| deregister_worker | worker_id | boolean; marks existing worker offline with expires_at=now |
| list_workers | status?, queue?, job_type? | Worker[] by worker_id ASC; expired online/draining project as offline |
| upsert_resource_limit | resource_key, max_concurrency? (>=1), min_interval_ms? (>=0) (at least one set) | ResourceLimit; preserves cooldown_until, keeps next_allowed_at only for positive intervals |
| delete_resource_limit | resource_key | boolean |
| get_resource_limit | resource_key | ResourceLimit or null |
| list_resource_limits | {} | ResourceLimit[] by resource_key ASC |
| upsert_config | scope_type (`global`/`service`/`queue`/`worker`), scope_id, namespace? (`"runtime"`), config_json? (`"{}"`), expected_revision?, updated_by? | ConfigEntry; increments revision, `invalid_state_transition` on CAS mismatch |
| delete_config | scope_type, scope_id, namespace? (`"runtime"`) | boolean |
| get_config | scope_type, scope_id, namespace? (`"runtime"`) | ConfigEntry or null |
| list_configs | namespace?, scope_type?, scope_id? | ConfigEntry[] by (namespace, scope_type, scope_id) ASC |
| upsert_config_schema | namespace, schema_json, description? | ConfigSchema |
| get_config_schema | namespace | ConfigSchema or null |
| list_config_schemas | {} | ConfigSchema[] by namespace ASC |

Per-item enqueue or DLQ replay is a sequence of independent operations with
individual results, not an atomic bulk operation. On a duplicate active key
without submission_id only pending/retry_wait priority may rise. Keep hard
retry deadlines. No conflicting receipt, batch, clone or replay can adopt an
existing member or partially succeed.

At the signed int64 maximum (`"9223372036854775807"`), the entire selected
claim fails with `invalid_state_transition` before any acquisition. An
eligible cancellation, whether standalone or part of `cancel_run`, still
succeeds. The token saturates instead of wrapping; the cancelled state,
cleared owner and lost active Attempt fence every late worker write.

### Schedules and leader guards

`execution` = schedule_id, run_id (ScheduleRun ID), instance_id. Validate
cron grammar and IANA zone in the SDK before upsert. The scheduler computes
the proposed next occurrence outside Redis, never inside a polling loop
holding Redis execution. Manual and event triggers never advance the cursor.

| Operation | Request | data |
|---|---|---|
| upsert_schedule | id, name, description?, cron_expr? XOR interval_seconds?, timezone? ("UTC"), mode? ("cas"), allow_concurrent? (false), initial_next_run_at? | Schedule; preserve cursor for identical definition |
| pause_schedule / resume_schedule / get_schedule | schedule_id | Schedule |
| list_schedules | {} | Schedule[] by id ASC |
| claim_schedule_run | execution (new run_id), trigger_source, lease_duration_ms?; automatic requires expected_revision, scheduled_for, next_run_at; leader additionally requires generation of lock "scheduler" held by instance_id | ScheduleRun |
| heartbeat_schedule_run | execution, lease_duration_ms? | true |
| finish_schedule_run | execution, status (completed/failed/skipped), summary?, error_message?, history_limit? (1..1000, default 100) | ScheduleRun |
| rescue_schedule_leases | limit? as job rescue, history_limit? | expired ScheduleRun ID[] |
| list_schedule_runs | schedule_id, page | ScheduleRun[] |
| try_acquire | lock_name, holder_id, ttl_ms | guard {lock_name,holder_id,generation,expires_at} or null if busy |
| renew | lock_name, holder_id, generation, ttl_ms | updated guard or null on loss |
| release | lock_name, holder_id, generation | boolean; false on loss |

Never use a cached leadership flag as proof. Renewal and release compare
holder **and** generation; expiry or release does not reset the generation.
Dispatch for a leader-only schedule validates the live guard and occurrence
in the same script. A stale automatic cursor is invalid_state_transition;
a live non-reentrant execution is schedule_already_running. An incorrect or
expired owner returns fencing_mismatch. Expired ScheduleRuns become failed
with lease_expired and do not create a second occurrence.

### Explicit terminal retention

`cleanup` is a **write** performing one bounded [retention](retention.md)
pass on Redis only, never a fallback, read-only or claim-time operation.
Use a flat request:

| Operation | Request | data |
|---|---|---|
| cleanup | jobs_ms?, dead_ms?, receipts_ms?, schedule_runs_ms?, workers_ms?, limit?, automatic guard fields? | {jobs, runs, schedule_runs, workers} (integer removal counts, Jobs include Run members) |

Each window is an integer number of milliseconds, 0..315360000000.
Zero or omitted means **keep indefinitely** for that class. `limit` is
1..64 (default 16), separately for standalone Jobs, whole Runs, finished
ScheduleRuns and offline Workers. Validate every field before any writes. With all windows
disabled, or only a receipt window, do not create or change any key,
including cursors. Example: `{"jobs_ms":86400000,"limit":2}` might return
`{"data":{"jobs":5,"runs":1,"schedule_runs":0,"workers":0}}` for two standalone Jobs
and a three-member Run. Do not retry an unconfirmed pass automatically.

- Sample Redis TIME once. For Workers use `expires_at <= now - workers_ms`
  when enabled. For finished records an enabled window expires at
  `finished_at <= now - window`; require a finish time. Completed and
  cancelled Jobs use jobs_ms, dead Jobs use dead_ms. A nonempty receipt
  additionally requires receipts_ms. Delete the Job, its Attempts and
  indexes together; compare the stored owner before deleting a receipt
  or dedup entry. Remove an empty queue from the retained counts.
- A terminal Run additionally requires jobs_ms, zero running members,
  exact membership and all members eligible from the **later** of their
  own and the Run's finish. Remove the whole group or none, never its
  independent descendants. Expanding Run candidates inspects at most 1024
  member entries **in total** per call, separate from the standalone Job
  candidate pass. Defer a group that would exceed the remaining budget to the
  next call; skip any individual group larger than 1024 for offline care.
- Delete only terminal ScheduleRuns from retained history. Preserve active
  executions, definitions, summaries, occurrence cursors, locks and leader
  generations. Existing count-based history trimming is independent.

Terminal retention reuses the existing creation-order Job and
Run indexes (at most 64 candidates each), plus at most 64 schedule IDs and
64 finished-history entries **across** those IDs. Private continuation
positions in `prefix:v1/cleanup:cursors` use exclusive lexicographic keys
and a fixed upper bound per sweep, not shifting offsets, global scans or
unbounded hash iteration. Advance past protected and active candidates;
revisit them on later sweeps. Cursors carry no authorization: recheck
eligibility under the current policy inside the deletion script. An empty
or short result does **not** prove there is no more work. Bounds are on
record counts, not execution time: allow for the size of retained rows and
the largest atomic group before enabling maintenance. Schedule further
bounded passes at a host-controlled interval, not a busy loop until empty.

## Keys and costs

All keys are private under `prefix:v1/`; the layout marker is `version`
("0004"). Unknown revisions fail closed. Never initialize over an unversioned
prototype: migrate offline or choose a new namespace. Dynamic composite key
segments are length-delimited. Operate a dedicated namespace, with noeviction,
adequate memory, consistent script permissions, and persistence appropriate
to the workload. Redis Lua isolates commands, **not** rollback after a Redis
runtime error. The script validates domain inputs and batch conflicts before
applying changes. Do not corrupt keys externally or partially grant writes.

* Jobs, Runs, schedules and ScheduleRuns live in hashes keyed by ID; hash
  values are flat storage JSON. Per-queue dedup and submission hashes have
  distinct lifetimes. Lease ZSETs index running Jobs and ScheduleRuns by
  deadline. Attempt records are newest-first lists. Trim only completed
  schedule history; active executions are independently indexed.
* Delayed jobs use run_at scores. Claim promotes at most 512 due entries per
  call before dispatch. If work remains, the housekeeping-only response
  prevents a newly due high-priority job from being skipped. Ready ZSET
  scores are **only** negative signed-int32 priority; members use fixed-width
  run_at then ID, so the full priority range and millisecond order are exact.
  Separate per-type and queue indexes avoid scanning unsupported work.
  Each Run publishes at most one ready head when active and below its cap;
  claim merges eligible streams and can take more than one slot per Run.
* Reverse lexical indexes support filtered cursor queries (Run membership
  bounded by the batch cap), queue counters and catalog reads. For
  `runtime.global_limit` use the running-status index cardinality for the
  whole namespace and the running counter for a single queue. No global
  key scans or queue-wide eligibility scans. Leader leases and caches use
  Redis TTLs. A cached value is valid only while `expires_at > Redis TIME`
  or it has no expiry. At the exact deadline Redis can still return a key
  with `PTTL=0`; compare `PEXPIRETIME` with the sampled clock in the read
  script instead of relying on lazy deletion. A missing or expired value is
  a miss (null), while the JSON text `"null"` is a cache hit. The check is
  read-only, including under EVAL_RO. Queue depth includes delayed items
  in their pending/retry state.
  History limits do **not** expire terminal Job/Run rows or their receipts.
  Capacity planning must include these until explicitly removed by `cleanup`.

## Governance layout 0002 (M8)

Apply the [cutover barrier](README.md#governance-cutover). Never let an
old script silently bypass a new constraint. Use a fresh prefix or explicitly
upgrade a quiescent `0001` namespace. Under exclusive operator control,
validate the marker, preserve records and generation counters, prepare
new indexes in bounded pages and change `version` to `0002` **last**.
Do not admit writers during a partial upgrade. Readers never migrate.
Old scripts reject `0002`; the new governed path rejects old, missing
on populated storage, or unknown markers with `invalid_state_transition`.
An empty namespace may be initialized by its first authorized write.

With old writers fenced and a backup available, call `upgrade_storage`
with `{"from_version":"0001","to_version":"0002","limit":16}`. Each call
inspects at most `limit` entries (1–64, default 16) from **one** of three
existing indexes: dead Jobs, Worker IDs, resource keys. It returns
`{version,done,inspected}`. Keep the authority offline until `done` is true
and the marker reads `0002`. Zero inspected does not mean done. The private
`upgrade` cursor is persisted between pages; never reset it to work around a
failure. If a response is lost, inspect the marker and cursor before
resuming the same fenced upgrade. A confirmed 0002 invocation is a no-op.
Do not run maintenance or the old script during a partial upgrade: the
0001 marker alone cannot fence a legacy client.

The same KEYS/ARGV envelope applies. These operations use [§1.8](README.md#18-claim-protection-and-recovery-m8);
use flat UTC ms fields and string ordinals, including expected tokens.

| Operation | Request | data |
| --- | --- | --- |
| pause_queue / resume_queue | queue, fresh id on pause | {queue, paused} |
| pause_job_type / resume_job_type | queue, job_type, fresh id on pause | {queue, job_type, paused} |
| list_queue_pauses | page, queue? | active pause rows in descending (paused_at, id) order |
| cooldown_resource | resource_key, delay_ms | resulting cooldown_until (Unix ms) |
| get_job_by_dedup_key | queue, dedup_key | active Job or null, SDK only |
| cancel_by_dedup_key | queue, dedup_key, expected_job_id, expected_fencing_token | conditionally cancelled Job, SDK only |
| preview_dead_jobs | page, queue?, job_type?, error_code?, finished_from?, finished_before? | standalone dead rows by (finished_at, id) descending |
| retry_dead_job | job_id, expected_fencing_token? | with a token, require that exact standalone death; omission retains legacy semantics |
| expire_jobs | limit? (1..64, default 16) | number of waiting Jobs cancelled as expired |

- Extend enqueue and Run items with `execution_timeout_ms?` and `expires_at?`.
  Keep the Attempt's `execution_deadline` separate from the renewable lease. Index
  effective `locked_until` in the lease ZSET; compare against sampled TIME
  on every owner write and rescue. Maintain a separate due index for waiting
  Job expiry; pending jobs may expire before promotion, including paused
  Run members. Settle and repair heads, dedup and counts atomically.
- Index pauses by exact scope and by time/ID. Queue and type lookups are
  distinct even when names contain separators. A repeated pause must not
  replace the ID or reset its timestamp. Check both gates inside claim,
  including before taking another member of an already opened Run.
- Store `cooldown_until` independently of `next_allowed_at` in the resource
  row. Check both gates even when the ordinary interval is absent. A
  replacement that disables pacing clears only the ordinary gate. Apply
  the same progress budget to the queue/type merge and inner Run streams;
  do not return `again` repeatedly for an unchanged blocked head.
  A cached prefix in `blocked` is valid only while its gate (or every
  resource in a bounded list of at most 16 keys) remains closed. Older
  single-key hints are readable. Do not publish a partial proof to older
  clients. Recheck before seeking, invalidate on any change to order
  or membership, and never skip an unproven inner stream. If the budget
  ends among interleaved Run heads, keep the first unproven member of each
  skipped Run in the outer stream's `frontier` ZSET. Merge it with the
  unvisited heads in normal priority order next time. Opening the gate
  reconsiders the original heads; the frontier grants no ownership.
- Maintain a standalone dead index over finish time and ID. Apply filters
  before limits. The SDK validates the entire [replay selection](ops.md#governance-operations-m8)
  and paces one guarded `retry_dead_job` invocation per ID. Never sleep
  inside Lua or use a read followed by an unguarded retry. Check the
  original dedup binding before cancelling a Job in the same script.
- Extend `cleanup` with `workers_ms?` and a separate Worker removal count.
  Use a bounded Worker expiry index. An automatic pass carries flat
  `lock_name: "maintenance"`, `holder_id`, `generation` fields; validate its live lease in the
  deletion script. Recheck Worker identity and last heartbeat under that
  guard. Reject manual cleanup without a guard while the term is live.
  The scheduler guard is never a substitute. On heartbeat, encode
  explicit metadata clearing as the JSON **text** `"null"`; a missing
  field is unchanged.

Validate all inputs, owner proofs, counter bounds and affected rows before
the first mutation. Redis does not roll back a failed script. A lost write
reply is `outcome_unknown`; reconcile before acting again. Use FailClosed
on **all** clients of a governed namespace. Do not admit governed work to a
fallback queue, even before send: a local worker cannot observe a remote
pause. Keep disposable fallback traffic on a separate authority.

## Dispatch layout 0003 (M9)

Apply the [namespace
barrier](README.md#dispatch-cutover-m9). Upgrade 0002 offline
through the explicit paged operation (limit 1–64, default 16). Keep the
marker at 0002 until the last verified page. Fence all old clients even
between pages. Reject normal operations on an incomplete upgrade.
Preserve older version checks; a 0001 prefix must complete its 0002
upgrade first. Retain existing Schedule IDs, revisions, cursor, history,
leases and Runs without adding retroactive effects.

Use `upgrade_storage` with `{"from_version":"0001","to_version":"0003","limit":16}`
to advance a 0001 or 0002 namespace one page at a time. At the intermediate
0002 boundary `done` is **false**. An explicit 0002 → 0003 upgrade also works.
Stop only when `done` is true and `version` is 0003. A 0003 retry is a no-op.
Old scripts must stay fenced while the marker is still readable by them.

Use the [private field encoding](schema/README.md#private-input-also-used-by-redis).
Private Schedule rows add target_kind, target (live Enqueue only), deleted,
retired_once and optional last_scheduled_for. Only get_schedule and exact
definition lookup can read tombstones. Private Run rows may include on_finish
and terminal_generation. Map raw records to public DTOs by allowlist.

Use the v1 envelope, same clock and existing leader proof. Do not fetch
or execute a second script to admit the related Job. In particular, no
local Memory substitution even when the producer marks work disposable.

| Operation | Inputs beyond the existing fields | Result |
| --- | --- | --- |
| upsert_schedule | callback only; expected_revision required after retirement | Callback state |
| declare_schedule | calendar, mode, id, name, expected_revision, initial_next_run_at, private target | Enqueue state |
| set_schedule_paused / unregister_schedule | schedule_id, expected_revision; paused boolean for the former | Changed definition or tombstone |
| list_schedule_definitions | optional schedule_id for exact lookup including a tombstone | Public-safe current definitions |
| list_due_schedules | cutoff, limit, optional paired after_ms and after_id | Bounded private definition page |
| dispatch_schedule | schedule_id, instance_id, expected_revision, new job_id, trigger_source; automatic run_id, scheduled_for, next_run_at and leader generation if applicable; manual request_id instead | Finished delivery and Job association |
| list_schedule_deliveries | schedule_id, page | Enqueue history with current Job status when retained |
| submit_run | optional on_finish with when and private target | Run, no upfront finish Job |
| list_run_finishes | run_id | Summary array, newest first, at most 16; SDK sets truncated if newest generation > 16 |

- Store due entries in one ordered index. For example, use a score-zero
  ZSET with a fixed-width 14-digit Unix ms prefix followed by the raw
  Schedule ID. Seek by exclusive full tuple and inclusive time cutoff
  (exclusive next millisecond, or unbounded upper end at maximum).
  Reindex on registration, both pause paths, resumption, replacement,
  cursor advance, retirement and recreation. Page the existing Schedule
  ID index during upgrade, not a global scan. Keep tombstones outside
  the active inventory.
- Recheck all proofs **before** mutation. The manual request binds its
  ScheduleRun ID; an existing matching retained receipt wins before
  generating a Job. Record a dedup hit without modifying the Job.
  Use a delivery index ordered by start time and ID, removing its entries
  with the existing finished history. Never discard tombstones with it.
- Preflight the entire settlement including every affected Run, finish
  target, counter and generated ID **before** the first write. Lua errors
  do not roll back. Derive a distinct opaque finish Job ID from the Run
  ID and new generation in a reserved namespace. Preserve the prevalidated
  payload_json text; construct the private envelope without decoding the
  business input. Use canonical decimal strings for terminal_generation,
  just as for fencing tokens. Order by exact generation (not a float).
  Never admit a finish by replaying a completed operation after reply loss.

## Step layout 0004 (M10)

The new writer uses `upgrade_storage` with `to_version:"0004"` and
`from_version` 0001, 0002 or 0003. Retain the previous migration pages;
an intermediate version is not completion. From 0003 only the barrier
changes. Advance once, never backfill Jobs. Final 0004 retry is a no-op.
Readers and ordinary writers reject older or unknown layouts, including
an old script used against a new prefix. Drain existing clients first.

Each Job can have a single hash `prefix:v1/steps:<job_id>`, fields keyed
by the versioned ASCII name. Store each private value as a JSON string
inside the record, not a decoded Lua number/object. Use the common
[limits and error semantics](README.md#110-job-step-checkpoints-m10).
Validate including ownership, execution deadline, identity, counters
and capacity before mutation. Use the existing exact decimal ordinals.
No independent TTL. Delete with Job cleanup (including Run members).

| Operation | Request | Data |
| --- | --- | --- |
| `load_step` | job_id, attempt_id, fencing_token, step_key | missing: JSON null; hit: original JSON **string**, including `"null"` for a saved null; update latest reuse on a later attempt |
| `commit_step` | same proof and key, result_json string, label? | true on success, including an identical commit |
| `list_job_steps` | job_id | JSON null for absent Job, otherwise array in commit order (including empty array); no result_json or key |

Use [wire view](ops.md#step-timeline-m10) field names for list entries,
but use Unix ms for times, exact strings for attempt numbers, and omit
or encode null for absent optionals. Public label filtering is still
mandatory at the Ops projection. The SDK validates the entire portable
JSON codec before the trusted script; the script also checks byte bounds
and decodability and never re-encodes user results. At most 32 records
are read to check cumulative capacity or list one Job.

## Fallback is a local availability trade-off

| Situation | Required action |
|---|---|
| Default FailClosed; unavailable before send | backend_unavailable, never execute locally |
| EVAL may have reached Redis; response lost | outcome_unknown, no automatic replay on either authority; reconcile submission_id against Redis |
| Explicit FallbackMemory after a failed connection/probe | Only new, disposable standalone jobs not sent to Redis and **without** submission_id may enter process-local Memory |
| Remote work, shared Runs/DLQ, schedules, leadership, cache | Stay pinned to Redis. Stop distributed scheduling on loss. Never mirror these writes to Memory. |
| Redis reachable again | New submissions go to Redis. Drain **all** local pending, delayed, retry_wait and running work in the same Memory instance. Never copy or reassign it. |

A submission_id can reference a previous Redis write, even on a new process.
Reject receipt-bearing admissions offline with backend_unavailable rather
than inventing a second local receipt. Retry timing and cache access also
follow the original lease; local tasks cannot access the shared Redis cache.

Pin each job and lease to its origin (authority, process instance and local
generation) through heartbeat, retry, cancellation and completion; routing
cannot depend on whichever backend answered the last probe. Keep one local
delegate across disconnect/reconnect flaps. Restrict fallback claims to its
own jobs; expose the local view and retained local history, without guessing
that an unavailable remote job is missing. Report redis_memory_fallback
and degraded=true while serving local work, including drain; do not infer
degradation from presence of an error string. Redact connection details.

**Health is not a dispatch switch.** Once the original Redis authority is
reachable again, its scheduler, manual executions and schedule-lease recovery
can resume even while local work is draining. A delayed local job must not
hold distributed scheduling offline. Never dispatch from the local delegate;
a successful probe is only a routing hint, not proof of ownership. Recheck
the occurrence CAS and any leader generation on Redis itself.

A process crash can lose local work. Separate processes, Redis and Memory do
not share dedup or fencing; a submission receipt cannot bridge authorities.
Use FailClosed plus a durable caller-side outbox when loss is unacceptable.
Never expose a Redis or local raw storage row directly through HTTP.
