# Step storage, revision 0006

Apply the [offline barrier](../README.md#2-storage-and-migration-boundary).
Add only `job_steps` to the table allowlist. No backfill or second
retention clock. Keep the original JSON text (not JSONB), validated by
the SDK against the [step codec](../README.md#110-job-step-checkpoints-m10).
The two Job-first indexes support point lookup, ordered metadata and
bounded deletion through the foreign key. No reference to an Attempt
row: the attempt history can rotate before the Job is removed.

Use a short write transaction per lookup or commit. In PostgreSQL take
the Job row lock first, **then** read the matching running Attempt and
steps in fresh READ COMMITTED statements. SQLite uses BEGIN IMMEDIATE.
Validate both proofs and sample live store time after waits and before
writing. Never use PostgreSQL transaction start time. On a later hit
change only the latest reuse pair. For a new key, check count and sum of
`size_bytes` under that same lock and insert at count + 1. Never hold
the transaction across application code or retry a lost acknowledgment.
Read the Ops timeline in one snapshot (Job LEFT JOIN metadata, ordered
by ordinal), without selecting `result_json` or `step_key`.

# Dispatch storage, revision 0005

Apply [the offline barrier](../README.md#dispatch-cutover-m9) and
the usual ledger rules. Add `run_finishes` to the table allowlist, and
`schedules_seek` and `deliveries` to the index allowlist. Existing schedules
are callbacks. Never synthesize past deliveries or finishes.

### Private input (also used by Redis)

Store `schedules.target_json` and `runs.on_finish_json` as TEXT containing
one UTF-8 JSON object with the following **snake_case** keys. In Lua requests
use the object itself as `target` or `on_finish`, not another encoded string.

```json
{"queue":"bulk","job_type":"fetch","payload_json":"{\"item\":1}","concurrency_key":"shared"}
```

Require queue and job_type. Always persist payload_json as the original
validated JSON **string** (default `"{}"`, at most 16384 bytes). Omit absent
keys. Both forms allow an optional concurrency_key. Only schedules allow
dedup_key. Only finishes allow `when`, a nonempty array of distinct terminal
status strings (absent means all four). No other fields. Never expose this
object via a list, read, receipt, audit or error. Preserve the nested text
when building the [finish envelope](../README.md#one-finish-per-terminal-generation).

### Atomic operations

Keep the locking rules below. PostgreSQL serializes each Schedule mutation
on its row (for create, use a conditional insert and check the result).
Take the Schedule before checking the live scheduler term under lock and
before reserving the independent Job. Recheck revision, time, kind, enabled,
pause and occurrence under lock. On active-key conflict lock and validate the
owner, not just its key. A manual receipt is a retained ScheduleRun with
the deterministic request ID and exact binding. Commit admission, completed
ScheduleRun, summary and automatic high-water mark together. Keep the mark
and kind through retirement; clear the private input and due cursor. Retain
the existing calendar columns for the row constraints, never project them
on a tombstone or reuse them as new inputs.

For indexed discovery, filter on `enabled IS TRUE AND paused IS FALSE AND NOT deleted
AND next_run_at IS NOT NULL` before the cutoff and exclusive tuple seek.
Match the partial-index expression literally. Rewriting the booleans to
`enabled AND NOT paused` can make PostgreSQL choose the legacy time-only
index and sort a whole group of ties before applying the limit. It can
also prevent SQLite from recognizing the new partial index.
Order by next_run_at then bytewise ID (`id COLLATE "C"` on PostgreSQL, also
in the seek), LIMIT 1–64. Do not use a nullable cursor OR on the first page.
For deliveries use the existing history retention and the partial index
predicate `delivery_outcome IS NOT NULL`.

For member settlement take Run → Jobs → Attempts in stable order. Under the
Run lock, derive one final state after **all** member changes. On a configured
terminal edge increment terminal_generation once, insert the immutable
summary (NULL job_id means skipped) and, if selected, admit the standalone
Job before commit. Prune generations ≤ current − 16. A failed admission
aborts the entire write. Reopening retains the generation and summaries.
Deleting the source cascades to its summaries only. Neither receipt has a
foreign key to its independent Job: left join the current status, returning
null after cleanup. See [retention](../retention.md#dispatch-history-m9).

# Governance storage, revision 0004

Follow the [cutover and ledger rules](../README.md#governance-cutover).
The fourth migration pair adds `queue_pauses` to the fixed table
allowlist. Derive all eight index names from the same prefix.
Apply the statements, including the pacing repair, **inside** the ledger
transaction. As for 0001–0003, remove ` IF NOT EXISTS ` from rendered DDL:
a pre-existing object must abort the upgrade, not be adopted.

* A NULL pause type means the entire queue. A non-NULL type is an additional
  restriction. On conflict keep the existing ID and instant. Use the two
  unique indexes for point checks and the recent/queue indexes for pages.
* Store the immutable hard cutoff on the **Attempt**. The Job lease and
  existing rescue index use the earlier of that cutoff and the renewable
  deadline. Start expiry has a different due index; use waiting states and
  `expires_at <= now`, ordered by expiry and ID. It never ends an Attempt.
* Keep the active-dedup partial unique index. Include its active predicate
  in lookups; cancel under lock only for the original key, ID and token.
  The dead index is for standalone Jobs only. Filter before limiting.
* Keep the Worker status index for presence; use the cross-status expiry
  index for bounded deletion. Lock the independent `maintenance` row in
  `leader_leases` and recheck holder, generation and time. Lock each Worker
  and compare the observed registration, heartbeat and expiry, not just ID.

## Claim and locking

Use the ordinary claim index for the priority stream. The additional
`jobs_key_claim` index permits seeking past an entire blocked key without
loading its Jobs. For example, seek the next nonempty key with
`concurrency_key > :key ORDER BY concurrency_key LIMIT 1` (same queue
and waiting predicate), and consider the NULL stream separately. Seek
within a key by priority, run_at and ID. Merge eligible heads in **claim**
order, not key order. Bound both stream discovery and inspections; never
choose a lower priority because an unexamined stream might be blocked.
Recheck skipped gates on every call. See the [budget](../README.md#eligibility-and-ordering).
Use byte order (`COLLATE "C"` on PostgreSQL) for keys and tie breakers.

SQLite: use a short `BEGIN IMMEDIATE` for each independent write, not a
deferred read followed by a lock upgrade. PostgreSQL: READ COMMITTED,
global then queue cap, pause, resources, Runs, Jobs, Attempts. Use one
transaction-scoped advisory lock per queue for **both** pause scopes,
shared for claim and exclusive for pause/resume. A row lock alone cannot
serialize the first pause. Use the same convention for absent resource
and maintenance rows (exclusive for changes). Use the lock key
`hashtextextended(value, to_regclass(quoted_table)::oid::bigint)`.
The physical table OID resolves schema aliases; bind the value and rendered
name as parameters. Always resolve the actual prefix and schema.

| Scope, in blocking order | Value | Logical table |
| --- | --- | --- |
| Runtime caps, global then queue | `global:default`, then `queue:<name>` | `configs` |
| Both pause scopes | queue name | `queue_pauses` |
| Resources | each distinct resource key | `resource_limits` |
| Independent maintenance path, before cleanup | `maintenance` | `leader_leases` |

Discover candidates without owning them. Take **all** needed resource
advisory locks in UTF-8 byte order, then the resource rows in that order,
before any Run or Job lock, regardless of the order discovered. Count
running Jobs in a new statement under READ COMMITTED, not in the same
snapshot that waited for the lock. Lock rows in stable order within each class, or skip
contended work without waiting. Never treat a skipped row as absent.
Re-read gates, counts and store time in subsequent statements under the
locks. Include earlier reservations in the same batch. Do not hold a
transaction during a callback or replay an uncertain commit.

Run `python3 scripts/check-schema.py` for SQLite. Add live two-connection
protocol probes with
`scripts/test-services.sh python3 scripts/check-schema.py --postgres`
(requires psycopg 3). These are storage probes, not SDK conformance.
