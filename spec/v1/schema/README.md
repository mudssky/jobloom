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
