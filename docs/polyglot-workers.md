# Polyglot Workers, Discovery and Shared Limits (revisions 0002–0006)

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
  `min_interval_ms` against the store clock (`next_allowed_at`). An empty
  claim is not proof of an empty queue. With one stable blocked key ahead
  of B, a single-slot claimant reaches B in at most `ceil((N+1)/64)` calls
  on the same handle, queue and type filter. This includes members of a
  Run with a free slot, not arbitrary workloads under continuous contention.
- On upstream 429, request `cooldown_resource(key, delay_ms)` explicitly.
  Configure the resource first. The shared deadline only moves later;
  a Job's `RetryAfter` does not set it. Replacing the policy with a positive
  interval keeps the previous start gate; omitting the interval or setting
  it to zero clears that gate immediately, **not** a live cooldown. Deleting
  a resource during a live cooldown is rejected.
- PostgreSQL claims lock applicable global and queue caps first, then
  `queue pause → resource limits → Run → Job → Attempt` in the
  [same physical lock order](../spec/v1/schema/README.md#claim-and-locking).
  Completion, cancellation and expired lease rescue release slots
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

PostgreSQL enqueue, cancellation and config changes notify listeners on
commit, including from polling-only writers. Python listens by default on
writable handles; opt in with Go `EnableListenNotify`, Rust
`enable_listen_notify` or TypeScript `listen: true`. Compatible handles
in the same runtime share a dedicated listener for the physical namespace
and connection identity. Use session-affine connections or turn LISTEN off.
Keep polling: a hint is not an acknowledgment that every worker has
applied a change. The default fallback poll is 2 s with LISTEN, 1 s without.

For different sets of local schedule callbacks in one namespace, use the
default CAS mode. The single `scheduler` lease does not route work: only
use leader mode when every contender can run every leader-mode callback.
Custom adapters must support [indexed due pages](../spec/v1/sdk.md#bounded-due-discovery)
even for callback-only scheduling. Registration fails before saving a
callback if this capability is missing. There is no full-list fallback.
Ordinary Workers and Ops readers do not need this capability.

The scheduler also renews leadership. At startup, `leader_ttl` must cover
at least three scheduler intervals. The default TTL (15 s) supports both
the 1 s memory interval and the 2 s durable-store interval. If you set
a 3 s TTL, either explicitly set the scheduler interval to 1 s or raise
the TTL to at least 6 s. Changing the job poll interval cannot fix this.
A hot interval above a worker's TTL / 3 leaves it using its validated
startup interval.

## 5. Upgrading the shared store

This checkout implements M10. Check the actual storage contract of each
SDK and CLI. Neither a package version nor the protocol label `v1` proves
compatibility. Normal operations do not negotiate older layouts.
Use one **offline cutover per namespace**:

1. Stop producers, schedule dispatch, new claims, controllers and background
   maintenance. Drain active handlers and reconcile ambiguous replies on the
   original authority. Stop or fence **all** old processes and connections,
   including standby replicas. A new connection rejects an unsupported
   revision; an already open old SQL writer is not automatically evicted.
   Snapshot the database and exercise restore before changing the ledger.
2. For SQLite/PostgreSQL, run the matching CLI's `jobloom db upgrade` with
   the correct prefix/schema or one authorized auto-migrating writer. Check
   the full ledger through `0006`; older checksums stay unchanged. Allow
   time, locks and space for index builds. A read-only handle cannot
   initialize or migrate.
3. For a Redis `0001`, `0002` or `0003` prefix, choose **one** operator below.
   Pass a page size (1–64), not a source or target version. Keep clients
   stopped until completion and verify marker `0004`. The script advances
   `0001` via `0002`; an existing `0003` only needs the final marker.
   A zero count is not completion. If a reply is lost, reconcile the original
   marker and cursor before continuing the [offline upgrade](../spec/v1/redis-model.md#step-layout-0004-m10).
   Do not reset the cursor or edit the version. For a fresh prefix initialize
   with a controlled write. Use FailClosed for every governed client; isolate
   disposable fallback traffic on a different prefix.
4. Check retained IDs, receipts, Attempt history, callback cursors, revisions
   and pause state. No steps are backfilled for existing Jobs. Earlier
   Runs have no synthetic finish history. In a disposable rehearsal
   confirm a fresh legacy writer rejects the upgrade. Bring back only matched
   clients, verify a paused queue does not consume a retry and that an
   independent queue progresses, then resume admission and dispatch.

| Operator | One Redis page | Completion |
| --- | --- | --- |
| Go | `redis.UpgradeStorage(ctx, cfg, 16)` | `Done`, `Version == "0004"` |
| Rust | `RedisBackend::upgrade_storage(&cfg, 16).await?` | `done`, `version == "0004"` |
| Python | `await RedisBackend.upgrade_storage(url, key_prefix=prefix, limit=16)` | `True` |
| TypeScript | `await RedisBackend.upgradeStorage(options, 16)` | `done`, `version === '0004'` |

**Rollback:** stop writes again. Prefer fixing forward on the same revision.
For a downgrade restore the matched pre-cutover backup and clients together,
after accounting for later submissions, execution receipts and external
effects. Never truncate the ledger, remove a Redis marker, or point an old
consumer at new work. A separate prefix allows coexistence but moves no data.

## 6. Operating governed queues

- A queue pause and a queue-local type pause are independent. Resume only
  the intended scope. Neither operation changes Worker draining, Run state,
  shared limits, admission or in-flight attempts. Inspect all pause pages,
  then check Worker capabilities and available slots before diagnosing lag.
- `execution_timeout_ms` limits **each Attempt**, starting at reservation.
  `expires_at` is the exclusive cutoff for **new starts**. A waiting expired
  Job cannot start, but its dedup key is released only on settlement. Run
  bounded expiry passes even when every queue is paused. Cancellation is
  cooperative and cannot undo an external write.
- [Replay](../spec/v1/ops.md#governance-operations-m8) only confirmed
  standalone deaths. Keep the original decimal tokens, never rerun the
  filter. A changed death or a reassigned key is a per-item conflict.
  Verify uncertain acknowledgments at the original service. Inspect Run
  failures separately. Don't expose a raw dedup key in requests or logs.
- Automatic deletion is off by default. Use a separate `maintenance`
  term and a positive per-class retention window. Start with a small bounded
  pass, monitor backlog, and increase cadence only after measuring load.
  Manual cleanup without a guard requires that no maintenance term is live.
  Worker expiry is not Job ownership loss. Read-only hosts run no sweeper.
- For PostgreSQL monitor dead tuples, last autovacuum/analyze and long
  transactions, especially on Jobs, Attempts and Workers. Tune per-table
  thresholds against observed update volume and available I/O, not queue
  depth alone. See the [operator checklist](best-practices.md#6-启用队列治理与回滚).

## 7. From a local callback to Enqueue

Suppose the existing callback `articles.scan.local` enqueues a `scan` Job in
`bulk` every minute. The new [Go scheduler](../go/README.md#declarative-delivery-and-run-finishes-checkout)
can admit the Job directly as `articles.scan`, with no local Worker or HTTP
call. Use the same **upgraded** namespace on the Python Worker:

```python
from jobloom import JobLoom, QueuePolicy


async def consume_one(store, scan_page):
    app = JobLoom(store, queue_policy=QueuePolicy("weighted", ["bulk", "reports"], [3, 1]))

    @app.task("scan")
    async def scan(job):
        return await scan_page(job.payload_json["page"])

    @app.task("summarize")
    async def summarize(job):
        summary = job.payload_json["run"]
        return {"batch": summary["run_id"], "generation": summary["terminal_generation"]}

    return await app.run_once()
```

This is a one-shot example. A zero count means no eligible work in this
pass. Run a managed Worker for continuous consumption. The optional
`summarize` Job is produced only by a batch configured with a matching
`on_finish`, not by the schedule itself. See the [runnable example](../python/examples/dispatch.py).

1. **Keep the old ID.** Existing schedules remain callbacks. Never reuse
   that ID for Enqueue, even after retirement. Pause automatic execution,
   disable manual triggers and let the old callback finish. Account for
   any Jobs it already admitted. Do not run both schedules for one source.
2. **Create once.** Check the exact new ID. For an absent ID use
   `expected_revision=0`; for a retired Enqueue use its actual tombstone
   revision and a fresh full input. An existing live definition is not a
   startup upsert. Authorize the exact action, namespace, calendar and
   target. Neither a Worker registration nor `ops:control` grants dispatch.
3. **Verify before expanding.** Check the original service's delivery ID,
   occurrence, revision, dedup result and Job attempts. A committed
   delivery can point to a dead Job. A manual intent has one request ID
   and does not advance the automatic cursor. If the reply is lost,
   reconcile `srun_<request_id>` there; an absent or pruned page is not
   evidence that the write failed.
4. **Switch back without downgrading.** Pause or retire the new revision,
   stop manual intents, reconcile outstanding work, and only then resume
   the old callback on the compatible SDK. Retirement does not cancel
   existing Jobs. To change the storage version itself, follow the
   [backup and restore procedure](#5-upgrading-the-shared-store).

An in-place dead retry can reopen a failed Run. Key any downstream finish
effect by the source Run ID **and** the decimal terminal generation. A
condition miss records `skipped`; cloning or rerunning failed items creates
a different Run without inheriting the finish policy. These are independent
Jobs, not graph dependencies.

With eligible backlogs, `weighted` above starts three `bulk` turns then one
`reports` turn. `round_robin` starts one turn per queue. `strict` always
tries the first queue first and can starve later queues. The ratios are
local to one runtime, not global throughput guarantees. A blocked queue
is skipped; an infrastructure error stops the sweep. Every probe still
uses ordinary claim and slot checks.

## 8. Resume a Job with steps

Suppose parsing an immutable article costs much more than storing a short
summary. A Go handler commits `parse@v1`, then dies before updating the
index. When a Python worker rescues **that Job**, its handler starts at
the top. It asks for `parse@v1`, decodes the saved summary without calling
its parser, then runs `save@v1`. This is not a continuation or a dependency
between Jobs. Both handlers must agree on the inputs and the JSON format.

| Handler | Lazy call (follow the link for a complete example) |
| --- | --- |
| [Go](../go/README.md#reuse-completed-steps-checkout) | `jl.Step(ctx, "parse@v1", parse)` |
| [Rust](../rust/README.md#reuse-a-step-on-retry) | `ctx.step("parse@v1", parse).await` |
| [Python](../python/README.md#reuse-work-after-a-retry) | `await current_context().step("parse@v1", parse)` |
| [TypeScript](../ts/README.md#checkpoint-one-job-across-attempts) | `await context.step('parse@v1', parse)` |

1. **Choose a stable key.** Pass a function, not work already in progress.
   Bump to `parse@v2` when the input, meaning or result type changes.
   Both versions use capacity. A stored `null` is a hit; an incompatible
   value is an error, never permission to overwrite it.
2. **Keep results small.** Use [portable JSON](../spec/v1/README.md#110-job-step-checkpoints-m10):
   depth ≤16, no credentials, strings for decimals and integers outside
   ±9007199254740991. Store at most 32 results, 4096 UTF-8 bytes each and
   16384 total, including JSON quotes. Keep large objects elsewhere. An
   overflow can be detected after work runs; no older result is evicted.
   Propagating a confirmed commit refusal (capacity or conflict) fails
   the Job permanently. A failed lookup or uncertain write does not
   settle the Job. In Rust, propagate with `?` from a handler returning
   `jobloom::Result<ExecutionResult>` instead of retrying every error.
3. **Protect effects separately.** The worker checks ownership on both
   lookup and commit, not during the external call. A crash after an
   index update but before commit can repeat that update. Use a stable
   downstream idempotency key, e.g. the article revision and operation.
   After `outcome_unknown` let a valid attempt look up the key on the same
   authority; don't blindly repeat the effect or write. An expired owner
   cannot publish a late result. Redis local-fallback handles reject steps
   even while online. Memory does not survive a process exit.
4. **Check the timeline** with `jobloom job steps "$JOB_ID" --json` or
   [read-only Ops](../spec/v1/ops.md#step-timeline-m10). Attempt numbers
   are decimal strings. The latest reuse means the store served a result,
   not that the consumer finished. No step key or result is public.
   `present:false` means the Job is missing, not that an existing Job
   executed without checkpoints.

Ordinary Jobs do no checkpoint I/O. A first success costs a fenced load
and commit; a later hit can update reuse metadata. Use this only when
avoiding repeated work justifies those calls. In-place retries preserve
the archive, clones and failed-item reruns start empty, and [retention](../spec/v1/retention.md#step-lifetime-m10)
deletes the archive with the Job, not on an independent timer.
