# Opt-in retention and throughput policies

Automatic **deletion** is off by default; recovery of expired work is not
deletion. Neither weakens [ownership, atomic admission or priority](README.md).
Read-only access never starts maintenance. An explicit cleanup can operate
without a guard only when there is no active maintainer.
See [expiry and maintenance](#expiry-and-maintenance-m8).

## Bounded terminal cleanup

An explicit store operation performs one pass. The host can run it on a
cancellable interval or as a registered maintenance callback. Do not put a
full sweep on the claim path. Use only the selected namespace. Policies use
integral milliseconds (1 through 315360000000, inclusive); omission or zero
means **retain indefinitely** for that class, not "purge now". Reject negative,
fractional and out-of-range values before changing storage.

| Policy | Applies to |
| --- | --- |
| jobs_ms | Completed and cancelled Jobs, and the replay/clone window of every terminal Run |
| dead_ms | Dead Jobs; separate from ordinary terminal retention |
| receipts_ms | Additional protection for Jobs with a nonempty submission_id |
| schedule_runs_ms | Finished ScheduleRuns, independently of Job retention |
| workers_ms | Offline Worker registrations, from recorded expiry |
| limit | 1–64, default 16, per class of deletion: standalone Jobs, whole Runs, ScheduleRuns, Workers |

Use the authority clock under the write guard. For Jobs, Runs and ScheduleRuns
a window is elapsed only when enabled, finished_at is present, and
`finished_at <= now - window`. For Workers use the recorded expiry instead. For
receipt-bearing Jobs require **both** the appropriate Job and receipt windows
to have elapsed. Removing the receipt ends submission idempotency. Choose a
window longer than the longest retry/reconciliation horizon. Example: with
one-day Jobs but unspecified receipts and DLQ, only non-receipted completed
and cancelled work can expire; dead Jobs are retained.

- A standalone Job and **all** its retained Attempts form one deletion unit.
  Remove any receipt and private indexes atomically, never a subsequent
  owner's dedup key. Do not clear an active claim or a pending retry.
- A terminal Run and **all** its Jobs and Attempts form one deletion unit.
  Require zero running members, exact membership equal to total_items and
  all terminal states, including the Run. Apply each member's applicable
  windows from the **later** of its own and the Run's finished_at. If even
  one is protected, keep the entire group. Do not delete children when
  deleting a parent: parent_run_id is provenance, not ownership. At most
  1024 Run members can be removed per pass; an individual larger Run needs
  explicit offline maintenance and must never be partially removed.
- Delete only finished ScheduleRuns. Keep live guards, leader generations,
  definitions, occurrence cursors, summaries and current failure counts.
  TTL does not extend existing count-bounded histories.
- Recheck all guards in the same transaction/lock/script as deletion;
  PostgreSQL follows Run → Job order with SKIP LOCKED for candidates.
  Concurrent retry, rescue, clone and cleanup serialize or skip; never leave
  half a group. An ambiguous reply is not a confirmed removal. Report counts
  `jobs` (including members), `runs`, `schedule_runs` and `workers` for confirmed removals,
  not for inspected candidates. Operations may remove less than a full page.
- Redis uses the shared script and a bounded rolling scan of its own indexes.
  No global key scan, cross-authority replay or transfer of local work.
  Remote maintenance never runs against a fallback delegate instead. Normal
  leader and cache expiry are unrelated to terminal record retention.

## Expiry and maintenance (M8)

**Expiry settles work; retention removes history.** A queue pause, Worker
drain or disabled cleanup must not prevent correctness recovery. In the
regular rescue loop perform one bounded `expire_jobs(limit)` pass across
queues, even with no eligible handlers. A maintenance-only host can run
this pass without claiming. With no process running, expired Jobs are
ineligible immediately but settlement awaits the next pass. The explicit
[Ops pass](ops.md#governance-operations-m8) never deletes a record.

- Limit 1–64 (default 16) inspected Jobs per pass, ordered by
  `(expires_at, id)` ascending using a due index, independent of run_at.
  Only pending/retry_wait with `expires_at <= store_now` qualify. Lock
  Run before Job, recheck time, state, parent and ownership, then apply
  [§1.8](README.md#18-claim-protection-and-recovery-m8). Return the number
  actually expired, not matches inspected. Concurrent passes may skip
  locked work. No unbounded loop or claim-time sweep.
- Automatic **deletion** is separately opt-in. A writable host configures
  a positive cadence and retention policy. Acquire the namespace's
  `maintenance` lease, independent of `scheduler`. Use the existing
  holder/generation/expiry protocol. Validate a live guard under the same
  write lock as each deletion batch, not just when starting the loop.
  Stop on loss; stale proofs fail with `fencing_mismatch`. Never run
  overlapping passes or immediately loop to exhaust a backlog. An explicit
  operator cleanup must not bypass an active automatic maintainer.
- Add `workers_ms` with the same window bounds and **off** semantics as
  above. For both deregistration and heartbeat expiry use the recorded
  `expires_at` as offline time (deregistration sets it to now). Inspect at
  most `limit` expired candidates by `(expires_at, worker_id)` per pass.
  Delete only if still offline and `expires_at <= now - workers_ms`.
  Recheck the registration, heartbeat and expiry under lock; skip a
  refreshed or re-registered worker. Neither worker_id nor started_at
  alone is proof: an upsert can preserve both. Remove its own indexes only.
  Report `workers` removed separately. Presence is not a Job lease:
  never cancel an Attempt or release capacity by deleting a Worker.

## Dispatch history (M9)

Use the existing bounded finished ScheduleRun history (default 100,
1–1000) and enabled schedule_runs_ms window, including Enqueue deliveries.
A manual ID suppresses repeats **only while retained**, not after count
or age eviction. Do not resubmit a missing/uncertain ID: reconcile outside
the API if necessary. Automatic safety comes from the serialized cursor
and revision, not the retention duration. Keep the last automatic Enqueue
scheduled_for on the definition or tombstone, independent of manual runs
and last_run_at. Neither cleanup nor unregister can reset a revision,
revive a retired ID or rewind that boundary.

For a [configured Run](README.md#one-finish-per-terminal-generation)
retain its last **16** terminal snapshots, newest generation first.
Evict older summaries without resetting terminal_generation. Remove
remaining summaries with the source group (≤16 per Run, ≤1024 extra
summaries per cleanup pass). The generated Job is independent: cleaning
the parent never removes that Job, and deleting a terminal target never
rewrites a receipt, frees another owner's key or triggers redelivery.
Show a removed target as unavailable, not failed or never admitted.

## Step lifetime (M10)

Step identity ends only with the Job. Do not trim on failed attempts,
Run reopen, in-place retry, cancellation, an expired lease or an execution
timeout. Do not copy to a new Job. In the same write that removes a
standalone Job or Run member, remove its private results and timeline.
Keep the previous protection checks and deletion counts. Serialize
cleanup against replay: either replay wins and the archive remains, or
the Job and all its steps disappear and replay cannot recreate either.

The previous budget of at most 64 independent Jobs plus 1024 Run members
implies at most 34,816 dependent rows and 17 MiB of JSON (plus metadata)
in one cleanup pass. SQL uses the indexed cascading reference, Redis
unlinks one bounded hash per removed Job. No global scan, early TTL or
independent cleanup pass.

## Fair queue rotation

The default runtime consumes one configured queue in strict priority order.
A separate opt-in queue list (1–64 distinct, nonempty queue names) rotates
the first eligible queue across worker slots of the same runtime. Start from a
shared rotating cursor; try each queue at most once per empty sweep. Skip
empty, paused, saturated and unsupported work through normal claims; stop on
infrastructure errors. Preserve priority order, eligibility, fencing and Run
caps within each queue. Claim only a free slot. This is local fairness across
queues, not a distributed quota or starvation protection within one queue.
Separate latency-sensitive work and bulk imports into different queues.

### Local queue policies (M9)

An explicit `queue_policy` selects an ordered list of 1–64 distinct
nonblank queue names and exactly one strategy. It is exclusive with a
legacy rotation list or an explicitly configured single queue. Omission
preserves the current single queue and legacy rotation options, including
their existing handling of holes. An explicit one-shot queue bypasses
selection and does not consume a turn. No producer routing changes.
With an explicit policy on a managed runtime, a one-shot invocation
(including a named queue) must own a free local slot just like background
work. A full runtime may wait or return idle without a probe or ticket;
both paths respect admission stop and drain. A host driving an independent
low-level selector supplies that slot. Preserve legacy unconfigured calls.

| Strategy | First probe for the next free slot |
| --- | --- |
| `strict` | Always the first queue. Continuous eligible work there may starve all later queues. |
| `round_robin` | One ticket per queue, in declaration order. |
| `weighted` | Each queue owns a consecutive block of 1–64 tickets. All weights required; integer only, not booleans. |

Weights are invalid for the other strategies. Tickets start at zero and
wrap at the sum of weights (≤4096). Use cumulative ranges; do not issue
a storage call per ticket. With uninterrupted eligible backlog and no
errors, each full cycle of **claims in ticket order** yields the declared
ratio, e.g. `[3,2,1]` gives `A A A B B C`. This is not a latency,
CPU-time, completion-order or cluster-wide guarantee.

- For rotating strategies atomically reserve **one** start ticket before
  I/O, advancing a cursor shared by all free slots in this runtime. Do not
  hold a lock across I/O. A successful later probe advances past empty
  blocks: if still the latest reservation, set the next ticket just after
  the first ticket of the winning block. Never overwrite a newer turn,
  including across wrap. No adjustment on empty sweep or error.
- Probe distinct queues cyclically from the chosen queue in declaration
  order, once each at most. Use normal M8 claims with limit 1, not peek
  then claim. An empty result, including a saturated, paused, expired or
  unsupported head, permits the next probe. Stop on one reservation,
  cancellation, draining or **any** storage error; do not reroute an
  ambiguous claim. After all N probes are empty return idle. A turn is
  not a promise that a store has work or an extra execution slot.
- See the shared [selection examples](conformance/queue-policies.json).

## Chunked admission

A stream of standalone inputs can be split into bounded chunks of 1–1024
items. The SDK consumes at most the next chunk before acknowledgement of
the previous one. Use strict atomic batch enqueue **per chunk**; a stream
is neither a single transaction nor an appendable Run. Expose the confirmed
prefix via per-chunk results or a progress callback. Stop at the first
input, storage, cancellation or delivery error. Never retry an uncertain
chunk silently; reconcile submission IDs at their original authority.
The Redis byte limit applies independently to each encoded chunk.

## Cache request coalescing

Optionally serialize fills within a runtime for the same explicit versioned
cache key and cache authority. Keep every waiting Job's independent lease
renewed, including while waiting on another fill. Check the cache again
after acquiring the key. Publish only after a fenced, confirmed completion.
On failure or cancellation release the key; a waiter retries the cache read
and may take over the fill but never inherits another Job's failure, result
or claim. Remove idle per-key state. A cancelled waiter must not release
another owner's lock. No cache or no key means no coalescing. Never merge
Redis and local fallback work or promise cross-process single flight.
