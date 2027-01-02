# Running the v1 vectors

`scenarios.yaml` is the common input and assertion inventory, not a claim
that any SDK passed. Reference cases by their unique three-character ID
(e.g. C09); keep the long IDs stable. A native driver may translate a
vector into one or more tests. Every step, postcondition and race outcome
belongs to the case; testing only the happy path is incomplete.

For new shared rules, put boundary inputs and expected outcomes here before
changing an SDK. For example, C39 runs the **same** [phase corpus](phase-labels.json)
in real handlers on every SDK/backend. Apply `valid` in order, reject each
`invalid` with `invalid_argument`, then verify the exact final valid value
on both Job and Attempt. A language-native test may additionally exercise
malformed strings that cannot be represented portably in JSON.

C28 uses [timezones.json](timezones.json) in every language. Check the
spelling lookup without ICU or an OS timezone installation, real cron
instants across gaps/folds, the Vancouver rule change, the skipped Apia
date and a future recurrence. Apply every `invalid_cron` at admission;
distinguish `no_occurrence` (valid syntax, no next time). Include
unsupported stored expressions and zones in the same
page as valid definitions. Verify inventory, policy, exact replacement,
non-advancement and healthy peers, not just calendar arithmetic.

C35 distinguishes an omitted key from a null deletion and explicit false.
C36 compares the built-in document to [runtime-schema.json](runtime-schema.json)
as JSON, without relying on property ordering or the SDK's own validator.

For native C31/C37 lifecycle coverage, hold the first configuration read,
request shutdown and release the read. Check for no late registration or
startup notification and a clean restart. Where supported, also hold a
pending claim or a draining heartbeat: stop admissions without cutting
short admitted work, and check that the configured grace still applies
to handlers. Distinguish signalling cancellation from driver completion.

C42 also exercises [mixed](claim-windows.json) closed A/B streams (grouped
and interleaved), and a paused job that resumes between two higher/lower
blocks of A while the first ID is unchanged. Keep one lower-priority choice
available to expose incorrect ordering. Re-read the skipped gates before
a SQL reservation, including release by a concurrent PG owner. C73 counts
input nesting from depth 1 and checks the inclusive width and depth
limits in [dispatch-inputs.json](dispatch-inputs.json) and one past each.

For native scheduler progress monitoring, hold the first managed due-page
read with no due work. Scrapes must see increasing in-flight time even at
zero schedule lag. Fail reads twice, complete a clean empty sweep, then
fail admission after advancing the local cursor. Verify the empty tail
does not erase that failure, a clean sweep restores zero, and stopping and
restarting do not retain elapsed time or failures. A stale callback or a
failed handler is not a failed scan. Do not add storage reads for the gauges.

For managed Worker fault observation, fail a claim, lose a renewal, and
reject a settlement. None of these storage failures should emit a confirmed
settlement or duration sample. Separately commit the settlement, then lose
its acknowledgement during graceful drain. With a live, unsaturated local
observer, expect one `outcome_unknown` error and no confirmed settlement.
Verify the stored result, no direct replay, and a quiet normal stop. This
checks the existing acknowledgement rule, not reliable event delivery.

For Python, have a handler await a cancelled child task in the only Worker
slot. The next Job must run while the first still awaits lease recovery.
Repeat with an automatic dispatch policy: another due definition can proceed,
but the denied occurrence stays due. Separately cancel the caller and check
that cancellation propagates without acknowledging or dispatching work.

## M8 governance inventory

The [governance rules](../README.md#18-claim-protection-and-recovery-m8)
add 17 vectors, **not** 17 passing SDK tests. All four SDKs must
produce the same applicable results. Each new native suite is independent
of the existing 39 scenarios and the C30 direction receipts.

| Suite | Backends | Cases |
| --- | --- | --- |
| `governance` | Memory, SQLite, PostgreSQL, Redis | C40–C41 pause intersection and serialization; C42–C44 progress, interval replacement and cooldown; C45–C47 deadlines and expiry; C48 key ownership; C49–C51 preview, confirmed replay and grants; C52 maintenance |
| `governance_postgres` | PostgreSQL | C53 reverse lock order; C54 shared listener and lost wakeup |
| `governance_redis` | Redis | C55 lost cooldown reply, no local control |
| `governance_upgrade` | SQLite, PostgreSQL, Redis | C56 version barrier and preserved legacy Job |

The vector checker validates the full inventory. `check-native.py` always
requires all 58 governance pairs; missing tests fail the gate rather than
producing partial receipts.

### Governance driver conventions

- **C40–C41:** exercise both serialization orders on independent handles.
  Also verify the queue/type intersection when clearing the type first.
  A new claim after pause acknowledgment cannot reserve an Attempt.
- **C42:** read [claim-windows.json](claim-windows.json) directly. For
  each shape and window seed a fresh namespace with N blocked inputs
  followed by one winner. Use either independent Jobs or members of one
  active Run with one free slot. Hold A on the other queue. Count every
  empty claim and inspected candidate across all streams, not just the
  selected rows. Stop on the first nonempty result or fail at `max_calls`.
  Record work per call. Re-run with a live cooldown instead of a holder;
  also open A mid-scan and prove it wins again ahead of lower priority work.
- **C43–C47:** check the actual persisted gates, Attempt history, counters
  and receipt after each transition. Use a deterministic clock for the
  exact boundary and a second connection to verify durable results. In
  C45 all mutators race using the **same** captured proof; a skipped lock
  may move recovery to the following bounded pass. Also exercise late
  handler return after the runtime signals cancellation.
- **C48–C51:** `dead_jobs` seeds retained standalone failures unless a
  parent is specified. Seed its terminal membership and counters too.
  `next_page_of` repeats the filters of that request with the returned
  cursor. Use actual HTTP adapters. Translate fixture IDs, never tokens.
  Check results in selection order and measure pacing with a monotonic
  clock. Denied writes must not access storage, including on malformed
  input. Repeat writes with a read-only controller and check 403.
- **C52:** keep the scheduler live across maintenance takeover. Recheck
  both deregistered and TTL-expired rows, including a concurrent fresh
  registration. Verify deletion counts and absence of dangling indexes.
- **C53–C55:** use real disposable services, not a simulated Memory backend.
  In C53 synchronize discovery, not two already-held conflicting locks.
  In C54 force one fallback poll/heartbeat after listener loss; verify
  distinct credentials and namespaces never share a session, releasing
  temporary listeners at the end of their probe. Drop the
  actual post-commit Redis reply in C55; count writes at the authority.
- **C56:** seed the previous SQL 0003 or Redis 0001 layout. Verify the
  matching entry of `layout_by_backend` only. Probe a **fresh** legacy
  writer after cutover; do not infer that old live connections were fenced.
  Use isolated fixtures and the [cutover sequence](../README.md#governance-cutover).

For milestone acceptance also exchange control and claim roles across
SDKs on each durable authority (pause, cooldown, expiry and replay). For
both SQL dialects swap the limit writer and claimant in C43–C44. Recheck
the original authority after lost replies. These are additional integration
probes; neither an ordinary C30 enqueue/complete nor a static vector check
demonstrates them.

## M9 dispatch inventory

The [dispatch profile](../README.md#19-declarative-dispatch-and-run-finishes-m9)
adds 78 applicable cases per SDK to the 196 baseline checks. C30 and
M8 governance exchanges remain independent. No source inspection or
passing schema example certifies a case.

| Suite | Backends | Cases |
| --- | --- | --- |
| `dispatch` | All four | C57–C62 schedule identity and admission, C63–C64 bounded discovery, C65–C69 terminal generations, C70–C72 local selection, C73–C74 HTTP |
| `dispatch_durable` | SQLite, PostgreSQL, Redis | C75 ambiguous acknowledgements, C76 upgrade barrier |

The M9 baseline is **274 pairs / 40 reports**
(Memory 64, SQLite 68, PostgreSQL 70, Redis 72). Preserve M8 C56's
historical boundary separately from the new C76 cutover.

### Dispatch driver conventions

Use ordinary SDK calls, independent handles on durable stores, shared
Memory for in-process actors and a fresh authority per case. Check
persistent outcomes from a separate reader. `dispatchers` identifies
explicitly authorized definitions, not handlers or Worker permissions.
A missing target payload defaults to an empty object. No business
registry is needed for automatic or manual Enqueue.

- **C57–C62.** Race actual ticks after both schedulers observe the same
  revision and due instant. Verify the receipt references the Job actually
  claimed. In C58 bind `old` to the first tick's scheduler proof; run
  another empty tick before stopping renewal. A stale proof must fail at
  equality. In C59 issue the same manual intent concurrently, then reuse
  it while retained. Verify no change to the next automatic occurrence.
  Repeat C60 with an active Run member and an expired but unsettled owner.
  Trim delivery history, retire and recreate under a regressed test clock;
  check the automatic cursor stays beyond the last fired scheduled_for.
  For C61 force **both** serialization orders; compare the complete
  branches, including absence of orphan records. Exercise revision overflow
  and stale edit/remove races. Use an old process binding, not a newly
  registered substitute, in C62. Starting the stale instance after recreation
  must fail preflight; if already running it skips the stale callback and
  reports the conflict. Neither path spends the fresh occurrence.
  In native startup tests, request the one-shot notification: stale binding,
  read failure and cancellation during preflight must not signal. After
  repair the same instance signals a fresh receiver exactly once before
  shutdown. Also exercise no callbacks, scheduler-only mode and an absent
  waiter. Receipt must not depend on election or a successful first tick.
- **C63.** Expand the five groups in the stated order to `s0000` through
  `s0065` (four decimal digits), all at the same instant. The first 20
  have no callback, the next 22 lack target permission and the next 22
  have a live non-reentrant manual callback execution. Bind only the latter
  callback group and the penultimate ID locally; authorize only the last
  Enqueue. Count only **new** invocations. Check the 4096 future rows
  remain untouched. Count startup reads for the 23 local callbacks separately
  from tick work. Record due requests, rows, statements and clock calls
  [separately](../sdk.md#bounded-due-discovery). Verify an indexed seek
  (SQL plans, bounded Redis range, ordered Memory traversal). Repeat
  with exact page multiples, an empty page and a definition moved behind
  the cursor; no extra page in one tick. Check pause/resume, retirement
  and recreation update discovery atomically.
- **C64.** Also run the two heterogeneous CAS actors in parallel. Stop
  admission during a page and switch policy between discovery and dispatch.
  Recheck the stored revision under lock. Remove indexed due discovery
  from a store that still supports ordinary callback writes. Registration
  must fail before writing, without falling back to the Ops inventory.
- **C65–C68.** Check the entire frozen finish envelope on the actual
  independent Job including counts, timestamp and generation. Count both
  enqueued and skipped summaries. Force both orders of the C67 race.
  Repeat with cache-hit completion, whole-Run cancellation of multiple
  members, and a retryable failure whose budget is exhausted. Reject an
  invalid finish or unsupported key before admitting any members. Exercise
  exact 16 KiB and one byte over on both targets, including non-ASCII JSON.
- **C69 and C74.** Seed a consistent previously reopened Run with 16
  retained generations ending at `9007199254740992`, with their old
  targets already cleaned. Seeding is test-only. Confirm that generation
  `9007199254740993` and all Job IDs stay exact on the wire. Also cycle a
  real Run through 17 generations and test rejection of reopening at
  signed-int64 maximum. Check retention in both directions.
- **C70–C71.** Load [queue-policies.json](queue-policies.json) verbatim.
  Use a fresh runtime and backlog per strategy and subcase. Repeat the
  specified cycle for 12 serial claims. Check default single-queue priority
  and existing rotation separately. For each kind of hole block only A
  and keep B/C backlogged. Inspect the exact probe arrays. Test 64/65
  queues, weights 1/64, malformed inputs and conflicting options before
  claiming. In type-safe languages reject unrepresentable inputs at the
  decoding/type boundary, not by coercion. All-empty, fault and stop
  probes begin at A for each strategy. A is empty; inject the indicated
  error at B, or stop admission after A. Never ask C after a failed B.
- **C72.** Two slots in the same runtime reserve A then B. Hold the empty
  A response until B is claimed; that late slot must skip the now empty B
  and reach C without rewinding the newer ticket. Check the next probes,
  not just the final queue. A named one-shot claim consumes no ticket.
- **C73–C74.** Use real HTTP adapters and repeat writes with a read-only
  mount. Missing grant rejects before parsing or lookup; host policy adds
  an independent check. Use [dispatch-inputs.json](dispatch-inputs.json)
  as the declaration's `input` on every adapter. With a valid grant,
  malformed inputs return 400 before policy or storage, even if nested
  in arrays. A valid input still needs host approval (403 on denial).
  Try unapproved queue, type and input separately,
  plus malformed request IDs and duplicate fields. Exercise a legacy
  callback Run Now, forbidden kind substitution, equal-time delivery
  pagination and retained deliveries after retirement. In the CLI and
  console test same IDs on two services, denial at either hop and stale
  confirmations; no input or target key may appear in a response.
- **C75–C76.** Drop only the marked replies **after** confirmed commit.
  Count actual submissions, including during disconnect. Check pre-commit
  failure separately: no cursor advance, partial settlement or orphan Job.
  On Redis also test a disconnected fallback handle, preflight conflicts
  in the last affected Run and interrupted bounded upgrades. Inspect
  preserved callback cursors and reject a freshly opened legacy scheduler
  and Worker. With `JOBLOOM_TEST_REDIS_0002_SCRIPT` set, verify the
  historical SHA-256 and execute the original dispatcher on the disposable
  Redis instance. Without it, report layout/marker coverage only. Do not
  assume already-connected old writers are evicted.

### Dispatch integration acceptance

Separately from native results, run different language schedulers and
Workers on each durable store. Include a Go or TS declaration, two
callback-free contenders, a lost reply, old leader recovery and a target
that retries then dies. Compare actual receipts and UI projections. Repeat
the last-member and reopen cases across SDKs, including cancellation,
expiry and rescue. Measure due-page work on both sides of the boundary,
and record queue first probes, claims and errors with continuously
backlogged and ineligible inputs. These exchanges are not C30.

`scripts/check-interop.py` runs every ordered scheduler/Worker pair on
SQLite, PostgreSQL and Redis (36 directions). The scheduler declares and
fires an automatic Enqueue with no local callback. A fresh process of
another SDK executes to the retry limit and seals the first failed batch
generation. The original SDK reopens and completes the member. Both
inspect the two independent finish Jobs and compare their IDs with the
read-only CLI. `--webui` additionally checks the same Go → Python records
in Chromium on each selected store.

Keep `m9.json` (directions) and `m9-barriers.json` (cross-process probes)
separate. The latter records Go-seeded, tied due pages observed by Python
and TypeScript before either CAS, leadership transfer, callback ownership,
retirement and recreation, and concurrent last-member settlement. The
child deliberately closes the reply channel after manual admission and
after final completion. Another process reconciles the stored results;
the native C75 cases separately inject transport and storage faults.
For queue selection, compare the actual probes, failures, slot use and
claims against [queue-policies.json](queue-policies.json), not just totals.

## M10 step inventory

The [checkpoint profile](../README.md#110-job-step-checkpoints-m10)
adds 46 checks to the M9 baseline: **320 pairs / 47 reports** in each
SDK (Memory 74, SQLite 80, PostgreSQL 82, Redis 84). All backends run
`steps` C77–C86. Three durable backends also run `steps_durable` C87–C88.
No vector, skipped test, simulated storage, schema check or language-local
happy path is evidence of a cross-language transfer.

- **C77–C78.** Run actual handlers. Reuse null unambiguously with zero
  calls on hits, including on the same attempt. Use [steps.json](steps.json)
  for valid and invalid keys, results and limits. At depth 16 accept a leaf;
  reject another layer. A JSON string of 1364 copies of 界 and two ASCII
  bytes is 4096 bytes including quotes. One more byte must fail. Test
  malformed stored input or a typed mismatch, not just invalid writes.
  Treat serializer-reserved names in objects as literal keys, including
  nested objects. Expected values must not be decoded by the same lossy
  conversion under test.
- **C79–C81.** Expire without rescue first, then transfer ownership and
  submit a late write. Exercise the last count slot and, separately, the
  final aggregate byte with two simultaneous contenders. Try different
  bytes on one identity, identical retries, same-key local recursion and
  cancellation. Assert exact sizes and order in storage, not just errors.
  For C80 also use fresh Jobs with three attempts available: fill 32
  entries or four 4096-byte values, then propagate a further refusal
  out of the handler. Expect one failed Attempt, a dead Job and no extra
  row. A callback raising that same code instead follows its retry policy.
- **C82–C83.** Force a real dead Run member, clone and rerun failed
  members before reopening it. Check the new IDs and original archive.
  Race standalone replay with cleanup on two handles, then clean an
  eligible whole Run. Inspect physical dependents for orphans.
- **C84.** Test the actual read-only route, unauthorized and bad-query
  calls, wide decimal attempts, allowed and unreviewed labels, empty
  vs missing Jobs and absence of private input, output and key fields.
  CLI, gateway, TS client and UI must reject inconsistent projections.
- **C85–C86.** Count owner operations on ordinary execution, inject a
  missing or unavailable capability before a lazy callback, and confirm
  no eager work. Check timeout despite heartbeat, cancellation, context
  lifetime and unchanged ownership on rejected submissions. Cancel waiting
  callbacks before their first instruction, including a queued thread.
  On SQL force time to pass inside an INSERT and a reuse UPDATE; expiry
  must roll back both, not just fail the next owner check.
- **C87–C88.** Drop a response after a real successful commit, read
  back via a distinct handle without a second effect or automatic write.
  Exercise offline upgrades from M9, replay the C56 and C76 paths through
  the current barrier and confirm no historical step was invented. For
  Redis pass only a page limit; earlier markers are inputs, not targets. A
  failed upgrade is not a reason to use an old namespace without fencing.

### Step integration acceptance

For each of 12 ordered SDK pairs on each durable store, hand off the
*same* Job after the first checkpoint. In `scripts/check-interop.py` the
first process exits inside its handler after committing the shared
`handoff` value. A different SDK waits for lease expiry on the store
clock, rescues the Job and decodes that value without calling its first
closure. It commits the second step and settles the Job. Independently
check the CLI timeline before and after takeover and the `lost → completed`
attempts. Keep `m10.json` separate from native, C30, M8 and M9 evidence.
With `--webui` inspect the same Go → Python Job in Chromium and save
`m10-{backend}-steps.png` for each store.

`scripts/check-chaos.py` kills a process between a real commit and the
handler seeing its reply. Compare external effects before and after
rescue for both saved and unsaved work; reject a late write by the old
owner. Compare checkpoint calls and elapsed execution time for successful
plain and stepped Jobs separately. No machine-specific latency threshold.

## Driver conventions

- Start each case with an isolated namespace. Seed the named Job, Run and
  Schedule fixtures from `initial_state` using the defaults at the top of the
  file. A Run's task_type defaults to the Job type, its concurrency to 1.
  Each Run item is addressable by its item_key. An empty state means no rows.
  Fixture aliases stand for opaque IDs. In C02 and C49 assign same_a and same_b to
  the lower and higher actual IDs respectively. C30's seed_token is test-only
  fixture setup, never a public command.
- `at_ms` and all instant fields ending in `_ms` are offsets from the case's
  UTC clock. Durations are milliseconds unless otherwise named. Advance a
  controlled test clock (including scheduled work) before each step. Live
  integration tests may rebase onto the server clock and verify inequalities
  around the same boundary; never trust a production client's time. Assert
  exact equality cases with a controlled clock. Cron after/next values are
  absolute, strictly exclusive/inclusive as input/output respectively.
- `actor` selects a worker, scheduler, connection or API client. `as` stores
  the returned resource, claim (including the original ownership tuple),
  execution or guard. Later steps refer to that binding, **not** a fresh
  read of current ownership. `fail` means permanent failure. `claim_manual`
  tests admission independent of callbacks. `inspect` is a read barrier;
  `tick` runs one scheduler pass. `drain_local` executes only eligible local
  work with a successful handler. `reconnect` includes a successful probe.
  Inject only the named fault; Redis reply loss applies to the first
  admission, not the subsequent receipt lookup.
- Steps normally succeed unless `expect` says otherwise. Contiguous steps
  sharing `race` start together on independent actors and join before the
  next step; use the indicated aggregate assertion for competing operations.
  `accepted: false` means a rejected transition, not an infrastructure error.
  `no_claim` allows either an empty step or a missing-registry rejection.
  `guard_unchanged` also permits an explicit stale-release rejection.
- Compare `expect` at the step and `expected` at the end. Object keys are
  partial assertions; lists are exact in the stated order, except membership
  sets (item_keys and DLQ). Read attempt_statuses in lifetime order and
  occurrences_ms in scheduled order. For `one_of`, also satisfy exactly one
  complete branch; never mix fields from different outcomes.
- SDK adapters normalize storage encodings before comparison (including
  business JSON text, nullable keys and attempt ordinals). Assert decimal
  fencing tokens on JSON boundaries without floating-point conversion.
  C30 requires **different** producer and consumer SDKs on the same store.

## Checking coverage

Use Python 3.10+ with PyYAML. From the repository root:

```sh
python3 scripts/check-conformance.py
python3 scripts/check-conformance.py --list
python3 scripts/check-conformance.py --evidence <report.json>
```

The first two commands check the vectors and inventory only. `--evidence`
is repeatable. Each JSON file covers one SDK/backend/suite and contains
`spec_version` (`v1`), `sdk` (`rust`, `go`, `python`, `ts`), `backend`, `suite`,
`peer_sdk` (interop only), and `results`: one object per required case
with `id` (C01–C88), `test` (actual test name) and `status` (only `passed`
counts). The native runner must aggregate all subtests and preserve failures
and skips. The checker validates supplied reports only; it does not execute
tests, infer results from source names, or certify unreported targets.

### C30 executable gate

Run `scripts/test-services.sh python3 scripts/check-interop.py` from the
root. This is a test-only harness, not a production import tool. It requires
the disposable database wrapper for PostgreSQL and Redis, creates a new
SQLite file or random namespace for each direction, and invokes independent
Rust, Go, Python and TypeScript processes. Each of the four producers uses
each of the other three consumers on all three stores (36 directions).
For a local SQLite-only run use `python3 scripts/check-interop.py --backend sqlite`
(12 directions, no service containers). Both modes require Cargo, Go,
Node 22.16+ with `npm ci --ignore-scripts --prefix ts` and a Python environment
with the corresponding JobLoom driver extras.
The producer initializes storage and exits. Only the harness seeds the
untouched pending fixture's token, never an SDK or CLI endpoint. A second
SDK rejects an early claim, waits for the backend clock, claims, renews and
completes the job. The original SDK then reopens the same storage, checks
the retained receipt, exact Unicode phase (C39's last valid label) and
attempt, and reads the sanitized HTTP view without that private label. A
third process runs a CLI read without a handler. Live test timestamps are
rebased with enough headroom for process startup.

Before C30, each SQL adapter also opens every earlier canonical revision
prefix in a separate test namespace. The harness checks the full ledger
against the original SQL bytes and verifies that an existing job survived.
These upgrade probes are additional checks, not C30 direction receipts.

The optional `--evidence-dir DIR` requires a new or empty directory to
avoid mixing executions. It writes a separate `c30-*.json` report per
passing direction for `scripts/check-conformance.py --evidence`. A failed
or missing direction fails the whole gate. Reports include no connection
details.

### Governance exchanges

The same command also runs M8 **separately** from C30. Each unordered SDK
pair gets a fresh namespace. Exchange controller and worker roles there
using disjoint queues and resource keys; both directions must pass. A Python
fixture seeds and audits ordinary SDK records. No test edits a governance
row to force an outcome.

1. The controller pauses both scopes and sets pacing. It claims an input on
   key A, explicitly requests a 60 s shared cooldown on a simulated upstream
   429 and schedules its own retry separately.
2. The peer requests a shorter cooldown and must receive the original
   deadline. Check the scope intersection, then require B in at most five
   single-slot calls behind 257 higher-priority A inputs (one more than the
   candidate budget), both standalone and inside a Run. Record actual calls.
   A first claim on each paced key must block an immediate second start.
3. Compare the peer's standalone preview with the read-only CLI. Freeze the
   exact proofs, force another death and a dedup-key handoff, and reject a
   stale cancellation. The controller replays the three original proofs in
   order: changed, requeued, key taken. Verify the requeued Job and all
   three pacing resets (omitted interval, zero, delete and recreate) from
   the other language. Verify timeout recovery, paused expiry, Attempt
   history, Run totals and unspent budgets from a separate process.
4. Race guarded offline cleanup after maintenance takeover with live
   re-registration. On PostgreSQL hold the contested Worker until cleanup
   commits. Also synchronize all six SDK pairs after opposite A/B discovery
   on two queues, check blocking lock order and inspect actual Attempts.
   Independently observe a committed, empty PostgreSQL notification from
   every C30 producer. `check-chaos.py` verifies polling during listener loss.

`m8.json` is an additional integration summary (36 directions, or 12 for
one store), **not** a C30 or native evidence file. Use `--jobs 3` to reduce
parallelism. No reports are emitted until all requested exchanges pass.

### Native executable gates

Use the same Python environment with PyYAML as for the vector checker:

```sh
scripts/test-services.sh python3 scripts/check-native.py rust
scripts/test-services.sh python3 scripts/check-native.py go
scripts/test-services.sh python3 scripts/check-native.py go --race
scripts/test-services.sh python3 scripts/check-native.py python
scripts/test-services.sh python3 scripts/check-native.py ts
```

Each command executes the complete native test runner, not a source scan.
It fails if any applicable C01–C29 or C31–C88 item is missing for its backend,
if a native test fails or is skipped, or if the isolated services are absent.
The Python gate uses pytest JUnit results from the installed SDK, with
the `dev,sqlite,postgres,redis` extras. The TypeScript gate builds the SDK
and reads Node's TAP results, including skips and TODOs. Each SDK must
pass all 320 case/backend pairs across 47 suite/backend reports,
including the [M10 cases](#m10-step-inventory).
Rust uses the backend test binaries or `ops::cNN_<backend>` for C29 and
C49–C51, C73–C74 and C84. The runner also requires its separate DST check. Go's race detector
requires CGO; it does not replace the pure-Go run. `--evidence-dir DIR`
writes per-target reports only after a successful complete run. CI uses
these gates as regression checks, not a proof of exactly-once delivery.

For CI, add `--monitor` and install `jsonschema` to validate actual
[metrics, SSE and webhook samples](../observability.md) in a fresh
directory. Go also checks contention on every backend; set
`JOBLOOM_STRESS_JOBS=2048` for the larger non-race pass. On POSIX, run
`scripts/test-services.sh python3 scripts/check-chaos.py` with the installed
Python SDK to kill a worker after automatic renewal, race recovery on
all three durable stores and reject stale writes. These probes supplement,
rather than increase, the numbered scenarios.

## CLI offline SQL export

For SQLite and PostgreSQL, export from an earlier SQL revision without a
connection. Apply to a matching custom namespace with a pending Job; open
without auto-migration and verify its identity. Verify-only export from
the latest revision must succeed. Reject replay from the old revision,
a changed checksum, a missing baseline table and a precreated future table
without advancing the ledger. Compare plain and JSON SQL and reject unknown
or repeated `--from` arguments. These checks concern the CLI, not SDK APIs.

## Callback binding lifecycle (native SDKs)

1. Bind callback A at N, then have a peer replace it at N+1 with its first
   occurrence in the future. Startup must fail before presence or work,
   even if paused. Check no Run, unchanged cursor, stable failure code and
   safe local detail. Repeat with retirement and recreation. Rebind and
   start again on the same instance. Unbound peer rows do not block start.
2. Cover missing due paging where dynamically optional, guarded stale
   registration, cancellation, failed reads and concurrent local replacement.
   Do not turn an uncertain write or transport failure into a conflict.
3. Replace A after startup; manual triggering must fail, and when A is due
   the old scheduler reports the conflict, skips A and still serves B.
   A pause, an ordinary cursor advance and a busy slot are not conflicts.
   Exercise a peer written in another language on shared storage as well.
