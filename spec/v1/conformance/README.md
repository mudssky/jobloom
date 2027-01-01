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

## Driver conventions

- Start each case with an isolated namespace. Seed the named Job, Run and
  Schedule fixtures from `initial_state` using the defaults at the top of the
  file. A Run's task_type defaults to the Job type, its concurrency to 1.
  Each Run item is addressable by its item_key. An empty state means no rows.
  Fixture aliases stand for opaque IDs. For C02 assign same_a and same_b to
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
with `id` (C01–C39), `test` (actual test name) and `status` (only `passed`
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

The optional `--evidence-dir DIR` writes a separate report per passing
direction for `scripts/check-conformance.py --evidence`. A failed or missing
direction fails the whole gate. Reports include no connection details.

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
It fails if any applicable C01–C29 or C31–C39 item is missing for its backend,
if a native test fails or is skipped, or if the isolated services are absent.
The Python gate uses pytest JUnit results from the installed SDK, with
the `dev,sqlite,postgres,redis` extras. The TypeScript gate builds the SDK
and reads Node's TAP results, including skips and TODOs. Each SDK must
pass all 138 applicable case/backend pairs across 24 suites.
The Rust runner also requires its separate DST check. Go's race detector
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
rather than increase, the 39 numbered scenarios.
