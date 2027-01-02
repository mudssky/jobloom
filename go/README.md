# JobLoom for Go

A pure-Go job queue, batch runner and scheduler with an optional `net/http`
Ops API. Requires Go 1.24 or later.

## Install in an application

Inside a module with a `go.mod`, choose `go get github.com/mudssky/jobloom/go@v0.8.0`
for Memory or install the SQLite backend and core together:

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite@v0.8.0
```

Save the [SQLite example](examples/reading_sqlite/main.go) as `main.go`
in a new demo module, then run `go run main.go`. See the
[Go API](https://pkg.go.dev/github.com/mudssky/jobloom/go).
The [standalone CLI](https://github.com/mudssky/jobloom/releases/tag/go/v0.8.0)
is optional: `go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.8.0`.

## Run from a checkout

From this module directory (the folder containing `go.mod`) choose one
command. Neither requires a new module, a running server or a C compiler:

- [SQLite](examples/reading_sqlite/main.go): `go run ./examples/reading_sqlite`
  creates `reading.db` and initializes its tables.
- [Memory](examples/basic/main.go): `go run ./examples/basic` discards the
  queue when the process exits.

Both jobs estimate an article's reading time and read it back by ID. Expect
`completed | 海边散步 | 5 s`. Acknowledged attempts can include retries.

To let the request finish before indexing, run `go run ./examples/publish`
and then `go run ./examples/index_article` from the same directory. The
[publisher](examples/publish/main.go) exits first; the
[worker](examples/index_article/main.go) uses the same `articles.db`,
prints the matching ID and writes `search-index.json`.

## Beyond Memory

- Import `backend/sqlite`, `backend/postgres` or `backend/redis` under the
  module path above. Open a store, pass `jl.WithBackend(store)` to `jl.New`,
  then close the store after workers drain. Switching stores does not move jobs.
- SQLite queues managed writes per file within the Go process, including
  handles with different table prefixes. Waiting is cancellable. Reads and
  host-owned transactions bypass this queue; other processes still contend
  on SQLite's locks. On `sqlite.ErrBusySnapshot`, restart the **entire** host
  transaction, not just `EnqueueInTx`. Never blindly retry an unknown commit.
- Register handlers before `loom.Start(ctx)`. Cancellation stops admissions;
  handlers must honor their own contexts. Delivery is at least once within
  the retry budget. Lease fencing does not undo external side effects.
- For supervised startup, run `loom.StartWithReady(ctx, started)` in a
  goroutine with a fresh `started := make(chan struct{})`. The SDK closes
  it after preflight and loop launch, not on failure. Select on it **and**
  the buffered exit result, cancellation and a startup timer. Disarm the
  timer on success; keep watching for exit. On timeout cancel and drain.
  This signal does not promise leadership, worker presence or ongoing health.
- `loom.HTTPHandler()` is read-only by default, **not authenticated**. Keep it
  on a trusted mount or supply a host authorizer. The Cobra CLI's `ui` command
  serves the bundled console, inventory and Ops API on loopback.
- For an existing host, import `github.com/mudssky/jobloom/go/webui` and use
  `mux.Handle("/_jobloom/", http.StripPrefix("/_jobloom", webui.Handler(loom.HTTPHandler())))`.
  UI hints never grant access. Run `go run ./webui/example` for a local
  read-only example with real Memory admissions. No Node server is required.

From the Go module directory, run `CGO_ENABLED=0 go run ./cmd/jobloom help`.
In the full checkout see the [Go and CLI guide (中文)](../docs/go.md)
and [Ops contract](../spec/v1/ops.md).

## Reuse completed steps (checkout)

Use the handler context and pass a lazy callback. For example, with an
application-defined `extract` that returns a stable, non-sensitive string:

```go
err := loom.RegisterJob("index", func(ctx context.Context, job *jl.Job) error {
    text, err := jl.Step(ctx, "extract@v1", func(ctx context.Context) (string, error) {
        return extract(ctx, job.Payload)
    }, "extract") // optional, reviewed display label
    if err != nil {
        return err
    }
    return index(ctx, job.ID, text)
})
```

A retry or in-place dead replay of this Job skips a confirmed step. New
Jobs, including clones and failed-item reruns, start empty. Change the key
version when inputs, meaning or result type change. Keep external effects
idempotent: a crash before commit can repeat them. On `outcome_unknown`,
do not retry a raw write or rerun the callback yourself; call `Step` on
the original authority to reconcile by lookup. Return step errors directly
or wrap with `%w`. A confirmed commit refusal (capacity or conflict) fails
the Job permanently with `invalid_state_transition`. A failed lookup or
uncertain write reaches `RunOnce` without settlement. Callback errors keep
the normal retry policy, even when their machine code is identical.
Checkpoints disappear with the Job. Memory is process-local; **all** explicit Redis
`FallbackMemory` handles reject steps, even online. Use fail-closed Redis.

Use [portable JSON](../spec/v1/README.md#110-job-step-checkpoints-m10),
including nullable types for JSON null. Encode decimals and large IDs as
strings. Limits: 32 steps, 4096 UTF-8 JSON bytes per result and 16384 per
Job. Never store credentials. Calls for the same key cannot overlap within
a handler. The store fences both lookups and commits; the callback runs
outside storage locks. There is no exactly-once guarantee or stack replay.

`jobloom job steps ID` and `GET /api/v1/jobs/{id}/steps` need read access
only and omit keys and results. The HTTP mount exposes a label only when
listed in `jl.WithPublicLabels(...)`; the CLI and federation relay have
no independent label allowlist. Backend authors can implement `jl.StepReader`
separately from `jl.StepStore`. Low-level owners retain `claim.StepProof()`;
`LoadStep` returns nil on a miss, unlike the non-nil JSON text `null`.

## Claim protection and recovery (checkout)

Storage is unchanged from v0.6.0. For earlier layouts, upgrade a quiescent namespace, not one live writer at a time.
Stop admission and old processes, drain or fence in-flight work, reconcile
uncertain acknowledgements and take a backup. Upgrade SQL to **0006**
with `db upgrade` or an explicitly auto-migrating writer. For a legacy
Redis **0001**, **0002** or **0003** prefix, call
`redis.UpgradeStorage(ctx, cfg, 16)` once per confirmed page until `Done` is
true and `Version` is **0004**. An empty page is not completion. Never repeat a page
after a lost response without checking the original authority. Readers
never migrate. Follow the
[cutover and rollback rules](../spec/v1/README.md#step-cutover-m10).

- `loom.PauseQueue(ctx, "bulk")` and
  `loom.PauseJobType(ctx, "bulk", "fetch")` block future claims, not
  admission or active attempts. Resume both scopes independently.
  `ListQueuePauses` includes empty queues. A Run pause or drain is separate.
- `loom.CooldownResource(ctx, key, 30*time.Second)` extends a configured
  key's gate using the store clock. A zero or omitted replacement interval
  disables ordinary pacing but never shortens a cooldown. `RetryAfter` is
  per Job. Use **FailClosed on every Redis client** in a governed namespace;
  keep disposable fallback on a separate prefix. A lost write receipt may
  mean the write already committed: reconcile, do not resend.
- `WithExecutionTimeout` limits each Attempt from reservation, including
  local permit and cache waits. `WithExpiresAt` prevents new starts, not
  completion of running work. For batches or Run items use pointers in
  `ExecutionTimeout` and `ExpiresAt`; durations are whole milliseconds
  (1 ms–24 h), absolute expiry is a UTC millisecond strictly after now and
  run time. Timeouts signal cancellation and fence writes, not external I/O.
  The rescue loop also settles elapsed waiting Jobs without a registry.
  `loom.ExpireJobs(ctx, 16)` performs one such pass without deleting history.
- Use `GetJobByDedupKey` then `CancelByDedupKey` with the exact observed
  ID **and** token. Do not resolve a replacement on conflict. Keep raw
  dedup and resource keys out of the public API.
- PostgreSQL writers send empty commit-only wakeups even when polling.
  `EnableListenNotify` shares a dedicated session among compatible
  handles per database, credentials, security settings and namespace.
  Use session-affine connections; keep polling and heartbeats enabled.

The CLI supports `queue pauses`, `queue pause|resume --queue NAME`
(optionally `--job-type TYPE`), `job dead` and `job replay`. Read the
standalone preview with `--json`; review the service, filters, IDs and
decimal tokens before submitting a **fixed selection** on stdin:

```sh
jobloom job dead --endpoint "$OPS_BASE" --queue bulk --job-type fetch --limit 10 --json
jobloom job replay --endpoint "$OPS_BASE" --json < reviewed-selection.json
```

Example selection: `{"targets":[{"id":"job_example","fencing_token":"3"}],"max_per_second":5}`.
Use `JOBLOOM_TOKEN` for endpoint authentication. Direct database access is
read-only. Control, replay and `ops:maintenance` (one bounded expiry pass)
require separate explicit permissions on both sides of federation. Error
code filters must be reviewed by the service via `WithPublicLabels`.
Inspect every result: requeued does not mean completed. See
[governance Ops](../spec/v1/ops.md#governance-operations-m8).

## Declarative delivery and Run finishes (checkout)

A callback runs local code; an Enqueue schedule admits an independent Job.
These are permanent, distinct kinds, including after unregister. The default
host policy denies Enqueue and configured Run finishes. Install a policy on
the Loom that will declare or dispatch, not a business handler. For example,
with an opened `store` and `ctx`, the following grants only declaration and
automatic delivery of one CAS definition:

```go
calendar := jl.Every("articles.scan", time.Minute)
target := jl.DispatchTarget{
    Queue: "bulk", JobType: "scan", Payload: json.RawMessage(`{"page":1}`),
}
policy := func(_ context.Context, a jl.DispatchAuthorization) error {
    if a.Namespace != "articles" || a.Definition != calendar ||
        (a.Action != jl.DispatchDeclare && a.Action != jl.DispatchAutomatic) ||
        a.Target.Queue != target.Queue || a.Target.JobType != target.JobType ||
        a.Target.DedupKey != "" || a.Target.ConcurrencyKey != "" ||
        !bytes.Equal(a.Target.Payload, target.Payload) {
        return jl.ErrForbidden
    }
    return nil
}
app := jl.New(jl.WithBackend(store), jl.WithDispatchPolicy("articles", policy),
    jl.WithRuntime(jl.RuntimeOptions{SchedulerOnly: true}))

// Run once during provisioning, not unconditionally at every startup.
created, err := app.DeclareSchedule(ctx, jl.ScheduleDeclaration{
    Definition: calendar, Target: target, ExpectedRevision: 0,
})
if err != nil { return err }
_ = created.Revision // retain for the next confirmed change
return app.Start(ctx)
```

- Use [numeric Cron](../spec/v1/README.md#14-schedule-and-schedulerun):
  `*/5 * * * *` every five minutes or `30 0 9 * * 1-5` for weekdays at
  09:00:30. Use `*/N` or `A-B/N` for steps and `*` for unrestricted days.
- Schedule calendars use the [pinned IANA names and rules](../spec/v1/timezone/README.md),
  not the host timezone database. Both interval and Cron definitions
  canonicalize ASCII case and listed links before comparison or policy
  evaluation. For example, `US/Pacific` becomes `America/Los_Angeles`.
  Normalize the allowlist too. Omission defaults to UTC; ambiguous names
  like `CST` are invalid. An unsupported zone or Cron remains visible in
  inventory and produces an `invalid_state_transition` diagnostic when due.
  The scheduler skips only that row. A revision-guarded repair must still
  authorize its original target and spelling as well as the replacement.
- Declarations replace the **whole** definition. Authorize both the observed
  and proposed targets. Pass the current revision to `SetSchedulePaused`,
  `DispatchScheduleNow` and `UnregisterSchedule`; the example policy **does
  not** grant these actions. Automatic ticks coalesce missed occurrences.
  Manual delivery can bypass a schedule pause, not a queue pause on claims.
  Supply a fresh 32-character lowercase hex intent. Reconcile unknown results
  via `ListScheduleDeliveries` on the original authority, never by blindly
  submitting another intent. A receipt confirms admission, not Job success.
- `Start` checks each locally registered callback by ID before publishing
  worker presence or starting any loops, including paused and future callbacks.
  A missing or superseded binding returns a wrapped `ErrInvalidTransition`;
  use `errors.Is`, check the definition and rebind explicitly before restarting.
  A newer revision discovered during a tick emits `ObservedError` and skips
  that callback without stopping other schedules.
- A live callback keeps `RegisterSchedule` and `TriggerScheduleNow`. Drain
  before unregister; use `RegisterScheduleAtRevision` after retirement.
  To migrate a callback to Enqueue, disable and drain it first and use a
  **new ID**. To reverse, stop new deliveries, reconcile already admitted
  Jobs and restore the callback under its own ID and observed revision.
- Built-in schedulers read one indexed page of at most 64 due definitions
  per tick, even if a whole page is busy or unauthorized. CAS supports
  heterogeneous hosts. For leader-mode Enqueue add `WithDispatchLeadership()`
  on every contender, with matching permissions and callback registrations.
  Renewal is independent of page work. The registry and the host policy grant
  different capabilities. Never expose a raw backend as an authorization layer.
- A configured `SubmitRunRequest.OnFinish` is a `*jl.RunFinishPolicy` with
  a standalone `Target` and optional `When: []jl.RunStatus{jl.RunStatusFailed}`.
  Explicitly authorize `jl.DispatchRunFinish`, including `RunType`, `RunQueue`,
  selected states and the exact input, **at submission**. Nil `When` selects
  all terminal states. The store seals each terminal generation with the
  final member, including cancellation or rescue. A match admits a Job with
  `{"input": <private input>, "run": <frozen snapshot>}`. Reopening a dead
  member can create a new generation. Children do not inherit this policy.
  `ListRunFinishes` returns the latest 16 decisions, newest first, with
  decimal generations on JSON boundaries. Target retention is independent.
- Both targets use up to 16 KiB of original UTF-8 JSON (default `{}`),
  priority 0 and three attempts. SDK-only `ConcurrencyKey` is optional;
  only schedules support `DedupKey`. Set `HistoryLimit` on a durable backend
  or use `NewMemoryBackendWithHistoryLimit` (1–1000 finished entries per
  schedule, default 100). Manual IDs suppress duplicates only while retained.
  Unregister preserves the revision, automatic high-water mark and history.

For a read-only inspection use `schedule definitions [--id ID]`,
`schedule deliveries ID [--limit N --cursor CURSOR]` and `run finishes ID`.
The four Enqueue mutations accept **only** a reviewed JSON body on stdin via
`--endpoint` and `JOBLOOM_TOKEN`. The mount must enable writes, authorize
`jl.OpsDispatch` (`ops:dispatch`) at both federation hops and separately
approve the action and target in the host policy. Do not put private input
or credentials in CLI arguments. See the [closed request bodies](../spec/v1/ops.md#dispatch-operations-m9).

```sh
jobloom schedule definitions --id articles.scan --endpoint "$OPS_BASE" --json
jobloom schedule declare --endpoint "$OPS_BASE" --json < declaration.json
jobloom schedule set-paused --endpoint "$OPS_BASE" --json < confirmed-pause.json
jobloom schedule dispatch --endpoint "$OPS_BASE" --json < approved-intent.json
jobloom schedule unregister --endpoint "$OPS_BASE" --json < confirmed-removal.json
```

Declaration input is checked **before** host policy. Each JSON object is
limited to 128 members and every value (including null) to depth 8,
counting the declaration at 0 and `input` at 1. The CLI preserves the
private input's original bytes when normalizing the calendar name.

A conflict needs a new read and confirmation. No Ops action installs a
finish policy or replaces private SDK keys.

## Bounded work and maintenance

All four stores support optional retention. **Nothing is deleted by default.**
Call `loom.Cleanup(ctx, policy)` for a bounded pass or supervise
`loom.RunCleanup(ctx, interval, policy)` separately from the workers. The loop
acquires and renews a separate `maintenance` lease and stops on loss or
error. Alternatively pass `jl.WithMaintenance(interval, policy)` to `jl.New`
to run it under `Start`. Do not automatically retry an ambiguous deletion.
An explicit pass cannot bypass an active maintainer. Set `Workers` to a
positive window to remove deregistered and heartbeat-expired records;
`CleanupReport.Workers` is independent of Job or Attempt counts.

```go
policy := jl.RetentionPolicy{
    Jobs: 7 * 24 * time.Hour, Dead: 30 * 24 * time.Hour,
    Receipts: 60 * 24 * time.Hour, ScheduleRuns: 14 * 24 * time.Hour,
    Limit: 16,
}
report, err := loom.Cleanup(ctx, policy)
```

Use whole milliseconds. A zero window retains that class forever. Receipts
protect the entire job; once removed they can no longer deduplicate submissions.
Runs expire only as complete groups, never just their successful items. The
limit is per class (default 16, at most 64); at most 1024 Run members are
removed per pass. Larger Runs require offline maintenance. Revisit periodically,
not in a tight loop: a bounded scan may return zero before reaching an eligible
record. A Redis sweep never touches a disposable fallback generation.

- For explicit local selection use `jl.WithQueuePolicy(jl.QueuePolicy{
  Strategy: jl.QueueWeighted, Queues: []string{"interactive", "bulk"},
  Weights: []int{3, 1}})`. Choose 1–64 distinct queues. `QueueStrict` always
  starts at the first (later work may starve); `QueueRoundRobin` rotates;
  `QueueWeighted` requires one integer weight (1–64) per queue. Omit weights
  for the first two. Tickets are shared by local slots, not a cluster quota.
  Probe each queue at most once; stop on any error or admission stop. The
  ratio is for continuously eligible claims, not latency or completion time.
  Do not combine a policy with `RuntimeOptions.Queue` or legacy rotation.
  Producer routing is unchanged. Under an explicit policy, `RunOnce` and
  background workers share the local slot limit. If full or draining,
  `RunOnce` returns idle without a probe or ticket. Naming a queue bypasses
  ticket selection, not admission. Legacy unconfigured calls keep their
  existing parallel behavior.
- Pass `jl.WithFairQueues("interactive", "bulk")` to `jl.New` to rotate the
  first queue across local worker slots. `RunOnce(ctx, "", n)` uses the
  rotation too; an explicit queue still targets just that queue. Normal
  priority, per-Run caps and eligibility checks apply inside each queue.
- `loom.EnqueueChunks(ctx, 128, source)` accepts an
  `iter.Seq2[jl.EnqueueRequest, error]` and yields one `([]jl.Job, error)`
  per atomic chunk. Acknowledge or checkpoint the confirmed prefix before
  requesting the next chunk. The whole stream is **not** a transaction.
- Add `jl.WithCacheCoalescing()` beside `jl.WithCache(jl.CachePolicy{TTL: time.Minute})`
  when registering a handler. Each waiting job keeps its own lease, and only
  a confirmed completion can populate the versioned cache key. This is local
  to a Loom and a comparable cache authority, not a distributed lock.

## Optional monitoring

Call `monitor := loom.Monitor()` before starting workers. Repeated calls use
the same per-Loom counters. `monitor.Metrics(ctx)` collects the seven core
Prometheus families plus two local gauges: `jobloom_scheduler_scan_in_progress_seconds`
and `jobloom_scheduler_consecutive_failures`. The first times the current managed
scan, not the sleep between ticks; the second resets after a clean sweep.
Queue depth and schedule lag reflect live storage, not
local events; don't sum those gauges across observers of the same store.
`job.TraceParent` is private input to the handler. For an explicit local
diagnostic only, use `monitor.WithPayloadRedactor(fn).PrivatePayload(job)`.
The default is no output; failed filters cannot fall back to the raw payload.

The optional HTTP handler has its **own** read authorization. The host must
first verify the principal, e.g. by middleware using a private context key:

```go
type verifiedRead struct{} // set only by trusted authentication middleware
authorize := func(r *http.Request, permission jl.Permission) error {
    grant, authenticated := r.Context().Value(verifiedRead{}).(bool)
    if !authenticated {
        return jl.ErrUnauthorized
    }
    if !grant || permission != jl.OpsRead {
        return jl.ErrForbidden
    }
    return nil
}
handler := monitor.HTTPHandler(authorize)
mux.Handle("/api/v1/metrics", handler)
mux.Handle("/api/v1/events", handler)
```

A nil authorizer denies both GETs. The extension does not modify the core
Ops mount. Each SSE client has an independent bounded stream (32 readers
per Loom, 64 pending invalidations per reader). Slow clients can lose updates;
refresh from Ops snapshots after reconnect and periodically. Middleware
wrapping `http.ResponseWriter` should provide `Unwrap()` for flush/deadlines.

To enable outbound alerts, supervise the blocking
`monitor.RunWebhook(ctx, jl.WebhookConfig{Target: endpoint})` separately.
Configure a fixed, deployment-approved HTTPS endpoint; HTTP requires a literal
loopback IP. Enforce egress policy in the host. There is one active sender
per Loom, one POST in flight, a bounded queue, a timeout and no redirects
or retries. Check `monitor.WebhookStatus()` for safe delivery counters.
Cancellation abandons outstanding work. This is not a durable outbox.
