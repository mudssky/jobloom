# JobLoom for Go

A pure-Go job queue, batch runner and scheduler with an optional `net/http`
Ops API. Requires Go 1.24 or later.

## Install in an application

Inside a module with a `go.mod`, choose `go get github.com/mudssky/jobloom/go@v0.1.0`
for Memory or install the SQLite backend and core together:

```sh
go get github.com/mudssky/jobloom/go/backend/sqlite@v0.1.0
```

Save the [SQLite example](examples/reading_sqlite/main.go) as `main.go`
in a new demo module, then run `go run main.go`. See the
[Go API](https://pkg.go.dev/github.com/mudssky/jobloom/go).
The [standalone CLI](https://github.com/mudssky/jobloom/releases/tag/go/v0.1.0)
is optional: `go install github.com/mudssky/jobloom/go/cmd/jobloom@v0.1.0`.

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

## Bounded work and maintenance

All four stores support optional retention. **Nothing is deleted by default.**
Call `loom.Cleanup(ctx, policy)` for a bounded pass or supervise
`loom.RunCleanup(ctx, interval, policy)` separately from the workers. The loop
stops on the first error; do not automatically retry an ambiguous deletion.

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
the same per-Loom counters. `monitor.Metrics(ctx)` collects the seven portable
Prometheus families. Queue depth and schedule lag reflect live storage, not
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
