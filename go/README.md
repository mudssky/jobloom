# JobLoom for Go

A pure-Go job queue, batch runner and scheduler with an optional `net/http`
Ops API. Requires Go 1.24 or later. This guide uses the development checkout;
it does not assume a published module version.

## Run one job

Create a demo directory next to the `jobloom` checkout. Inside the demo:

```sh
go mod init example.org/demo
go mod edit -replace github.com/mudssky/jobloom/go=../jobloom/go
```

Save this as `main.go`:

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"

    jl "github.com/mudssky/jobloom/go"
)

func main() {
    ctx := context.Background()
    loom := jl.New() // in-process Memory; no workers started
    err := loom.RegisterJob("catalog.refresh", func(ctx context.Context, job *jl.Job) error {
        var id int
        if err := json.Unmarshal(job.Payload, &id); err != nil {
            return jl.Permanent(err)
        }
        // Perform an idempotent update for id, honoring ctx.
        return ctx.Err()
    })
    if err != nil {
        log.Fatal(err)
    }
    if _, err := loom.Enqueue(ctx, "catalog.refresh", 42); err != nil {
        log.Fatal(err)
    }
    n, err := loom.RunOnce(ctx, "default", 1)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println(n, "settled")
}
```

Run `go mod tidy`, then `CGO_ENABLED=0 go run .`. Expect `1 settled`.
This counts acknowledged transitions, including retries, not business successes.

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
