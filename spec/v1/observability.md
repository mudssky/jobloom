# Optional v1 operations extensions

[ops-extensions.yaml](ops-extensions.yaml) is a separate OpenAPI 3.1 document.
The core [Ops operations](openapi.yaml) and ordinary clients do not change.
Do not infer extension support from `spec_version`, start a listener, or enable
outbound HTTP on import. Hosts may mount a separate adapter, e.g. on an
internal listener. Do not automatically forward extensions through federation.

## Access and privacy

Both optional GETs are relative to the service mount. Require an explicit
host authorization decision for `ops:read`, even on a local monitor. Reject a
missing authorizer (403), unauthenticated caller (401) or insufficient grant
(403) **before** sampling the store, opening a stream or allocating a subscriber.
Use the [Ops error envelope](ops.md), no-store responses and no cross-origin
grant. Do not accept credentials in query parameters or expose mutations here.

The only public telemetry data are the fields, enums and numeric samples
specified below. Never write payload/result/metadata, free-form diagnostics,
tenant keys, raw URLs, credentials, IDs, message text, phases, or trace headers
to these channels. Use dedicated constructors, not subtraction from raw rows.
An optional host payload redactor is for private local diagnostics only:
pass a detached snapshot, return no data by default or on failure, never fall
back to the original, and never promote its output to these wire formats.
A handler receives the original optional W3C `trace_parent` on its private Job
snapshot. A host may validate it and start a child span there; admission,
retries and clones do not mint or overwrite trace context. Do not require
a tracing or Prometheus runtime in order to run jobs.

## GET /api/v1/metrics

Prometheus text 0.0.4, UTF-8, one final newline. Keep the registry local to a
Loom or explicit monitor. Use **no application labels** in the portable
profile: the scrape target supplies service/instance labels. In particular,
never turn a queue, task or untrusted error string into a label automatically.
The only wire label is the fixed histogram boundary `le`. These are all the
required families:

| Name | Type | Definition |
| --- | --- | --- |
| jobloom_queue_wait_seconds | histogram | Nonnegative time from eligibility (run_at) to the start of the claimed Attempt |
| jobloom_job_duration_seconds | histogram | Nonnegative time from Attempt start to the runtime's confirmed settlement, including retries and cache hits |
| jobloom_queue_depth | gauge | Sum of pending and retry_wait, including delayed work, in the current store view |
| jobloom_schedule_lag_seconds | gauge | Maximum positive lag of enabled, unpaused schedules with a next_run_at, or zero if none |
| jobloom_lease_rescued_total | counter | Number of job and schedule leases recovered by this runtime |
| jobloom_fencing_mismatch_total | counter | Fencing rejections observed by this runtime, not a count of stale owners |
| jobloom_backend_degraded | gauge | 1 for a degraded health snapshot, 0 otherwise |

The optional scheduler progress extension adds **both** of the following
unlabelled gauges to this same scrape. Current SDK monitors emit the pair;
consumers must tolerate older monitors emitting neither. Missing is not zero.

| Name | Type | Definition |
| --- | --- | --- |
| jobloom_scheduler_scan_in_progress_seconds | gauge | Monotonic elapsed seconds of the current managed due-page scan, zero between scans |
| jobloom_scheduler_consecutive_failures | gauge | Number of failed scan attempts since the last clean sweep, initially zero |

Measure each local managed scan from just before the cutoff clock or page
read through inspection and admission. Include waits on storage; exclude
poll sleep, election, one-shot calls and execution of admitted handlers.
An empty page is progress. Count a failed pass once, not individual row
conflicts, ordinary contention, skipped rows, business failures or shutdown.
Keep the count while retrying. Clear it on successful completion of a sweep
that has not skipped past a failed tuple: if a failure left a continuation
cursor, finishing that partial sweep (even with an empty tail) is not proof
of recovery. The next clean sweep can reset it. A failed initial read that
has not advanced the cursor can recover on the first successful empty page.
Do not change cursor, retry, error or leadership behavior to report progress.
Report two zeros when the runtime has stopped or has no local scheduling
role. Each start owns its state; late results from a stopped runtime cannot
affect a restart.
Do not add probes, persistence, queries or dependencies on event delivery.

Both histograms use cumulative buckets `0.01`, `0.1`, `1`, `10`, `60`, `300`
and `+Inf`, plus `_sum` and `_count`. Values are finite, nonnegative; include
zero-initialized counters and histograms. Measure wait using the claim, not a
Job's first-ever start time. Sample gauges at collection; on a required read
failure return a safe 503, not a fabricated zero backlog. Depth and schedule
lag can be shared across processes: do **not** sum them across replicas of the
same authority. Runtime samples are local, not a complete record of direct
backend operations by other clients.

## GET /api/v1/events

Serve UTF-8 `text/event-stream`. Immediately send an SSE comment (e.g.
`: ready\n\n`) so the host can flush headers. Subsequent comments may keep
the stream alive. A data frame is exactly an event name and a closed JSON
invalidation message, followed by an empty line:

```text
event: jobloom
data: {"spec_version":"v1","kind":"job_settled"}

```

The allowed kinds are `job_settled`, `schedule_settled`, `rescued`, `leadership`
and `error`. Settlement events follow the authoritative commit. Do not expose
the local diagnostic channel or consume messages meant for other subscribers.
Bound subscriber count and per-reader buffering. Reject excess subscriptions
with 429. Slow readers may lose events or be disconnected; they must not
block other readers, lease renewal or acknowledgement. Release subscriptions
on disconnect, cancellation and body drop. There is no replay, durable event
ID or exactly-once delivery. Refresh snapshots after reconnect and periodically
even when connected. Use a header-capable stream client for Bearer auth.

## Outbound Webhook

Disabled unless explicitly configured and run by the host. Send one POST
with Content-Type application/json, e.g.
`{"spec_version":"v1","kind":"job_dead","count":1}`. Accept no arbitrary
attributes. Alert inputs:

- `job_dead`: a runtime acknowledgement transitions a Job to dead (count 1).
- `lease_rescued_spike`: a reconciliation pass recovers at least the configured
  positive threshold of job + schedule leases (count = recovered).
- `schedule_consecutive_failures`: the maximum observed consecutive failure
  count across schedules reaches a positive threshold (count = maximum).
- `backend_degraded`: sampled health is degraded (count 1).

The last two are sampled conditions. An explicit polling helper or a supervised
loop may sample them; do not couple alerts to a browser connection. Notify
on first detection, rearm after observing recovery. A failed sample is not
evidence of recovery. These are local, best-effort signals, not a durable outbox.

Use a fixed, deployment-approved absolute HTTPS target; allow HTTP only for
a literal loopback IP. Reject missing hosts, userinfo, query strings and
fragments. No URL may come from an Ops request, event or Job. Enforce network
egress policy at the host. Do not follow redirects, send browser credentials,
retry an uncertain response or log the URL, response body or driver text.
Only 2xx means delivered. Limit concurrency, queue size and request duration;
never wait for delivery under a storage lock or on the worker's critical path.
Allow overload to drop alerts, expose a safe failure indication and provide
bounded cancellation/shutdown. Transport failure never changes a Job result.

## Dispatch signals (M9)

The [dispatch operations](ops.md#dispatch-operations-m9)
add no telemetry routes, labels, event kinds or grants. A committed
Enqueue delivery can invalidate schedule history via `schedule_settled`.
It is not a Job completion. A later failure of the target or an independent
finish Job counts as a Job failure, not a failed ScheduleRun. Exclude
tombstones from lag. Never include dispatch inputs, request IDs, target
IDs or terminal summaries in invalidations, alerts or metric labels.

## Checking compatibility

Validate this document separately from the base OpenAPI contract. With
PyYAML, jsonschema and openapi-spec-validator installed,
`python3 scripts/check-extensions.py` checks the route set, authorization
and closed event shapes. It also validates the core governance and dispatch operations
and their grants, without exposing them as telemetry routes.
These are static checks, not SDK results.
To verify a real implementation, the host test may use a new, empty
`JOBLOOM_MONITOR_EVIDENCE` directory. Write only sanitized samples there:
`metrics.txt` (an authenticated scrape), `events.sse` (one complete prefix
including the initial comment and a data frame) and `alert.json` (one
received webhook). Never store headers or connection details. Check them
with `python3 scripts/check-extensions.py --samples DIR`. Add
`--require-progress` for current SDKs; without it a complete legacy scrape
is also valid. This is in addition to native failure, slow consumer and
authorization tests.

## Job checkpoints (M10)

Steps do not add a new telemetry route or change the closed event
vocabulary. No step identity, label, result, callback text or diagnostic
payload in metrics, invalidations, Webhooks or logs. Use only the
[reviewed read projection](ops.md#step-timeline-m10) for the timeline.
