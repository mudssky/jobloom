# JobLoom for TypeScript

Independent ESM entry points. Importing the client or Worker does not open a listener,
start a worker, install signal handlers, or load a database driver.

## Install in an application

In your application, install the [npm package](https://www.npmjs.com/package/jobloom):

```sh
npm install jobloom@0.8.0
```

Node.js 22.16+ includes SQLite. Save the following as `reading.mjs` and
run `node reading.mjs` from an empty demo directory. The Worker and
database drivers belong on the server, not in a browser bundle.

```js
import { JobLoom } from 'jobloom/worker'
import { SQLiteBackend } from 'jobloom/sqlite'

const backend = await SQLiteBackend.open({ path: 'reading.db', autoMigrate: true })
try {
  const app = new JobLoom({ backend })
  app.registerJob('article.reading_time', ({ payload }) => {
    const characters = Array.from(payload.body).length
    return { title: payload.title, seconds: Math.ceil(characters / 5) }
  })

  const { job } = await app.enqueue('article.reading_time', {
    title: '海边散步',
    body: '清晨的海风吹过松林，小路的尽头是一片蓝色的大海。',
  })
  await app.runOnce()

  const saved = await app.backend.getJob(job.id)
  if (saved.status !== 'completed') throw new Error('Job did not complete')
  console.log(`${saved.status} | ${saved.result.title} | ${saved.result.seconds} s`)
} finally {
  await backend.close()
}
```

Expect `completed | 海边散步 | 5 s`. The queue stays in `reading.db`.
In a long-running application open the store once and close it after
workers have drained. PostgreSQL and Redis drivers are optional peers.

## Run a local job

In a **source checkout** start in `ts/` with Node.js 22.16+ and npm:

```sh
npm ci --ignore-scripts
npm run build
node examples/reading_sqlite.mjs
```

If using the website ZIP, the SDK is already compiled: just run the last
line next to `START-HERE.md`. The [SQLite example](https://github.com/mudssky/jobloom/blob/main/ts/examples/reading_sqlite.mjs)
creates `reading.db`, estimates reading time and retrieves the stored result.
Expect `completed | 海边散步 | 5 s`. For no file at all, run the
[Memory example](https://github.com/mudssky/jobloom/blob/main/ts/examples/basic.mjs) with `node examples/basic.mjs`.

## Publish an article, index it later

Start `node examples/publish_server.mjs`, open the loopback address and
submit the form. This [local HTTP host](https://github.com/mudssky/jobloom/blob/main/ts/examples/publish_server.mjs) saves
one article and returns a status link after admitting a job to `articles.db`.
Run `node examples/index_worker.mjs` in another terminal **in the same
directory**. Check the [worker](https://github.com/mudssky/jobloom/blob/main/ts/examples/index_worker.mjs) output,
refresh the status and inspect `search-index.json`. The worker stays up for subsequent posts. Stop both processes with
Ctrl+C. Keep this demo local; its file write and admission are not atomic.

## Ops client — `jobloom`

Zero runtime dependencies. Use Web Fetch and JSON module imports (Node
20.10+ or a compatible browser/bundler). The package root is a management
client, not a Worker.

```ts
import { JobLoomOpsClient } from 'jobloom'

const ops = new JobLoomOpsClient('/_jobloom') // browser; use a full URL on a server
const { jobs, next_cursor } = await ops.listJobs({ status: 'dead', limit: 20 })
```

Use one client per service, behind a trusted host mount. Keep service-specific
upstream credentials in the server, never in a browser bundle. The transport
does not follow redirects or retry writes. On an `outcome_unknown` error inspect
the original service before repeating the action. Treat tokens and attempt
ordinals as decimal strings.

Use `await ops.listJobSteps(jobId)` for a read-only, unpaged timeline.
`present: false` means absent or cleaned; `present: true, steps: []` means
the Job is retained but has no checkpoints. A 404 may mean an older host.
A reuse receipt marks a stored hit, not successful completion. Only
allowlisted labels, ordinals, byte counts, attempt numbers and timestamps
are visible, never keys or results. The client rejects malformed,
oversized or cross-Job replies rather than rendering partial data.

For governed services, use `listQueuePauses({ queue })`,
`pauseClaims({ queue, job_type })` and `resumeClaims(...)`. Omit `job_type`
for the queue itself. `previewDeadJobs` lists only standalone deaths; its
optional `finished_from` and `finished_before` form a half-open UTC millisecond
window. After explicit review, submit **only** selected `{ id, fencing_token }`
pairs to `replayDeadJobs({ targets, max_per_second: 10 })`. Inspect every
result. A later death invalidates the previous token. `expireJobs({ limit: 16 })`
settles waiting work; it never deletes history. An older service may return
404. Never fall back to an ID-only retry.

Dispatch-aware services also expose `listScheduleDefinitions({ id })`,
`listScheduleDeliveries(id, { limit: 20 })` and `listRunFinishes(runId)`.
The last two separate the immutable admission decision from the current
`job_status`: a receipt can say `enqueued` while its Job is `dead`, or
retain its `job_id` with a null status after cleanup. A `skipped` finish
has no associated Job. Keep `terminal_generation` as a decimal string.
On older services continue using `listSchedules()` and `listScheduleRuns(id)`;
missing extensions are not empty histories or permission to retry a write.

For schedule editors, `scheduleTimezones` is a sorted list of canonical
names. `normalizeTimezone(name)` resolves supported aliases and ASCII case
or returns `undefined` for unknown names. The root imports the name catalog
only, not calendar rules. `validDispatchInputShape(input)` checks a parsed
declaration's input object: at most 128 members per object, depth 1 for
`input`, depth 8 maximum including array elements, scalars and nulls. It
does not replace server-side checks on the original bytes, duplicate keys,
sensitive content or host authorization.

## Async runtime — `jobloom/worker`

Use Node 22+ or Bun with Web Crypto, Fetch and AbortSignal. Only non-UTC
Cron needs the packaged transition table, loaded on first use. The default
backend is **isolated, volatile Memory**. Keep a reference
to the same backend when sharing it between producers, a Worker and Ops.
The host owns the backend's lifetime.

```ts
import { JobLoom, MemoryBackend, RetryAfter } from 'jobloom/worker'

const backend = new MemoryBackend()
const app = new JobLoom({ backend, serviceName: 'catalog', concurrency: 4 })
app.registerJob('fetch', async (job, { signal, heartbeat }) => {
  await heartbeat('reading')
  signal.throwIfAborted()
  // Replace with an idempotent async operation; pass signal to fetch or other I/O.
  if (job.attempts === 1) throw new RetryAfter(1000)
  return { processed: true }
}, {
  retry: { maxAttempts: 3 },
  rateLimit: { resource: 'origin', maxConcurrency: 2, minStartIntervalMs: 100 },
  cache: { ttlMs: 60_000 },
})

await app.registerSchedule({ id: 'refresh', cronExpr: '*/5 * * * *', timezone: 'UTC' }, async () => {
  await app.enqueue('fetch', { item: 'recent' }, { dedupKey: 'recent', cacheKey: 'v1:recent' })
})
await app.triggerScheduleNow('refresh') // await completion, do not advance cron
await app.runOnce()                   // one slot; counts acknowledged attempts
const batch = await app.submitRun({
  taskType: 'fetch', runConcurrency: 2,
  items: [{ itemKey: 'a', payload: { n: 1 } }, { itemKey: 'b', payload: { n: 2 } }],
})
```

- Register before `start`. Pass an `AbortSignal` to `await app.start(signal)`,
  or retain the returned promise and `await app.stop()` from a host lifecycle
  hook. Shutdown stops new claims and allows callbacks to drain until
  `shutdownTimeoutMs`. Lease loss aborts the callback's signal; abort cannot
  undo an external side effect. Never block the event loop with CPU work.
- Await registration and supervise the `start()` promise. It checks local
  callback revisions before advertising the worker or starting the loops.
  A missing or replaced definition rejects with `invalid_state_transition`,
  even when paused or not yet due. Review the definition and rebind before
  restarting. A later conflict is observed without consuming the occurrence
  or blocking the rest of the page.
- For a local startup signal pass `app.start(signal, onStarted)`. The optional
  callback runs once after preflight and loop launch, including in scheduler-only
  mode. It is not awaited; callback failures go to error observation. Race a
  fresh notification against exit, cancellation and a startup deadline, then
  keep supervising exit. Startup does not guarantee leadership or worker presence.
- The default queue is `default`; concurrency defaults to one and the lease
  to 30 seconds. Automatic renewal continues independently of progress calls.
  A handler receives a detached, private Job snapshot. Return JSON or no
  result; throw `PermanentFailure` to bypass retries. Opt-in rate gates are
  local to a runtime, not cluster quotas. A cache hit skips the handler but
  still settles a fenced Attempt. Only explicit, versioned cache keys are used.
- `enqueueBatch` is strict and atomic. `submitRun` creates one homogeneous
  batch; `rerunFailed(id)` and `backend.cloneRun(id)` create independent
  children. A matching `submissionId` reuses its retained receipt; `dedupKey`
  only covers active work in the same queue. Do not use a sleep or a lease
  alone to implement exactly-once external actions.
- Domain fields are camelCase; internal timestamps are UTC Unix milliseconds.
  Use JSON values, not executable objects or class instances. Represent large
  application IDs as strings. Ops uses snake_case, UTC RFC 3339 timestamps and
  exact decimal-string fencing tokens. A selected Job already at the signed
  64-bit maximum rejects the whole claim. Cancellation still revokes ownership
  and marks the active Attempt lost, without wrapping that token.

### Checkpoint one Job across attempts

Use `context.step(key, fn, options?)` for expensive work whose result fits
in a small JSON value. Pass a **function**, not an already running Promise.
The following example simulates a retry after one successful step:

```ts
let calls = 0
app.registerJob('index', async (job, context) => {
  const summary = await context.step('summarize@v1', async () => {
    context.signal.throwIfAborted()
    calls++
    return { words: 420 } // replace with your expensive operation
  }, { label: 'Summary' })
  if (job.attempts === 1) throw new RetryAfter(0)
  return summary
})
const { job } = await app.enqueue('index')
await app.runOnce({ limit: 2 })
const timeline = await app.listJobSteps(job.id) // calls === 1 on an otherwise empty queue
```

- Choose a stable, case-sensitive key such as `summarize@v1`: an ASCII
  letter, up to 47 letters, digits, dots, hyphens or underscores, then
  `@v` and 1–9 decimal digits without a leading zero. Change the version
  when inputs, meaning or the output type change. Both versions count.
  Await each step. Recursive or overlapping calls with one key in the same
  handler fail immediately. A hit returns a fresh decoding without calling
  the function. Never keep the context after the handler returns.
- A saved `null` is a hit. Return portable JSON (depth ≤16, root 0,
  well-formed strings and safe integers only); use strings for decimals
  and large IDs. `undefined`, cycles and executable objects are invalid.
  Never store credentials. Limits: 32 keys per Job, 4096 UTF-8 bytes per
  result and 16384 total, including JSON quoting. Invalid values fail with
  `invalid_argument`; a full archive fails with `invalid_state_transition`.
  These are storage limits, **not** a bound on callback invocations.
- A failed or cancelled callback does not commit. A crash after an external
  effect but before commit can repeat that effect: send a downstream
  idempotency key derived from Job ID and versioned step key. A lost commit
  reply is `outcome_unknown`, not permission to retry the effect. Reconcile
  by calling the same step on the original authority under a live lease.
  A confirmed commit refusal (capacity or conflict) propagated out of
  the handler sends the Job to `dead` with `invalid_state_transition`.
  Failed lookups and uncertain writes instead reject `runOnce` without
  settlement. Callback exceptions retain the normal retry policy.
- Same-Job retry, rescue and in-place dead replay preserve confirmed results.
  Clones, failed-item reruns and other new Jobs start empty. Checkpoints have
  no separate TTL; [cleanup](#explicit-retention) removes them with the Job.
  Memory is process-local. Use SQLite, PostgreSQL or fail-closed Redis for
  durable handoff. An explicit `fallback_memory` handle rejects all step
  operations, even while online.
- Ordinary handlers do not access step storage. Third-party adapters may
  implement `StepReader` independently of `StepStore`. Both owner methods
  (`loadStep` and `commitStep`) are required before a callback can run;
  reads of private results also need a valid writer lease because they
  record reuse. Do not expose either owner operation over HTTP.

### Declarative schedules and independent finish Jobs

Use [numeric Cron](../spec/v1/README.md#14-schedule-and-schedulerun):
`*/5 * * * *` every five minutes or `30 0 9 * * 1-5` for weekdays at
09:00:30. Use `*/N` or `A-B/N` for steps and `*` for unrestricted days.
The browser-safe `validCronExpression(expr)` checks syntax, not whether
the date can occur.

All calendars use the packaged [IANA catalog and rules](../spec/v1/timezone/README.md)
instead of the host's ICU or system zone database. Omit `timezone` for UTC.
Do not trim names or supply ambiguous abbreviations such as CST. Aliases
normalize before registration, policy checks and receipt comparison.
Intervals keep their elapsed-time cadence. Cron skips missing wall times
and uses only the first occurrence of repeated ones. Roll out a catalog
update to all calendar writers together; reads do not rewrite old rows.
An unsupported stored zone or Cron remains visible in Ops. Its due entry emits an
`invalid_state_transition` observation without firing or blocking the rest
of the page. To pause or retire an affected Enqueue, review the current
revision and authorize the original spelling. To replace it, also authorize
the proposed canonical spelling.

Keep `registerSchedule` for a local callback. To admit a Job without
running application code on the scheduler, use a **different ID** and
provide an explicit, fail-closed host policy. A dispatcher needs no local
Job handlers. For example, given one trusted backend:

```ts
const dispatcher = new JobLoom({
  backend, schedulerOnly: true, dispatchNamespace: 'catalog',
  authorizeDispatch: ({ namespace, id, mode, intervalSeconds, target }) =>
    namespace === 'catalog' && id === 'refresh-bulk' && mode === 'cas' && intervalSeconds === 60 &&
    target.queue === 'bulk' && target.jobType === 'fetch' && target.payloadJson === '{"page":1}' &&
    !target.dedupKey && !target.concurrencyKey,
  authorizeFinish: ({ namespace, queue, taskType, target }) =>
    namespace === 'catalog' && queue === 'default' && taskType === 'fetch' &&
    target.queue === 'reports' && target.jobType === 'summarize' && target.payloadJson === '{}' &&
    !target.concurrencyKey && !target.when,
})

// Explicit administrative create, not something to replay on every startup.
const def = await dispatcher.declareSchedule({
  id: 'refresh-bulk', expectedRevision: 0, intervalSeconds: 60,
  target: { queue: 'bulk', jobType: 'fetch', payload: { page: 1 } },
})
const requestId = crypto.randomUUID().replaceAll('-', '')
const receipt = await dispatcher.dispatchScheduleNow(def.id, def.revision, requestId)
const run = await dispatcher.submitRun({
  taskType: 'fetch', items: [{ itemKey: 'chapter-1' }],
  onFinish: { queue: 'reports', jobType: 'summarize' },
})
// Other Workers claim from bulk, default and reports. These are independent reads.
console.log(receipt.outcome, await dispatcher.listRunFinishes(run.id))
```

- Check the policy's `action`, `subject`, namespace and exact target for
  each permission your application grants. Replacement checks both current
  and proposed definitions. Use `payload` or the original `payloadJson`
  (at most 16 KiB UTF-8); represent large application IDs as strings.
  Targets start at priority 0 with a budget of 3. A Schedule's optional
  `dedupKey` may reuse a compatible active Job without promoting it.
  Otherwise Jobs may overlap; use a shared `concurrencyKey` and a resource
  limit of one to serialize their starts.
- `setSchedulePaused(id, revision, true)` preserves the cursor. Manual
  dispatch can bypass that pause and never advances the cursor. Use one
  fresh 32-character lowercase hex request ID per intent. A repeated ID
  for the same live revision returns its retained receipt. On uncertainty,
  inspect the original store before any retry: history cleanup ends this
  protection. `unregisterSchedule(id, revision)` preserves a tombstone,
  Jobs and retained history. Recreate only with the tombstone revision
  from `listScheduleDefinitions(id)`. Kind cannot change. For a previously
  retired callback use `registerSchedule(def, handler, { expectedRevision })`
  even when rebinding. Drain any active callback before retirement.
- `tick()` inspects one due page (`schedulePageSize` 1–64, default 64).
  A full page continues next tick at the same cutoff, even after zero
  admissions. Use `start(signal)` for ongoing dispatch or call `tick()`
  regularly and `stop()` to release leadership. Use CAS for different
  callback sets. Set `dispatchLeader: true` to contest leader-mode Enqueue;
  all contenders must cover the same targets and leader callbacks.
- A configured Run seals one snapshot per terminal generation. A matching
  finish enqueues an independent Job carrying `{ input, run }`; it is not
  a member. Optional `when: ['completed', 'partial_failed']` selects outcomes;
  omission selects all. No dedup keys for finishes. Admission is authorized
  once at submission. In-place member retry can reopen the Run and yield
  another generation; clones and failed-only reruns do not inherit the policy.
  Only the latest 16 snapshots are retained with the source Run. Cleanup
  does not cancel the follow-up Job. Make external effects idempotent.
  Custom backends must explicitly advertise `supportsRunFinish: true` only
  if submission and **every** settlement path honor the atomic policy.
  Providing a read-only history method is not sufficient.

### Shared claim controls and time bounds

```ts
await app.pauseQueue('bulk')
await app.pauseJobType('bulk', 'fetch')
await app.setResourceLimit({ resourceKey: 'origin', maxConcurrency: 2 })
await app.enqueue('fetch', {}, {
  queue: 'bulk', concurrencyKey: 'origin', dedupKey: 'recent',
  executionTimeoutMs: 15_000, expiresAt: await backend.now() + 60_000,
})
await app.resumeQueue('bulk') // fetch is still paused
await app.resumeJobType('bulk', 'fetch')
```

- Pauses are idempotent, allow admission and leave in-flight work, other
  scopes and Run controls untouched. Inspect them with `app.listQueuePauses()`.
- SQL claims reconsider current priority on each call. A bounded probe may
  skip whole closed resource streams; reopening a gate, resuming a Run or
  making a higher-priority Job due is not hidden by a prior scan cursor.
- An upstream 429 may justify `await app.cooldownResource('origin', 5000)`.
  This explicitly extends a configured resource's shared deadline, even
  without a minimum interval. A Job's `RetryAfter` does not. Replacing the
  limit with an omitted or zero `minIntervalMs` clears only ordinary pacing;
  a live cooldown prevents deletion.
- Both time bounds apply to standalone, batch/chunk and Run item inputs.
  `executionTimeoutMs` (1–86400000) starts at reservation on **each**
  Attempt, including time waiting on a local gate or cache. Pass the handler
  signal to I/O. Cancellation is cooperative; late results are discarded.
  `expiresAt` gates starts only and must follow both now and `runAt`.
  Expiry cannot interrupt a running Attempt or refresh a replay or child.
  The rescue loop performs bounded expiry even without registered handlers.
  A maintenance-only host can call `await app.expireJobs(16)` directly.
- SDK-only lookup `app.getJobByDedupKey(queue, key)` returns the active Job or
  `undefined`. To cancel that exact owner pass its original `id` and
  `fencingToken` to `app.cancelByDedupKey(queue, key, id, fencingToken)`.
  Never look up and cancel a replacement on a failed comparison.
- SDK replay uses camelCase: `app.previewDeadJobs({ queue })` and
  `app.replayDeadJobs({ targets: [{ id, fencingToken }], maxPerSecond: 10, signal })`.
  Up to 100 unique targets are validated before the first write. The rate
  is per request, not cluster-wide. Aborting stops future starts, not an
  already submitted operation. Reconcile uncertain outcomes before acting.

### Optional throughput policies

```ts
import { JobLoom, MemoryBackend, type EnqueueRequest } from 'jobloom/worker'

const backend = new MemoryBackend()
const app = new JobLoom({ backend, fairQueues: ['interactive', 'bulk'], concurrency: 4 })
app.registerJob('fetch', async job => ({ fetched: job.itemKey ?? null }), {
  cache: { ttlMs: 60_000, coalesce: true },
})

async function ingest(source: AsyncIterable<EnqueueRequest>, signal: AbortSignal) {
  let confirmed = 0
  for await (const jobs of app.enqueueChunks(source, { chunkSize: 128, signal })) {
    confirmed += jobs.length // checkpoint the confirmed prefix here
  }
  return confirmed
}
```

- Instead of a single worker `queue`, choose 1–64 distinct `fairQueues`.
  Worker slots share a local rotating cursor, probing each queue at most
  once per empty sweep. Normal priority, supported-type and Run limits apply
  inside each queue. No cluster quota or fairness within one queue is implied.
  Set the destination queue explicitly on submissions; `runOnce({ queue })`
  can override rotation for one pass.
- Alternatively use `queuePolicy: { strategy: 'weighted', queues: ['a', 'b', 'c'], weights: [3, 2, 1] }`
  instead of `queue` or `fairQueues`. With continuous eligible backlog,
  slots start at a, a, a, b, b, c in ticket order. Use one integer weight
  (1–64) per queue. Omit weights with `round_robin` or `strict`; strict
  always starts at the first queue and may starve later ones. Each free
  slot probes distinct queues once at most, skips ineligible queues and
  stops on the first reservation, cancellation or storage error. An
  explicit one-shot queue does not spend a ticket. This is local claim
  selection, not a completion order or CPU-time guarantee.
- `enqueueChunks` consumes a sync or async iterable of standalone requests.
  Each 1–1024-item chunk is atomic, not the stream. It does not prefetch the
  next chunk before your loop advances. Cancel the producer with the same
  signal. Reconcile ambiguous writes with receipt IDs on the original store;
  never resubmit a whole stream blindly. Redis's 8 MiB limit is per chunk.
- Cache coalescing is off by default. When enabled, a fill is serialized
  within one runtime per cache authority and explicit versioned key, not
  per task type. Namespace keys by application, tenant and input version.
  Waiting Jobs renew independent leases, check the cache after admission and
  settle independently. Only a confirmed completion can publish a result;
  failures and cancellations allow the next waiter to try. Jobs without
  a key or cache (including local Redis fallback) bypass coalescing.

### Explicit retention

All four concrete backends implement the separate `RetentionStore` capability.
No physical deletion runs by default. A host can issue a single pass, for example:

```ts
const day = 86_400_000
const { jobs, runs, scheduleRuns, workers } = await backend.cleanup({
  jobsMs: 7 * day, deadMs: 30 * day, receiptsMs: 60 * day, scheduleRunsMs: day, workersMs: day, limit: 16,
})
```

Omitting a window or specifying zero retains that class indefinitely.
Enabled windows are integer milliseconds up to 315360000000. Receipted
Jobs require **both** windows to expire; choose a receipt window longer than
any retry or reconciliation horizon. Deletion ends submission idempotency.
Cleanup removes terminal Jobs with their Attempts and checkpoints, eligible whole
Runs with their members, and finished schedule history independently. Run
members age from the later of Job and Run finish times. A protected member
keeps the entire group. Cloned children are independent. The per-class
limit is 1–64 units (default 16), with at most 1024 Run members per pass.
Larger Runs require offline administration. `jobs` includes removed members.
A short or empty result does not prove exhaustion; schedule another bounded
pass later. Read-only handles reject maintenance. Redis cleanup always uses
the remote script, never local fallback. An ambiguous reply is not a count.

To opt in during `start()`, pass
`maintenance: { intervalMs: 60000, policy: { workersMs: 86400000, limit: 16 } }`
to a writable `JobLoom`. The optional `ttlMs` must cover at least three
intervals. Only the live `maintenance` lease may delete during its term;
this lease is independent of the scheduler. A pass never overlaps the next
or loops to exhaust a backlog. An uncertain deletion stops the automatic
loop until reconciliation and restart. `workersMs` ages from the recorded
expiry (deregistration sets expiry to now); removing presence never revokes
an Attempt. Use `heartbeatWorker` to patch a registration: omit fields to
retain them, send `[]` to clear lists and `metadata: null` to clear metadata.

## Fetch server

```ts
import { createFetchHandler } from 'jobloom/worker'

// The surrounding host authenticates reads. Mount this function on its router.
const handle = createFetchHandler(app, { mount: '/_jobloom' })
const response = await handle(new Request('https://example.test/_jobloom/api/v1/health'))
```

The handler serves the [Ops v1 routes](../spec/v1/ops.md) relative to the mount. A trusted
local read mount needs no registered handlers. Use `createReadOnlyHandler(
reader, health, options)` to give the adapter only the reader capability.
For a remote mount, configure `authorize(request, permission)` or protect
reads at the host. Return `true` for a verified grant, `'unauthorized'` for
missing/invalid credentials, or `false` for insufficient scope.

POST additionally requires `writes: true` and an explicit authorizer. Check
`ops:read`, `ops:control`, `ops:replay`, `ops:maintenance` and `ops:dispatch` independently; cookie-authenticated
hosts must enforce CSRF protection. Phase and error labels are omitted unless
explicitly reviewed and included in `publicLabels`. A step label also needs
this allowlist; otherwise the timeline returns `label: null`. Only
`GET /api/v1/jobs/{id}/steps` is supported (`ops:read`, no query).
Run Now accepts a manual
execution (HTTP 202); keep the host event loop alive and poll the schedule
history for its terminal result. A successful batch retry response contains
one outcome **per ID**, not a promise that every job succeeded.

Enqueue writes require **both** `ops:dispatch` and the application's
`authorizeDispatch` policy. The Ops client sends snake_case requests with
`expected_revision` to `declareSchedule`, `setSchedulePaused`,
`unregisterSchedule` and `dispatchScheduleNow`. Supply a full non-sensitive
`input` object for declaration; only the trusted SDK may set business keys.
On conflict reload and confirm before replacing. Manual dispatch returns
HTTP 200 for a receipt, not a callback or a completed Job.

### Optional authenticated monitoring

```ts
import type { MonitorFetchOptions, WebhookConfig } from 'jobloom/worker'

const monitor = app.monitor() // start collecting local runtime observations
function mountMonitor(authorize: NonNullable<MonitorFetchOptions['authorize']>) {
  return monitor.createFetchHandler({ mount: '/internal', authorize })
}
function superviseAlerts(config: WebhookConfig, signal: AbortSignal) {
  return monitor.runWebhook(config, signal) // await this in a separate host lifecycle task
}
```

- Mount the returned Fetch handler separately from Ops. Only GET
  `/api/v1/metrics` and `/api/v1/events` relative to its mount are accepted.
  An explicit `ops:read` grant is mandatory for **both**, including on a
  local listener. No query credentials, CORS grant, extra mutation or
  automatic forwarding through federation. Mounting it never starts alerts.
- `monitor.metrics()` emits the seven core v1 Prometheus text families with no
  application labels. Claim wait, confirmed duration, rescues and rejected
  fencing proofs are runtime-local. Depth and schedule lag are live store
  gauges; do not sum the same authority across replicas. Failed required
  reads reject the scrape (HTTP 503), not a zero backlog.
- Two additional unlabelled gauges track local managed scheduling:
  `jobloom_scheduler_scan_in_progress_seconds` times the current due page
  through admission, excluding election, sleep, manual ticks and handlers.
  `jobloom_scheduler_consecutive_failures` counts failed passes until a
  clean sweep, including an empty one. Finishing a partial sweep after a
  failed admission does not clear it. Both are zero when stopped or without
  a scheduling role. Older monitors may omit both; missing is not zero.
- SSE sends a ready comment and best-effort invalidations, not diagnostics
  or durable history. Up to 32 readers per runtime, 64 frames per reader;
  slow clients can miss hints. Refresh snapshots periodically and after
  reconnect. Pass through request cancellation and cancel abandoned response
  bodies. Use a header-capable streaming client for Bearer credentials.
- Only a supervised Webhook loop sends outbound POSTs. Supply a fixed
  deployment-approved HTTPS `target` (HTTP only for a literal loopback IP),
  without credentials, query or fragment. Enforce egress policy at the host.
  Dead Jobs and rescue spikes (default 10 leases per pass) trigger alerts.
  Schedule failures (default 3 consecutive) and degraded health alert on
  first detection and rearm after observed recovery. Sampling defaults to
  30 seconds. One in-flight delivery, 64 waiting and 5 seconds per request
  by default. No redirects, credentials or retries. Inspect
  `monitor.webhookStatus()` for failures and drops. Abort the signal and
  await the loop before closing storage; queued alerts may be abandoned.
- Handlers can validate the original `job.traceParent` and start a child span
  there. No tracing or metrics driver is required. For private local diagnostics
  only, `await monitor.privatePayload(job, redactor)` passes detached JSON to
  the host filter. Missing, failing or invalid filters yield `undefined`.
  Neither the filter nor its output participates in public telemetry.

## Optional SQL storage

Import only the adapter you need. The SQLite and PostgreSQL subpaths share
the v1 tables, exact decimal-string ordinals, migration checksums and UTC
timestamps with the other SDKs. Always await `close()` **after** draining
workers. Opening without `autoMigrate` verifies an existing namespace.
Setting `autoMigrate: true` permits initialization or an additive upgrade
through SQL 0006; unversioned tables, unknown revisions and checksum drift
are not adopted. This is a [namespace cutover](../spec/v1/README.md#step-cutover-m10),
not a rolling upgrade. Drain and stop **all** old writers, fence their
connections, reconcile uncertain operations and back up before upgrading.
An opening-time check cannot evict an already connected legacy worker.
Verify prior history and compatible handlers before resuming. No steps
are synthesized for old Jobs. For rollback stop all writers again and
restore a matched backup, reconciling admissions and external effects
since that backup. Disabling a handler does not undo the migration.

### SQLite — `jobloom/sqlite`

Use Node **22.16+** (`node:sqlite`) or Bun **1.4+** (`bun:sqlite`, tested
with 1.4.5), with SQLite 3.37+ and worker threads enabled. No external driver
is needed. Supply a local file path, not a connection URL. Managed connections
run on a dedicated thread, with foreign keys enabled, WAL for files and
a default 5-second busy timeout. Use `preserveJournalMode: true` for a
host-owned file whose journal mode must not change. SQLite is single-host.

```ts
import { SQLiteBackend } from 'jobloom/sqlite'
import { JobLoom } from 'jobloom/worker'

const db = await SQLiteBackend.open({
  path: 'catalog.db', autoMigrate: true, naming: { tablePrefix: 'catalog_' },
})
try {
  const app = new JobLoom({ backend: db })
  await app.enqueue('fetch', { item: 'recent' })
} finally {
  await db.close()
}
```

### PostgreSQL — `jobloom/postgres`

Install the optional `pg` peer (8.23.1+, compatible 8.x). Pass a server-side
PostgreSQL URL, not a browser credential. Use a dedicated schema or prefix;
identifiers must be lowercase ASCII letters, digits and underscores, must
not start with a digit and must fit the 63-byte limit including index names.
Both adapters default to prefix `jobloom_`. SQLite ignores `schema`.

```ts
import { PostgresBackend } from 'jobloom/postgres'

const db = await PostgresBackend.open({
  dsn: process.env.DATABASE_URL!, naming: { schema: 'catalog', tablePrefix: 'jobs_' },
  autoMigrate: true,
})
try {
  await db.enqueue({ jobType: 'fetch', payload: { item: 'recent' } })
} finally {
  await db.close()
}
```

Concurrent claimers use `FOR UPDATE SKIP LOCKED` and reserve Run slots
before locking members. Scheduler leadership uses expiring durable generations
rather than a session advisory lock. Dispatch still checks the current
generation and occurrence CAS at the database. There is no implicit Worker,
LISTEN session or HTTP server. Opt in with `listen: true` on a writable
session-affine endpoint, **not** a transaction pool. Compatible handles
share one dedicated session per database, credentials, security settings
and physical namespace. Hints are delivered only on commit and carry no
business data. The default fallback poll is 2 s with `listen: true`, 1 s
otherwise; an explicit `pollIntervalMs` takes precedence. Polls and
heartbeats remain active across reconnects. Closing
the last listening handle releases the session; the function returned by
`app.onConfigChange(namespace, callback)` removes that callback.

### Host transactions and readers

Both adapters expose `await db.enqueueInTx(connection, request)` for a
**caller-owned transaction already in progress** on the same database and
namespace. Use a native `DatabaseSync` or Bun `Database` after `BEGIN`,
or a checked-out `pg.Client` / `PoolClient` after `BEGIN`. Await each call
before issuing other statements on that connection. Do not pass a pool.
The SDK does not configure, commit, roll back, retry or release the borrowed
connection. On `SQLiteBusyError` with `sqliteCode === 'SQLITE_BUSY_SNAPSHOT'`,
the host must restart the entire transaction, including its business writes.
Managed SQLite writes instead retry busy failures with a bounded backoff.
An ambiguous commit is `outcome_unknown`, not a safe retry.

Set `readOnly: true` (mutually exclusive with `autoMigrate`) for an inspection
handle. A read-only SQLite file is opened natively read-only; PostgreSQL
reads use `BEGIN READ ONLY`. Pair either with `createReadOnlyHandler`.

## Optional standalone Redis — `jobloom/redis`

Install `@redis/client` (5.12.5+, compatible 5.x). Requires **standalone
Redis 7+** with Lua scripting; Redis Cluster is not supported. Configure
an isolated prefix, appropriate persistence and a no-eviction policy.
Use a server-side `redis:` or `rediss:` URL with an optional database
number, without query parameters or a fragment.

```ts
import { RedisBackend } from 'jobloom/redis'
import { JobLoom } from 'jobloom/worker'

const db = await RedisBackend.open({
  url: process.env.REDIS_URL!,
  keyPrefix: 'catalog',
  fallback: 'fail_closed', // default
})
try {
  const app = new JobLoom({ backend: db })
  await app.enqueue('fetch', { item: 'recent' }, { submissionId: 'catalog:refresh:42' })
} finally {
  await db.close()
}
```

- Governed, dispatch and step prefixes require `fail_closed` on **every** client. Use a fresh
  prefix or follow the [offline barrier](../spec/v1/redis-model.md#step-layout-0004-m10)
  for layouts 0001–0003: with writers fenced, call
  `await RedisBackend.upgradeStorage(options, 16)` for one bounded page.
  Repeat confirmed pages until `done` is true and `version` is `0004`;
  zero inspected is not completion. Reconcile a lost reply before resuming.
  A normal open, including read-only, never upgrades a legacy prefix.
- Remote operations use the packaged Lua dispatcher. An atomic Run or batch
  accepts up to 1,024 jobs and the encoded request must fit in 8 MiB. An
  individual claim accepts up to 256 jobs. `historyLimit` defaults to 100
  finished executions per schedule; `attemptLimit` defaults to 20 attempts
  per job. A retention cap never resets a fencing token.
- Transport-level reconnect/replay and offline queueing are disabled. Only a
  definitive `NOSCRIPT` response permits switching from `EVALSHA` to `EVAL`.
  If a response is lost, `outcome_unknown` means the script may have applied.
  Inspect the **original** authority and reconcile using the original
  `submissionId`; do not submit another copy elsewhere.
- Explicit `fallback: 'fallback_memory'` is for **disposable work only**
  on a separate authority. It cannot offer governance, time bounds,
  declarative dispatch, Run finishes, steps or automatic maintenance. Never
  point it at a governed, dispatch-enabled or step-enabled prefix.
  Only unsent standalone jobs with `{ disposable: true }` and no receipt may
  enter Memory after a detected connection outage. Local work can be lost
  on process exit. Neither deduplication nor the cache spans authorities.
- Once a probe succeeds, new work, scheduling and schedule recovery use
  Redis. Local pending, delayed, retrying and running work drains in the same
  process. Health remains `redis_memory_fallback` with `degraded: true` until
  `localBacklog` reaches zero and Redis is connected. Stop admission and
  drain before closing if local results matter.
- Set `readOnly: true` for an inspection handle. It uses `EVAL_RO`, does not
  initialize storage or start periodic probes, and cannot enable fallback.

## Local checks

`npm ci`, `npm run typecheck`, `npm test` and `npm pack --dry-run`.
The native tests read the repository's v1 vectors; the distributed package
contains the SQL migrations, Redis dispatcher and pinned timezone assets,
not the test harness.
By default the worker suites use Memory and real temporary SQLite files.
The PostgreSQL suite additionally requires `JOBLOOM_TEST_EPHEMERAL=1` and
`JOBLOOM_TEST_PG_DSN` pointing to a disposable server. It creates and removes
randomly named test schemas; never run it against production.
The Redis suite requires `JOBLOOM_TEST_EPHEMERAL=1` and
`JOBLOOM_TEST_REDIS_URL` for a disposable non-TLS Redis server. Each test
uses a random private namespace. Fault tests isolate their own TCP streams
with a loopback proxy instead of stopping the server or clearing its data.
Run the complete matrix from the repository root using
`scripts/test-services.sh python3 scripts/check-native.py ts --monitor`.
The isolated C42 Redis probe counts per-namespace Lua operations without
retaining command frames. To additionally exercise the original 0001
dispatcher in C56, set `JOBLOOM_TEST_REDIS_0001_SCRIPT` to the local
pre-governance file. Likewise set `JOBLOOM_TEST_REDIS_0002_SCRIPT` to
the pre-dispatch file for C76 and `JOBLOOM_TEST_REDIS_0003_SCRIPT` to the
pre-step file for C88. Tests verify the supplied digests before use.

To check real monitoring wire samples, set `JOBLOOM_MONITOR_EVIDENCE` to a
new empty directory for one test run. The suite stores only `metrics.txt`,
`events.sse` and `alert.json`. From the repository root, run
`python3 scripts/check-extensions.py --samples "$JOBLOOM_MONITOR_EVIDENCE"`
with PyYAML and jsonschema installed.
