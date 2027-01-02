# JobLoom for Python

Python 3.10+. The core has no mandatory dependencies:
it includes a volatile Memory store, async workers, batch Runs, schedules,
and a framework-independent ASGI 3.0 Ops mount. Importing the package or
constructing a mount does not open a listener or run a worker.

## Install from GitHub

JobLoom is not published on PyPI. In an active virtual environment with Git
available, install the SDK and SQLite driver from a pinned source revision:

```sh
python -m pip install "jobloom[sqlite] @ git+https://github.com/mudssky/jobloom.git@8fadd832c84e604759e10292212b689aa6a68ecf#subdirectory=python"
```

Save the [SQLite example](examples/reading_sqlite.py) as `reading.py` and run
`python reading.py`. For Memory only, remove the `[sqlite]` extra.

## Work from a checkout

From the `python/` directory install locally with `python -m pip install .`.
Install the `progress` extra for Rich terminal rendering. The SDK bundles the
same IANA schedule data as the other languages; the machine's default zone
is never consulted. Use `Asia/Shanghai`, not `CST`. Install the `sqlite`, `postgres` or
`redis` extra only when selecting that backend.

## Run one job

In this directory (next to `pyproject.toml`) use a virtual environment and
install only the selected driver. For SQLite, on macOS or Linux:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install '.[sqlite]'
.venv/bin/python examples/reading_sqlite.py
```

The [SQLite example](examples/reading_sqlite.py) opens `reading.db`, queues
an article, estimates its reading time and checks the stored result by ID.
Expect `completed | 海边散步 | 5 s`. The [Memory version](examples/basic.py)
works with the base package alone.

For two independent processes, run `.venv/bin/python examples/publish.py`
then `.venv/bin/python examples/index_article.py` in the same directory.
The [publisher](examples/publish.py) exits after admission to `articles.db`;
the [worker](examples/index_article.py) writes `search-index.json` and
prints the same job ID.

`register_job(name, handler, retry=..., limit=..., cache=...)` is equivalent
to the decorator. A handler receives a detached `Job`; return a JSON value
or `ExecutionResult.completed(...)`. Use `ExecutionResult.retry(message,
retry_after_ms=...)` to override policy delay and jitter, or
`ExecutionResult.failed(message)` for a permanent failure. An uncaught
business exception consumes the retry budget. Never include secrets in error text.

- `run_once` counts acknowledged transitions, including retries. A failed
  acknowledgement raises rather than rerunning the handler. Check
  `JobLoomError.code`; reconcile `outcome_unknown` with the original store.
- `dedup_key` applies to active jobs; `submission_id` is a retained receipt.
  A receipt is not an exactly-once guarantee for external effects. Use
  `enqueue_batch([EnqueueRequest(...), ...])` for strict atomic admission.
  For shared controls and a batch concurrency limit, use
  `submit_run("catalog.refresh", [RunItem(payload_json={"item": 42})])`.
- A `RateLimitPolicy` is shared by resource name within one app, not the
  cluster. A `CachePolicy(enabled=True, ttl_seconds=60)` needs an explicit,
  versioned `cache_key` on the job. Publication follows a fenced completion.
  Add `coalesce=True` to serialize fills for the same key and cache authority
  in this runtime. Waiters keep independent lease heartbeats and check the
  cache after acquiring the key. A failed fill does not become their result.

## Reuse work after a retry

Pass a function, not an already started coroutine. A synchronous function
runs off the event loop. On a hit the function is not called, including
when the saved result is `None`. Cancelling a queued call or returning
from the handler revokes permission to start it. Threads already running
cannot be forcibly stopped; cooperate with `ctx.cancel_event` on lease loss.

```python
from jobloom import current_context

@app.task("catalog.index")
async def index(job):
    ctx = current_context()
    summary = await ctx.step(
        "summarize@v1", lambda: summarize(job.payload_json), label="summarize"
    )
    return await save(summary, idempotency_key=job.id)
```

Here `summarize` and `save` are host functions. Change the key version
when input meaning or output shape changes. Use small JSON values only:
32 steps, 4096 UTF-8 bytes each, 16384 total per Job, depth 16.
Use strings for fractions or integers outside ±9007199254740991.
Avoid secrets. Retry and in-place replay reuse committed results; clones
and failed-member reruns do not. Retention removes steps with their Job.
An external call before a crash can repeat; supply downstream idempotency.
A commit rejected for capacity or conflict raises `invalid_state_transition`.
If not handled, it sends the Job directly to the dead-letter queue. Failed
lookups and unconfirmed writes instead surface from `run_once` without
settlement. Exceptions raised by the callback retain the normal policy.
Never retry an uncertain write on a different store. Memory is volatile;
Redis handles with disposable fallback enabled reject step operations.

`await app.list_job_steps(job_id)` reads metadata only. The ASGI
`GET /api/v1/jobs/{id}/steps` route requires read access and hides labels
unless explicitly approved via `public_labels`. A missing Job has
`present=false`, not a missing route. See the [step contract](../spec/v1/README.md#110-job-step-checkpoints-m10).

## Durable SQL stores

Select a native async driver explicitly. No driver is imported by the package
root. The following example initializes a new single-host SQLite file:

```python
import asyncio

from jobloom import DatabaseNamingConfig, JobLoom
from jobloom.sqlite import SQLiteBackend


async def main():
    names = DatabaseNamingConfig(table_prefix="catalog_")
    async with await SQLiteBackend.open("queue.db", naming=names, auto_migrate=True) as store:
        app = JobLoom(store)
        await app.enqueue("catalog.refresh", {"item": 42}, submission_id="change:42:v1")
        print(await store.queue_stats())


if __name__ == "__main__":
    asyncio.run(main())
```

- For PostgreSQL use `from jobloom.postgres import PostgresBackend`, then
  `await PostgresBackend.open(dsn, naming=names)`. Pass a validated
  `schema` in `DatabaseNamingConfig` for namespace isolation. The bounded
  query pool defaults to four connections. Each active leader term has
  its own monitored connection; dispatch also checks the persisted
  generation in the same transaction as the occurrence CAS. Writable handles
  on the same event loop share a dedicated LISTEN session for identical
  connection settings, credentials and physical namespace. Wakeups coalesce;
  workers still poll. Set `enable_listen_notify=False` for transaction pools
  or polling only. Closing the last subscriber closes the listener.
- `auto_migrate` is off by default. Enable it for controlled initialization
  or use the Go CLI's `db upgrade`. Both SDKs check the same revision and
  checksum. `SQLiteBackend.upgrade_sql(naming=names)` and its PostgreSQL
  equivalent emit SQL for **empty** namespaces only. A viewer can use
  `read_only=True`; provision a least-privilege database role as well.
- For atomic business writes call
  `await store.enqueue_in_tx(connection, EnqueueRequest("catalog.refresh", payload))`
  inside the host's existing transaction on the same database. Supply the
  native aiosqlite or psycopg async **connection**, not a cursor. The
  caller alone commits, rolls back or retries it. Ambiguous commit errors
  require reconciliation at that database, never a second admission elsewhere.
- SQLite 3.37+ uses one serialized connection per backend, foreign keys,
  a bounded busy timeout and WAL on managed files. For a host-owned journal
  choose `preserve_journal_mode=True`. Restart the entire transaction on
  `jobloom.sqlite.SQLiteBusyError`. Python 3.11+ reports extended
  `sqlite_code` (517 for BUSY_SNAPSHOT); 3.10 can report only the base
  BUSY code 5 and conservatively requires the same restart.

Use `python -m pytest` with the `dev` extra for Memory and SQLite. PostgreSQL
tests also need the `postgres` extra, `JOBLOOM_TEST_EPHEMERAL=1` and
`JOBLOOM_TEST_PG_DSN` pointing at a disposable server. Each creates and
removes its own temporary schema. Never target a production database.

## Standalone Redis

Use Redis 7+ (not Cluster), a dedicated namespace and a no-eviction policy.
Inject credentials through the environment, not source code or logs. The URL
accepts `redis://` or `rediss://` with an optional database path. TLS verifies
the server certificate and hostname. URL query overrides are rejected.

```python
import asyncio
import os

from jobloom import JobLoom
from jobloom.redis import RedisBackend


async def main():
    url = os.environ["JOBLOOM_REDIS_URL"]
    async with await RedisBackend.open(url, key_prefix="catalog") as store:
        app = JobLoom(store)
        await app.enqueue("catalog.refresh", {"item": 42}, submission_id="change:42:v1")
        print(await store.queue_stats())


if __name__ == "__main__":
    asyncio.run(main())
```

- `open` verifies the v1 layout with the packaged Lua dispatcher. The first
  write initializes an empty namespace. A viewer can pass `read_only=True`
  to use only `EVAL_RO`, without a background monitor. Writers periodically
  probe Redis; drain `app` before closing its store. The default pool cap
  is eight connections per instance. Each atomic batch or Run is limited
  to 1,024 inputs and the encoded request to 8 MiB.
- Fail closed by default. A lost write reply raises `outcome_unknown`:
  reconcile with the original Redis authority using the same submission
  receipt, not an automatic retry. Caller cancellation is not proof of rollback.
- For lossy work only, pass `fallback=FallbackPolicy.FALLBACK_MEMORY`
  (import from `jobloom`) **and** enqueue a new standalone job using
  `disposable=True` without a receipt. Only a known outage before submission
  can use Memory. Local jobs never touch shared caches or migrate to Redis.
  Process exit can lose them. Other processes have independent deduplication
  and fencing. Use a separate prefix: all clients of a governed authority
  must fail closed, including before send. Prefer a durable outbox for
  work that must survive an outage.
- Reconnection restores new Redis submissions and distributed scheduling
  while local attempts, delayed jobs and retries drain in place. Check
  `store.local_backlog` and `app.health()`; terminal local history stays
  visible to this instance. See [Redis recovery](../spec/v1/redis-model.md).

Run Redis tests with the `dev` and `redis` extras, `JOBLOOM_TEST_EPHEMERAL=1`
and `JOBLOOM_TEST_REDIS_URL` pointing to an isolated, disposable plain RESP2
service. Each test owns a random key prefix. Fault injection affects only
the test's own loopback proxy, not the server or peer connections.

## Claim controls and recovery

Stop all old clients and back up the authority before the
[step cutover](../spec/v1/README.md#step-cutover-m10)
to SQL 0006 or Redis 0004. For Redis call
`await RedisBackend.upgrade_storage(url, key_prefix=prefix, limit=16)`
once per offline page until it returns True. Do not retry a lost response
without inspecting the original [marker and cursor](../spec/v1/redis-model.md#step-layout-0004-m10).
The script reads the existing marker; there is no version selection.

```python
from jobloom import ReplayTarget


async def recover(app, confirmed):
    await app.pause_job_type("bulk", "fetch")
    try:
        await app.set_resource_limit("origin", max_concurrency=2)
        await app.cooldown_resource("origin", 30_000)
        # Supply a reviewed selection from preview_dead_jobs, never its filters.
        targets = [ReplayTarget(job.id, job.fencing_token) for job in confirmed]
        return await app.replay_dead_jobs(targets, max_per_second=5)
    finally:
        await app.resume_job_type("bulk", "fetch")
```

Queue and type pauses compose. They allow enqueue and do not interrupt
running handlers. Only resume a scope you intend to remove. A configured
resource's cooldown only extends; disabling ordinary pacing does not clear it.
Use `get_job_by_dedup_key(queue, key)` followed by
`cancel_by_dedup_key(queue, key, job.id, job.fencing_token)` to revoke
an observed binding without cancelling its replacement.

On enqueue or a Run item, `expires_at` limits **new starts** and
`execution_timeout_ms` (1–86400000) caps each Attempt from reservation.
Check `current_context().cancelled` in async work or `cancel_event` in a
thread. Losing the lease prevents settlement, not external side effects.
The recovery loop calls `expire_jobs()` even without registered handlers;
an explicit pass also works without starting a Worker.

## Host lifecycle

Register before `await app.start(stop)` where `stop` is an `asyncio.Event`.
The defaults are queue `default`, one worker and a 30-second renewed lease.
Set the event or cancel the start task to drain. Honor cancellation on
ownership loss. Keep CPU-heavy work outside the event loop; cancellation
cannot forcibly interrupt a synchronous handler running in a thread.
If a handler propagates cancellation from a child task, the Worker reports
`internal_error` and leaves the Attempt for lease recovery. A cancelled
automatic dispatch policy denies that delivery without advancing the Schedule.
Neither stops the managed loop.
`JobLoom(observer=ProgressReporter())` opts into sanitized status lines;
non-TTY streams use plain `key=value`. The bounded `app.observe()` queue
is best effort, not an audit log.

To gate service startup, pass a fresh, unset `asyncio.Event` to
`asyncio.create_task(app.start(stop, started=started))`. It is set once
after preflight and loop launch, even in scheduler-only mode. Race
`started.wait()` against the runtime task, cancellation and a startup
deadline. A failed startup leaves the event unset; always propagate the
task's error. Keep supervising the task after startup: this event does
not prove leadership or ongoing health.

Use `@app.schedule("scan", interval_seconds=60)` on a zero-argument handler
or `await app.register_schedule(ScheduleDef.every("scan", 60), handler)`.
Decorators only declare work. Call `await app.prepare()` to publish pending
definitions without starting workers; `start()` does this automatically.
Before advertising a worker or claiming work, `start()` also checks each
local callback's revision, including paused and future schedules. A missing,
retired or replaced definition raises `JobLoomError` with code
`invalid_state_transition`. Propagate startup errors to the host rather
than marking an unsupervised task ready. Review the authoritative definition,
then register the matching handler with `expected_revision` and restart the
same instance. A cursor advance alone does not change the revision.

`ScheduleDef.cron` takes [numeric Cron](../spec/v1/README.md#14-schedule-and-schedulerun)
and an IANA time zone: `*/5 * * * *` every five minutes or `30 0 9 * * 1-5`
for weekdays at 09:00:30. Use `*/N` or `A-B/N` for steps and `*` for
unrestricted days. Unsupported stored expressions remain readable for
revision-guarded repair but cannot fire.
Store instants are UTC Unix milliseconds. The enqueue option `run_at` also
accepts an aware datetime. `trigger_schedule_now` waits for completion;
`accept_schedule_now` only waits for admission.

### Dispatch without a local callback

Run [examples/dispatch.py](examples/dispatch.py) from this checkout. It
separates a scheduler with no business registry from a consuming worker.
The example uses Memory and an immediate manual intent. For automatic
work start the approved scheduler with `await scheduler.start(stop)`.
Built-in stores fetch at most one due page per tick (`schedule_page_size`,
1–64, default 64). Set `dispatch_leader=True` to participate in leader
election for Enqueue. Contenders must agree on leader targets and callback
revisions. Use CAS for heterogeneous registries.

- Configure `dispatch_namespace` and a synchronous or asynchronous
  `dispatch_policy(DispatchRequest)` returning True only for reviewed actions,
  source, calendar and exact input. Defaults deny. The host binds the
  namespace label to one backend; it is not a database selector.
  Synchronous policies run off the event loop, like synchronous handlers.
  Approve both old and proposed live definitions on replacement. The
  request contains private values, including `payload_text`; never log it.
  Raw storage commands are for trusted adapters, not a public controller.
- `declare_schedule` with `expected_revision=0` creates only an unused ID.
  `list_schedule_definitions(id)` also finds tombstones. For edits,
  `set_schedule_paused`, `unregister_schedule` and recreation supply the
  reviewed revision; after retirement even `register_schedule` needs it.
  Use another ID to switch kinds. A retired target's Jobs are not revoked.
- `dispatch_schedule_now` takes a 32-digit lowercase hex intent. It can
  bypass a schedule pause but never a claim pause. Inspect
  `list_schedule_deliveries` after a lost reply: the receipt, not target
  execution, is deduplicated while retained. Never rotate the intent to
  retry an unknown outcome. An active dedup hit does not change priority.
- `submit_run(..., on_finish=FinishPolicy(...))` authorizes one independent
  Job on each selected terminal edge (`when` defaults to all four outcomes).
  In-place dead retry can reopen the same Run. The next settlement creates
  a new generation; a clone or rerun does **not** inherit the policy.
  Inspect `list_run_finishes` for the latest 16 snapshots, including skipped
  ones. Each target input is at most 16 KiB before the generated envelope.
  The worker still needs idempotent external effects.

For custom adapters, `DispatchStore` and `RunFinishStore` are separate
capabilities. Set `supports_run_finish = True` only when all terminal
paths handle the policy atomically. A read-only history method is not
enough. PostgreSQL checks both types of future payload against JSONB
before saving them, so a valid JSON escape such as `\u0000` cannot
block a later Run settlement.

## ASGI

Mount `app.asgi()` relative to the host's prefix. This is **read-only but
unauthenticated** by default. A separate `ASGIApp(reader, health=snapshot)`
needs only read capabilities and a health callback. Use host authentication
or `bearer_auth(token, scopes)` to protect reads. Enabling mutations requires
`app.asgi(writes=True, authorize=...)` and the appropriate independent
`ops:control`, `ops:replay`, `ops:maintenance` or `ops:dispatch` grant.
Maintenance authorizes one expiry pass, never physical deletion. Dispatch
also requires the host policy; it never grants read or callback control.
Cookie-based hosts must enforce CSRF.
Accepted manual runs outlive the request; keep the loop alive and
`await app.shutdown()` before closing the store.

See the [v1 Ops contract](../spec/v1/ops.md) for the routes, cursor
semantics, public DTOs and error codes.

## Fair queues, streaming and retention

The default Worker consumes one queue. For a local round-robin starting
position shared by free slots, use `JobLoom(store, queues=["interactive",
"bulk"], concurrency=4)`. Supply 1–64 distinct queue names. The Worker skips
empty, unsupported, paused or saturated work, but stops the sweep on storage
failure. Priority still applies **within** each queue. This is not a cluster
quota. An explicit `run_once(queue="bulk")` bypasses rotation. Producers still
choose the destination at enqueue time.

Alternatively pass `queue_policy=QueuePolicy("weighted", ["a", "b", "c"], [3, 2, 1])`
instead of `queue` or `queues`. Under continuous eligible backlog, free slots
reserve A A A B B C in turn order, not completion order. Weights are
integers from 1 to 64. Use `"strict"` (possible starvation) or
`"round_robin"` without weights. No strategy probes a queue twice per slot.

```python
from jobloom import EnqueueRequest, RetentionPolicy


async def ingest(app, records):
    inputs = (
        EnqueueRequest("catalog.refresh", value, queue="bulk", submission_id=receipt)
        for receipt, value in records
    )
    confirmed = 0
    async for chunk in app.enqueue_chunks(inputs, chunk_size=128):
        confirmed += len(chunk)
    return confirmed


async def maintain(store):
    day = 86_400_000
    return await store.cleanup(RetentionPolicy(
        jobs_ms=7 * day,
        dead_ms=30 * day,
        receipts_ms=30 * day,
        schedule_runs_ms=14 * day,
        limit=16,
    ))
```

- `enqueue_chunks` accepts a synchronous or asynchronous iterable and yields
  one confirmed, atomic batch before reading the next (1–1024 inputs per
  chunk, default 256). Persist progress at the yield if needed. Earlier
  chunks stay committed on failure. Reconcile unknown outcomes at the
  original authority; the stream is not a transaction across chunks.
- All four stores implement the optional `CleanupStore` protocol. Automatic
  deletion is off by default. Run a bounded pass or configure
  `JobLoom(store, maintenance_policy=policy, maintenance_interval_ms=60000)`.
  The runtime holds the separate `maintenance` lease. A manual pass cannot
  bypass that lease. An omitted or zero window means **retain indefinitely**.
  Use whole milliseconds up to 315360000000. Receipts require **both** the
  applicable Job and receipt windows to expire; removal ends idempotency.
  Never choose a window shorter than the reconciliation horizon.
- `CleanupResult` reports confirmed `jobs` (including members), `runs`,
  `schedule_runs` and `workers`. The limit (1–64) applies separately to
  standalone Jobs, terminal Run groups, finished schedule executions and
  offline Workers (`workers_ms` measured from presence expiry). Keep the whole
  Run if any member is protected. At most 1024 members can be removed per
  pass; larger groups require offline maintenance. Active work and schedule
  cursors are not removed. An empty pass need not mean there is no more
  work. Use a host-controlled interval; never loop until empty. Redis
  maintenance is remote only. See [retention](../spec/v1/retention.md).

## Optional monitoring

Call `app.monitor()` before starting workers. Repeated handles share this
app's registry, never a process-global registry. No external exporter or
web framework is required. A monitor mount is separate from `app.asgi()`:

```python
from jobloom import bearer_auth


def monitoring_mount(app, read_token):
    monitor = app.monitor()
    return monitor.asgi(authorize=bearer_auth(read_token))
```

Both GETs require explicit `ops:read` authorization. Omitting the authorizer
denies access. Do not put tokens in query parameters.

- `/api/v1/metrics` serves the seven base Prometheus families and two local
  scheduler gauges without application labels. An unavailable required gauge
  returns 503. Wait and duration are per Attempt; a lost confirmation has no
  duration sample.
  Do not sum shared queue depth or schedule lag across replicas. A trusted
  local collector can call `await monitor.metrics()` directly.
  `jobloom_scheduler_scan_in_progress_seconds` measures the current managed
  due-page scan, including storage waits but not polling, election, explicit
  `tick()` calls or handler execution. `jobloom_scheduler_consecutive_failures`
  counts failed scans until a clean sweep completes. An empty sweep counts;
  finishing a partial sweep after a failed admission does not. Both gauges
  reset on shutdown and are absent, not zero, on older monitors.
- `/api/v1/events` streams best-effort SSE invalidations, not payloads or
  durable events. At most 32 simultaneous readers share one registry, each
  with a separate buffer of 64 frames. Refresh snapshots periodically and
  after reconnect. Browser Bearer clients need a header-capable stream.
- For explicit **private local** diagnostics only, use
  `monitor.with_payload_redactor(filter_fn).private_payload(job)`. The
  synchronous filter receives detached JSON. Missing, invalid or failed
  filters return no data. No wire format uses this output. For tracing,
  validate the optional `job.trace_parent` inside the private handler.

For outbound alerts only, install the `webhook` extra. The host owns the
sender task and its stop event; mounting the monitor never enables delivery.

```python
from jobloom import WebhookConfig


async def send_alerts(app, approved_target, stop):
    monitor = app.monitor()
    config = WebhookConfig(approved_target, schedule_failures=3, rescue_spike=10)
    await monitor.run_webhook(config, stop)
    return monitor.webhook_status()
```

Use a fixed operator-approved HTTPS target and enforce egress policy. HTTP
is only for a literal loopback IP. The sender uses one in-flight POST, a
bounded queue (default 64), a 5-second timeout and 30-second sampling by
default. No redirect, retry, environment proxy or browser credential is
used. It reports dead jobs, rescue spikes, consecutive schedule failures
and degraded health. Delivery is best effort: overload can drop alerts,
and cancellation or stopping abandons pending delivery. See the
[optional extension contract](../spec/v1/observability.md).

For the full suite install `.[dev,postgres,redis]` (the development extra
includes HTTPX) and supply the isolated services described above. Point
`JOBLOOM_MONITOR_EVIDENCE` at a **new empty directory** before running
`python -m pytest` to capture only authenticated metrics, a finite SSE
prefix and a received loopback alert. With PyYAML and jsonschema available,
validate from `python/` using
`python ../scripts/check-extensions.py --samples "$JOBLOOM_MONITOR_EVIDENCE" --require-progress`.
