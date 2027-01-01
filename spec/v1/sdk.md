# SDK embedding and packaging (v1)

These are integration contracts, not a capability or release report. The
[domain verbs](README.md#5-polyglot-api-vocabulary-mandatory-verb-parity),
[Ops projections](ops.md) and [native vectors](conformance/README.md) apply
unchanged. There is no mandatory JobLoom daemon.

## Host boundary

The producer, Worker, Ops reader, controller and UI are separate roles.
Importing a package, constructing a handler or mounting Ops must not listen on
a port, install signal handlers, migrate storage or start background workers.
The host owns its event loop, router, credentials, start/stop and transaction
boundaries. A read-only deployment needs neither handlers nor business code.
The CLI is a separate Go executable, not a dependency of any SDK.

| Host | Mount relative to the configured base, e.g. `/_jobloom` |
| --- | --- |
| Go | `http.Handler`; strip the mount once with `http.StripPrefix` |
| Rust | `OpsService` with optional HTTP/Tower and Axum glue |
| Python | ASGI 3.0 callable; handle a stripped path or an ASGI `root_path` prefix exactly once |
| TypeScript | Web Fetch `(request: Request) => Promise<Response>`; strip the configured mount on a segment boundary |

All serve `/api/v1/...` relative to that base. Preserve raw path segmentation
where provided; never reinterpret an encoded slash as a resource separator.
Return a safe error rather than a stack trace. Apply independent read, control
and replay grants **before** storage access. A host can protect the entire
mount with its middleware. Cookie-authenticated writes require host CSRF
protection. Neither UI assets nor the CLI's service inventory are prerequisites
for a single-service API.

## Async SDKs

- Python 3.10+: `from jobloom import JobLoom`. Keyword arguments and optional
  `@app.task(...)` / `@app.schedule(...)` decorators use the same policies as
  explicit registration. A decorator declares work; it must not perform I/O
  on module import. Install database extras separately. Progress rendering is
  opt-in, plain on non-TTY streams, and never consumes the raw payload.
- TypeScript: the package root retains the browser-safe `JobLoomOpsClient`,
  with no Worker, Node builtins or database driver imports. Import
  `JobLoom` from `jobloom/worker`. Store adapters have separate subpaths;
  do not eagerly import a database driver the application did not select.
- Use async calls for storage and execution. Default to an isolated Memory
  instance, queue `default`, one execution slot and a 30-second lease. Accept
  JSON values, not executable objects. Keep ownership separate from mutable
  handler data. Use exact integers internally (Python int; JS bigint or
  decimal string for int64), never JS Number for a fencing token. The wire
  format remains UTC milliseconds and decimal strings as specified in v1.
- Register before starting. The host can run one bounded pass or a cancellable
  loop. Keep heartbeats alive independently of progress. Signal cancellation
  on ownership loss; callbacks may ignore cancellation, so always fence final
  writes. CPU-bound work must yield or run outside the event loop. A failed
  acknowledgement is not an instruction to invoke a handler again.
- Keep storage capabilities replaceable: a reader need not implement claims,
  and a Worker must not depend on HTTP types. A caller-owned SQL transaction
  is never committed, retried or rolled back by the SDK. Use the same
  migration ledger, clock and Redis failure policy as Rust and Go.

## Packaged data and evidence

Only `spec/v1/schema/{sqlite,postgres}.sql`,
`spec/v1/schema/{sqlite,postgres}_0002.sql`,
`spec/v1/schema/{sqlite,postgres}_0003.sql` and `spec/v1/redis/dispatch.lua`
are authoritative. `python3 scripts/sync-contracts.py --write` refreshes the
four package-local copies. The default check compares bytes including final
newlines. Build the wheel and npm tarball with these resources; drivers
must not access the repository, current working directory or network to find
them. Do not use a package's rendered SQL for migration checksums.

Handlers receive a cancellation-aware execution boundary that supports fenced
`set_phase` progress labels ([1–64 Unicode scalar values](README.md#16-worker-registry-and-handler-ergonomics-revision-0002)) and
structured permanent error codes matching `^[a-z][a-z0-9_.-]{0,63}$` alongside
explicit `RetryAfter` overrides. Workers automatically register presence and
capabilities when configured, apply backend-aware default poll/scheduler
intervals unless overridden, hot-reload `runtime` and subscribed dynamic
configs via PostgreSQL `LISTEN/NOTIFY` (channel `jlq_<sha256(namespace)[:32]>`)
or heartbeat revision checks, and deregister on graceful shutdown.

Use pytest for Python, and the Node test runner after TypeScript compilation.
Native test identities contain a case ID and a backend (e.g.
`test_C01_complete[memory]`, `memory C01 complete`); parameterize one suite
over actual adapters, not a Memory emulation of a durable store. Test-only
process drivers for C30 implement `produce`, `consume` and `inspect` using
the same isolated environment and JSON protocol as the Go fixture in
`scripts/interop-go.go`. The external harness alone may seed a token.
No skipped test or source-only inventory counts as execution evidence.
