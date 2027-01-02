# Ops v1: shared HTTP semantics

[openapi.yaml](openapi.yaml) defines the method, path, permission, body and
response of each operation. Apply these rules to every adapter, including
the CLI and mounted or federated WebUI. [Domain rules](README.md) still
apply: an HTTP success cannot bypass a claim, quota or transition guard.
The two [observability extensions](observability.md) require a separate
opt-in and explicit read authorization; they are not core API operations.

## Mounting and authority

A service base URL includes its entire mount prefix. For example, the
health route of a host mounted at `/_jobloom` is `/_jobloom/api/v1/health`.
Append the API path; resolving an absolute path against the origin would
silently discard the mount. Encode each resource ID as one path segment.
Reject empty, dot, slash and control-character segments after decoding;
never decode user input twice.

| Host permission | Scope |
| --- | --- |
| `ops:read` | All GETs, including health, stats, workers, configs, config schemas and history. No business handlers needed. |
| `ops:control` | Callback Run Now, callback/Run/queue pause and resume, cancellation and dynamic config writes/deletes. |
| `ops:replay` | Retry a job or a selection, rerun failed items, clone a Run. |
| `ops:maintenance` | Run one bounded expiry pass; no physical deletion or policy changes. |
| `ops:dispatch` | Declare, pause/resume, retire or manually dispatch an Enqueue schedule. Requires target authorization. |

Permissions are independent. A default embedded mount is **read-only**;
reject POST with `403 forbidden` until a controller and explicit write
authorization are configured. An adapter may trust reads on a trusted
local mount. Before exposing it remotely the host must authenticate reads
as well. For authenticated mounts, use a service-specific Bearer credential
or the host's verified principal. When authentication is required, return
401 for missing/invalid credentials and 403 for insufficient permission.
Check authorization before returning resource information or executing
handlers. Never use mere header presence as proof of permission. If the
host authenticates via cookies it must also enforce CSRF protection on
writes. A direct database viewer uses a read-only connection and must not
migrate, register handlers or start workers.

Federation is **routing**, not a shared authority. Key client state by
configured service ID and resource kind as well as resource ID. Resolve
only configured upstream IDs, not request-supplied URLs. Keep each
upstream's credentials and grants separate; do not forward credentials
across redirects, expose long-lived upstream tokens to browsers, or put
credentials in query strings. A proxy authorizes both the caller and the
target action. Default to read-only; a mutation must name a single target.
Do not redirect or automatically repeat a write on another service or
fallback store, even when the first response never arrives.

## Safe wire views

Use dedicated allowlisted DTOs for reads **and** mutations. Do not serialize
storage objects. No payload, result, metadata, dedup/item/cache keys,
submission receipt, trace context, lease details, handler text or backend
diagnostics appear in the public views. Register only public service,
instance, queue and task names. Phase and application error labels are
optional: expose only reviewed [safe labels](README.md#16-worker-registry-and-handler-ergonomics-revision-0002),
otherwise omit or return null. A degradation reason is a fixed public explanation, not the original
error. Do the same for logs, UI notifications and batch results.

Return JSON for all defined responses. Empty collections are `[]`, not
null. Optional nullable fields may be omitted or sent as null. Timestamps
are UTC RFC 3339 with millisecond precision. Fencing tokens and lifetime
attempt numbers are decimal strings; never convert them through a
floating-point number. They convey no authorization. Queue counts cover
retained jobs by state; pending includes future jobs. For enabled,
unpaused schedules with a next time, display nonnegative lag relative to
the service timestamp. Derive batch throughput and ETA from counts and
elapsed time; show unknown until there is usable progress.

## Lists and cursors

Schedules, queue stats, workers, dynamic configs and config schemas are complete
inventories, ordered by ID, queue name, `worker_id`, `(namespace, scope_type,
scope_id)` and `namespace` respectively (ascending byte order). None returns a
cursor. GET `/schedules`, `/queues/stats`, `/config-schemas` and `/health` accept
**no query parameters**. GET `/workers` accepts optional exact conjunctive filters
`status`, `queue` and `job_type`, projecting expired `online` or `draining`
records as `offline` and omitting raw worker `metadata_json` from public wire
views. GET `/configs` accepts optional exact conjunctive filters `namespace`,
`scope_type` and `scope_id`. POST `/configs` and POST `/configs/delete` require
`ops:control` and take no query parameters. After authorization, reject any
unexpected or duplicate query parameter
(including `limit=5`, empty values or just separators on parameterless routes)
with 400 `invalid_argument` before reading or forwarding. A trailing `?` alone
is equivalent to no query. Clients that used to rely on ignored parameters must
remove them.

The following lists are paged:

| List | Exact, conjunctive filters | Order (both keys descending) |
| --- | --- | --- |
| `/jobs` | `queue`, `job_type`, `status`, `run_id` | created_at, id |
| `/runs` | lifecycle `status` | created_at, id |
| `/schedules/{id}/runs` | parent in path | started_at, id |
| `/jobs/{id}/attempts` | parent in path | started_at, id |

Use `limit` 1–200 (default 50) and optional `cursor`. Reject malformed
limits, duplicate filter values, unknown statuses and invalid cursors with
400. Apply filters **before** the boundary and limit. Use bytewise ID
comparison, not locale collation. With a cursor, keep only rows with
`time_ms < before_ms OR (time_ms = before_ms AND id < before_id)`.
Fetch one extra matching row. Only if it exists, send `next_cursor` built
from the last **returned** row; omit the field at the end. These are live
views, not snapshots. A missing history parent is 404; an existing parent
with no retained history returns an empty array.

Clients treat cursors as opaque and use them only for the same service,
path and filters. Servers encode the UTF-8 string
`<signed Unix milliseconds>:<nonempty ID>` using unpadded base64url.
Split on the first colon. Require canonical decimal milliseconds and an
in-range timestamp. Never treat a cursor as authorization or an SQL string.
For example, `1767225600000:job_b` becomes `MTc2NzIyNTYwMDAwMDpqb2JfYg`.
A next page at the same millisecond can include `job_a`, not `job_b`.

## Mutations and errors

`POST /api/v1/configs` and `POST /api/v1/configs/delete` require a JSON
object (at most 64 KiB) with explicit `scope_type` and `scope_id`. Only
omitting `namespace` selects `runtime`. Reject unknown or duplicate request
fields, explicit nulls and invalid targets before mutation. Inside the
upsert's `config` object, null is a valid merge-patch deletion marker.
Editors must preserve literal document keys and distinguish inherited,
cleared (`null`), and explicit values. Reject duplicate names before a
lossy JSON parse, including on format and mode changes. Do not trim keys,
discard empty strings or persist a preview of inherited data.
Check the schema and reject suspected secrets before writing. Omit
`expected_revision` for an unconditional upsert, use `0` to create only,
or send the revision originally read to update an existing row. On 409
`invalid_state_transition`, preserve the draft and reload for comparison;
do not silently retry with a newer revision. Delete is unconditional and
returns `{"deleted": true}` or `{"deleted": false}`.

Other existing single-resource commands carry no request body. Return the updated view
on 200 and the newly created child Run on 201. Run Now checks that a
handler is registered, atomically reserves the manual ScheduleRun, and
returns **202** with its initial `running` view without waiting for the
handler. Execution must be independent of the request lifetime; use
schedule history to observe completion. Reject reentry before accepting
the request unless allow_concurrent is set.

`POST /api/v1/jobs/retry-batch` accepts only a JSON `job_ids` array inside
an object, e.g. `{"job_ids":["job_a","job_b"]}`. Validate the whole
selection (1–100 unique nonempty IDs, no other fields) before mutations.
Bound the request body (64 KiB); reject invalid input with 400. For a valid
request, retry each ID independently, as for the single retry operation,
in input order. Return 200 with one result per ID in that order, even for
mixed outcomes. `ok: true` means **requeued**, not executed. A failure has
`ok: false` and a nested ErrorResponse. Never roll back successful items
because another failed. If the response is lost, inspect state instead of
blindly replaying the selection.

All operation errors use `{"code":"...","message":"..."}`. Branch on the
machine code, not message text; discard untrusted proxy response bodies.
Messages must not echo arbitrary input, private hosts or exception details.

| HTTP | Codes |
| --- | --- |
| 400 | invalid_argument |
| 401 | unauthorized (Bearer challenge for Bearer authentication) |
| 403 | forbidden |
| 404 | not_found |
| 409 | already_exists, invalid_state_transition, schedule_already_running, fencing_mismatch |
| 429 | rate_limited |
| 500 | internal_error |
| 503 | backend_unavailable, registry_not_configured, outcome_unknown |

An unavailable handler registry prevents **manual callback execution**, not reads.
`outcome_unknown` means the write may have committed. Reconcile with the
original service; HTTP status alone cannot prove that a retry is safe.

## Governance operations (M8)

These operations are part of the core [OpenAPI](openapi.yaml), not
telemetry extensions. Only advertise a capability after its controller,
storage and clients agree. Older services may return 404: never substitute
a legacy mutation.

| Method and relative path | Grant | Effect |
| --- | --- | --- |
| GET `/queues/pauses` | `ops:read` | Page of active pauses, including empty queues; optional exact queue filter |
| POST `/queues/pause`, `/queues/resume` | `ops:control` | Set one queue or queue-local type pause |
| GET `/jobs/dead` | `ops:read` | Preview retained standalone dead Jobs only |
| POST `/jobs/replay` | `ops:replay` | Requeue an explicit, guarded selection |
| POST `/maintenance/expire` | `ops:maintenance` | One bounded [expiry pass](retention.md#expiry-and-maintenance-m8), counts only |

All grants are independent. In particular control cannot replay or perform
maintenance. Require a writable controller and explicit authorization on
**both** sides of a federation hop before any mutation. No HTTP route
accepts raw resource or dedup keys, installs a cleanup policy, runs physical
deletion or returns worker metadata. An authorized read is not consent to
write. Reject nonempty POST queries, unknown/duplicate fields, explicit
nulls or invalid bounds before any writes. Require JSON objects up to 64 KiB.

**Pause.** Omit `job_type` for the whole queue; an empty string is not a
wildcard. Return the exact target and its resulting `paused` flag, not a
claimability prediction. Duplicate pause preserves the pause ID/time.
Resume of an absent pause succeeds. A new pause after resume gets a fresh
ID. List by `(paused_at, id)` descending using the normal cursor and page
limits. A matching type pause and a queue pause can coexist.

**Preview.** Apply exact queue, job_type and reviewed error_code filters
and a half-open finished-time window `[finished_from, finished_before)`
before the cursor and limit. All filters are optional; reject reversed
or empty windows and non-allowlisted codes with `invalid_argument` before
lookup. Sort by `(finished_at, id)` descending, limit 1–100 (default 50).
Use the same live cursor semantics as other lists. Return only ID, queue,
type, finished time, exact decimal fencing token and optionally the reviewed
code. A page is not a reservation, a global count or a replay ticket.

**Confirm.** Submit 1–100 distinct `{id, fencing_token}` targets from the
confirmed page, never filters. Reject repeated IDs even with different
tokens, noncanonical or out-of-int64 tokens and malformed selections as a
whole. Recheck existence, standalone membership, dead state, token, expiry
and active-key conflicts in the same write per ID. A changed state or a
second death under the same ID is `invalid_state_transition`; a removed
Job is `not_found`, a reassigned dedup key is `already_exists`. Reuse
the manual retry transition and `BatchRetryResponse` in input order,
including mixed outcomes. No rollback of earlier successes. This never
changes the selection semantics of `/jobs/retry-batch`.

The controller starts at most `max_per_second` item operations per request
(1–100, default 10). Space starts by at least `ceil(1000/max_per_second)`
ms on a monotonic clock, **outside** transactions, with no catch-up burst.
This is neither a cluster quota nor a handler rate limit. Stop scheduling
on caller cancellation; on a lost acknowledgement reconcile at the original
service. Never automatically repeat an uncertain write or switch authorities.

For the CLI use `queue pauses`, `queue pause|resume --queue NAME` (optional
`--job-type TYPE`), `job dead` and `job replay`. Preview filters use
`--queue`, `--job-type`, `--error-code`, `--finished-from` and
`--finished-before`. Replay reads the reviewed JSON selection from stdin,
not a live filter or an ID-only list. Direct database reads stay read-only;
controls and replay require an authorized endpoint. Never provide a raw
dedup-key command or a remote purge shortcut.

## Dispatch operations (M9)

The seven `Dispatch` operations in [openapi.yaml](openapi.yaml) supplement
the existing 29 operations without changing their closed shapes. Older
readers can keep using the live inventory and ordinary
ScheduleRun history. An Enqueue ScheduleRun reports **delivery**, never
Job execution. The new operations expose the distinction explicitly.

| Relative method and path | Permission | Semantics |
| --- | --- | --- |
| GET `/schedules/definitions` | `ops:read` | Live definitions by ID; optional exact `id` includes a matching tombstone |
| POST `/schedules/declare` | `ops:dispatch` | Create, fully replace or explicitly recreate Enqueue using expected_revision |
| POST `/schedules/set-paused` | `ops:dispatch` | Set one Enqueue pause at the observed revision |
| POST `/schedules/unregister` | `ops:dispatch` | Retire one Enqueue revision, not physical deletion |
| POST `/schedules/dispatch` | `ops:dispatch` | Manual Enqueue for an exact revision and request_id; return the committed delivery |
| GET `/schedules/{id}/deliveries` | `ops:read` | Retained Enqueue receipts, newest first by started_at then ID, normal cursor and limits |
| GET `/runs/{id}/finishes` | `ops:read` | Bounded, unpaged [terminal history](retention.md#dispatch-history-m9) |

- Use HTTP 200 for these successes. Only the named GETs accept the specified
  query parameters. Require closed JSON POST objects ≤64 KiB. Reject
  duplicate/unknown fields, null optionals and missing preconditions.
  Apply [§1.4 calendar validation](README.md#14-schedule-and-schedulerun),
  exact ID and nonblank name checks. Reject unsupported Cron syntax before
  creation or replacement. Keep old definitions inspectable for repair.
  Require a write-only JSON object `input` (≤16 KiB of original UTF-8 JSON)
  for the approved, non-sensitive payload. Inside a declaration, each JSON
  object has at most 128 members. Maximum value depth is 8: the declaration
  is depth 0 and `input` depth 1; each object value or array element counts
  one level, including scalars and nulls. Reject excess with 400 before
  host policy or mutation. Do not re-encode the private JSON to check this.
  Normalize the [calendar name](timezone/README.md) for receipt matching.
  Never accept a business key,
  lease, Job ID, executable, URL destination or credentials as dispatch
  configuration. Only the SDK can set dedup/resource keys. To avoid
  silently dropping those options, replacement of definitions containing
  them requires the SDK (409).
- At **every depth** of Ops `input`, including inside arrays, reject
  sensitive keys/values using the existing configuration guard. Also
  reject strings containing `://` and keys matching the following after
  removing hyphens and underscores and folding ASCII case: `command`,
  `exec`, `executable`, `script`, `shell`, `url`, `endpoint`, `destination`,
  `jobid`, `lease`, `leaseid`, `leasems`, `dedupkey`, `concurrencykey`,
  `resourcekey`, `businesskey`, `submissionid`, `credentials`. Presence alone
  is invalid (400), including a null or false value. These checks do not
  authorize arbitrary input. The host must still allowlist the exact
  shape and values. See [C73 examples](conformance/dispatch-inputs.json).
- `ops:dispatch` is a **new independent** grant. Require a writable host
  and explicit grant at each federation hop before lookup or forwarding.
  Even this grant is insufficient without host authorization of the exact
  [action and target](sdk.md#dispatch-capabilities-m9). Deny
  by default (403), including an unapproved queue/type or input. A
  read-only deployment never starts a dispatcher. Callback-only
  `/schedules/{id}/run`, `/pause` and `/resume` cannot operate on Enqueue;
  reject wrong-kind commands with 409, never reinterpret a legacy control
  as permission to enqueue. Keep callback Run Now at 202.
- A positive revision is an exact CAS, not a timestamp. Zero never matches
  a tombstone. On 409 reload and require fresh confirmation, never rebase
  a request automatically. Unknown IDs yield 404 for resource operations.
  Definition lookup is a list (empty for absence); only an exact lookup
  returns a tombstone. Keep retained deliveries readable after unregister.
  The live schedule inside a definition must have the same ID as its wrapper.
- Return only reviewed fields, never raw input, results, metadata or keys.
  A delivery is immutable except for the **current** Job status projection.
  A retained finish is `enqueued` or `skipped`. Only skipped summaries
  omit the Job association. Keep job_id and use a null job_status when
  the target is no longer retained. Lookup failure is not evidence of
  deletion. Read associations in a bounded batch, not one call per row.
  Validate canonical positive signed-int64 terminal generations, exact
  parent IDs, order and terminal counts at the adapter and proxy, not just
  the JSON Schema's string pattern. Refuse mismatched write receipts.
  Apply [request identity and retention](README.md#enqueue-occurrences)
  on both SDK and HTTP; a lost reply is not a new intent.
- In the CLI use `schedule definitions|deliveries`, `run finishes` and
  `schedule declare|set-paused|unregister|dispatch`. The latter four take
  the exact JSON body on stdin and require an authorized endpoint. Keep
  direct database viewing read-only, credentials service-local and
  declarative input out of arguments, URLs and logs.

## Step timeline (M10)

`GET /api/v1/jobs/{id}/steps` (`listJobSteps`, `ops:read`) is the sole
steps endpoint. It is unpaged and accepts no query. Check read access
before lookup or validation, including at every federation hop. Available
on read-only mounts without handlers. A 404 means route/capability absent;
an existing Job with no checkpoints still has this capability. Return 200 with
one closed `JobSteps` object from a single consistent read:

```json
{"job_id":"j","present":true,"steps":[
  {"ordinal":1,"label":"download","size_bytes":4,"committed_attempt":"9007199254740993",
   "committed_at":"2026-01-01T00:00:00.003Z","reused_attempt":"9007199254740994",
   "reused_at":"2026-01-01T00:00:02.000Z"}
]}
```

- Echo the exact requested ID. If absent or cleaned: `present:false`
  and `steps:[]`. Otherwise `present:true` and 0–32 rows ordered by
  contiguous 1-based integer `ordinal`. Bound `size_bytes` to 1–4096 and
  its sum to 16384. No cursor. Each row contains **only** the seven
  fields above; return explicit JSON null for an unapproved/missing
  label and for **both** reuse fields when not reused.
- `committed_attempt` and `reused_attempt` are positive signed int64
  lifetime Attempt numbers encoded as canonical decimal strings; a
  non-null reuse is strictly later by ordinal. Do not compare wall clocks
  to infer order. Use existing UTC millisecond timestamps. Expose only
  explicitly allowlisted safe phase labels, never fallback to the key.
  A receipt records a store hit, not external success.
- Reject malformed, cross-Job, oversized or overexposed upstream responses
  before display or forwarding. No step key, result, lease, token, attempt
  ID, stack or sensitive diagnostics, even for a writer. Use `job steps ID`
  in the CLI for local and upstream reads. There is no mutation, download
  or per-key lookup in the CLI, gateway or browser.

## Companion CLI and local federation mount

These are CLI transport conventions, not additional business operations in
the shared OpenAPI. A direct `--endpoint` includes its mount prefix; the
client appends a single known API route and uses `JOBLOOM_TOKEN` as a Bearer
credential. The command itself selects the requested action; direct remote
writes require the token and still depend on upstream authorization. An
endpoint must use HTTPS or a literal loopback HTTP address. Do not accept
userinfo, fragments, query strings or path traversal in endpoint bases.

A direct `--dsn` (or `JOBLOOM_DSN`) read opens the selected SQL or Redis
namespace read-only, with no upgrades, workers or scheduler. Only the explicit
`db upgrade` command can initialize SQL storage. `db upgrade-sql` emits a
fail-fast bootstrap for an **empty** namespace without connecting. With
`--from 0002` (an exact installed SQL revision, not a release), emit only
later revisions. Reject unknown starting revisions. Under the same migration
lock, the script must check the exact ledger prefix, canonical checksums
and known tables before applying changes. Starting at the latest revision
only verifies. Stop on the first error and roll back. Use `db upgrade` for
repeatable connected upgrades, not a stale offline script.
Both commands report the latest SQL migration
revision in the JSON `version` field, not the CLI release or protocol version.
SQL naming accepts `--schema` and `--prefix`;
for Redis the prefix is the entire key namespace. Avoid passing credentials
on command lines; prefer environment injection. Never include connection
details in diagnostic output.

`jobloom ui` is a loopback-only Ops server. Select exactly one source:
`--dsn` mounts read-only `/api/v1/...` directly; `--endpoints` takes a fixed,
comma-separated list of `id=baseURL` entries. Bare URLs use positional IDs
`service1`, `service2`, etc. IDs are unique and match
`^[a-z][a-z0-9_]{0,31}$`. The server exposes a GET inventory at
`/services`: `{"services":[{"id":"books","base_path":"/services/books","permissions":["ops:read"]}]}`.
For a direct reader the sole ID is `local` with empty base_path. Federated
routes are `/services/{id}/api/v1/...`. This is one closed inventory:
no query parameters, alternate shapes, upstream URLs or secrets.
`permissions` is required on each entry, including when empty. These
[browser hints](webui.md) never replace server authorization.
The static entry and its bootstrap
are separate from authorization on this inventory and all API routes.

- `JOBLOOM_UI_TOKEN` enables caller Bearer authentication, including reads
  and inventory. Upstream credentials are separate, using
  `JOBLOOM_UPSTREAM_<UPPERCASE_ID>_TOKEN`. Never forward incoming headers,
  cookies or the caller's credential to a target.
- Caller and each upstream independently default to `ops:read`. Restrict via
  comma-separated `JOBLOOM_UI_SCOPES` and
  `JOBLOOM_UPSTREAM_<UPPERCASE_ID>_SCOPES`. Mutation requires
  `--allow-writes`, both credentials and the required scope on both sides.
  A read-only mount cannot enable mutations with credentials alone.
- Do not proxy arbitrary URLs, unrecognized methods, resource paths, request
  fields or redirects. Bound request and response sizes, forward only
  the authorized operation and return sanitized v1 views. Unsafe or malformed
  replies cannot confirm a write; signal `outcome_unknown` rather than retry.
- `--json` returns a single safe JSON result or a machine error. A successful
  manual dispatch confirms admission, not Job completion. Browser access
  to a live installation requires its own trusted host and security policy.

In the CLI use `health`, `queue stats`, `schedule list|run|pause|resume|runs`,
`run list|pause|resume|cancel|rerun-failed|clone`, and
`job list|attempts|retry|cancel|retry-batch`. Supply a single resource ID
as a positional argument or with `--id`; batch retry takes 1–100 separate
IDs. Page and filter flags match each operation's query parameters, using
`--job-type` and `--run-id` for the two underscored names. Source flags are
mutually exclusive; explicit sources take precedence over environment
defaults. The local UI listener accepts only its own literal loopback Host,
and rejects cross-origin browser access. This is not a public HTTP server.
