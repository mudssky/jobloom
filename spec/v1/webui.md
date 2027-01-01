# Browser console and static mounts

The production WebUI uses [Ops v1](ops.md), not storage rows. Its only network
authority is the origin and path prefix that served it. The host owns routing,
authentication, CSRF policy, framing and lifecycle. Mounting an SDK, UI or CLI
viewer must not start a Worker. The console does not install a service worker,
require a CDN, or package the offline prototype or its simulated data.

## Bootstrap

Serve the document at the mount **with a trailing slash** or `index.html`,
e.g. `/_jobloom/`. Resolve assets, bootstrap, service inventory and API relative
to this directory. Serve only known static files; no SPA fallback for missing
assets, unknown paths or API errors. Public static files have no secrets.
`GET jobloom-config.json` is a UI bootstrap, not a core Ops operation:

```json
{"source":"single","layout":"embed","permissions":["ops:read"]}
```

- `single`: use the mount itself as the Ops service base. `permissions` is
  a list of UI affordances for the host. Default to read only. A host may
  advertise control, replay, maintenance and dispatch independently, but must still authorize every
  request. The bundle works as plain files beside an existing Ops adapter.
- `gateway`: the Go CLI uses `{"source":"gateway","layout":"standalone"}`.
  Request `GET services?permissions=1` from the same mount. Authorization is
  identical to the existing inventory. Only for this explicit query, extend
  each service with a `permissions` array: the permitted intersection of
  caller and target grants, excluding writes unless both credentials and
  the write switch are present. A direct viewer advertises reads only.
  Preserve the legacy `GET services` response byte shape. No response
  contains tokens, connection strings, target URLs or cookie data.
- Only allow a single direct entry `{"id":"local","base_path":""}` or
  unique configured gateway IDs with exact `/services/{id}` base paths.
  Append the latter to the **mount**, not the site root. Reject arbitrary
  targets, credentials, protocol-relative paths and redirects. Never follow
  an untrusted URL, including a URL from the browser query or an API response.

## Layout and credentials

`layout=standalone` uses a sidebar. `layout=embed` uses horizontal local
navigation without a second global shell. An iframe with `color-scheme` on
the host can drive `theme=auto` through the browser's colour preference.
`theme=light` and `theme=dark` override it. Use `lang=zh-CN` or `lang=en`
to set the initial interface locale at the host mount. An omitted or
`auto` language selects the first supported browser preference (Chinese
or English, falling back to English), and follows preference changes while
automatic. A manual selection applies immediately within the page. Update
document language, title, accessibility labels, confirmations and errors
as well as number, date and duration formatting. Never translate backend
IDs, service names, cron syntax, machine codes or trace data. A locale or
theme switch is not an identity or scope change: it must not discard filters,
change the pending target, replay a mutation or refetch the list.
These are cosmetic parameters
only; do not interpret arbitrary query fields as configuration. Use a
same-origin frame by default. Do not rely on messages from a parent window.

Use verified host sessions or a caller Bearer credential kept only in volatile
page memory, never in URLs, browser storage or logs. A CLI token protects the
inventory and API, not public static assets. Never distribute upstream tokens
to the browser. Opening an authorization dialog grants nothing. Drop cached
data, outstanding reads, selection and confirmations on identity change.
Do not enable or infer writes from a client role, a URL, or a read succeeding.

## Interaction semantics

- Keep independent read failures, cursors and caches per service. Scope a
  selection, drawer, confirmation and command to one immutable target; clear
  stale selections across services or filters. Apply exact server filters and
  keep pagination per service; local search names the loaded range. A missing
  or failed service is not an empty queue. Label partial totals.
- Queue counters come from `queueStats`. There is no unbounded historical
  series endpoint in v1. If plotting recent activity, label the bounded
  **sample** of retained Job views, bucket by finished_at and show the time
  window. A replay can change that sample. Do not present it as immutable
  attempt history, or synthesize a rate from placeholder data.
- Use the service clock for lag, skip disabled/paused schedules. Separate
  lifecycle from control state. Run progress includes all terminal items;
  throughput and ETA are estimates, unavailable when not meaningful.
- Confirm the service, operation and target before a write. Disable duplicate
  submissions. Never silently retry or reroute one, including after a network
  error or ambiguous acknowledgement. Show the stable error code and a safe
  explanation. For Run Now distinguish HTTP 202 from completion and inspect
  the execution history. For batch retry handle every item in input order.
- Config edits target a single layer. Show inherited values as hints without
  copying them into the draft. Send `expected_revision: 0` for a new layer
  and the revision seen when editing began for an update. A background
  refresh must not replace the draft or silently rebase it. Confirm deletes
  separately: the delete operation has no revision precondition.
- Do not automatically subscribe to optional telemetry routes or expose a
  proxy to arbitrary paths. Use only the [core Ops operations](openapi.yaml).

## Step timeline (M10)

Only fetch the [bounded timeline](ops.md#step-timeline-m10) for the
selected Job with read access. Scope it by identity, service and Job ID;
discard stale replies on changes. Reuse existing bounded refresh while
the drawer is visible. Do not add list-row requests or a new timer per
step. Never infer steps from phases or attempt counts.

Show the commit ordinal, reviewed label if any, commit time and attempt;
distinguish a later reuse and its attempt/time from the original commit.
Present no checkpoints, missing/cleaned Job, unavailable old capability,
permission denial and read failure separately. Never render a key or raw
output, offer a rerun button for a step, or include private material in
diagnostics, DOM attributes or URLs. Existing Job controls are independent.

## Governance (M8)

- Use the [governance operations](ops.md#governance-operations-m8) only
  after positive per-service capability and grant checks. Require a valid
  pause listing for queue controls and a valid dead-job preview for replay.
  A bounded expiry pass requires a governance-capable service and its own
  explicit `ops:maintenance` grant; it never deletes history. An unsupported
  route is not an empty list. Read-only, unsupported or disconnected
  targets send no control requests. Do not infer support from `v1`.
- Show the queue and type pause independently of a draining Worker,
  paused Run or saturated cap. Resuming one scope is not “all clear”.
  Never hide a queue pause behind a type filter or incomplete page.
- Preview standalone dead Jobs, showing the filters, service, selection
  size and rate. Freeze the exact IDs **and decimal tokens** on confirmation.
  Clear selection on service, filter, identity or page change. A background
  refresh cannot silently substitute a new death of the same Job.
  Distinguish requeued, changed, failed and unknown results. On disconnect
  refresh from the original service before offering a new confirmation.
  No raw keys or error text in the UI, URLs, storage or notifications.

## Dispatch tracking (M9)

- Use the SDK's pinned name list for the schedule time zone, default UTC,
  allow recognized aliases, and submit the canonical spelling. Explain
  that a Cron uses this zone and timestamps are displayed in the device's
  zone. Do not use the device's ICU to compute the next occurrence.

- Use a successful [definitions read](ops.md#dispatch-operations-m9)
  to detect this profile per service. A missing route is not an empty
  inventory. Preserve old service reads and callback controls. Do not use
  the legacy control path to work around a missing or denied dispatch grant.
- Distinguish callback and Enqueue from CAS and leader. Show the intended
  service, queue, type, cadence, local time zone and exact revision before
  confirmation. A write requires host-advertised `ops:dispatch`; target
  authorization is still server-side. Never load a private payload into
  an editor. Require fresh approved input on replacement; clear it on
  identity, target or service change. Do not persist or echo it.
- Show pause separately from retirement. An exact ID check distinguishes
  absent, live and retired. Explicitly confirm recreation against the
  observed tombstone. Never substitute revision zero, auto-retry a 409
  or move an old confirmation to another service or revision.
- Generate one manual request ID per confirmed intent. A delivery receipt
  or dedup hit does **not** mean the Job succeeded. Show the current
  outcome separately, including retries, death and missing history.
  On an unknown response reconcile the original service's history before
  offering another action. Never silently mint a replacement ID.
- Keep finish snapshots in descending generation order, even after a Run
  reopens. Distinguish a condition miss, no configured history, truncated
  history and a no-longer-retained Job. Resolve each delivery or finish
  link by service and exact Job ID only. Never infer one from a name,
  current batch counters or a matching Job on another service.
