# Portable schedule clock

The calendar data, not a local OS or ICU installation, is authoritative.
All four SDKs distribute the same two UTF-8 JSON assets generated from
the public-domain IANA tzdb 2026f (POSIX time, no leap seconds). This
does not change UTC storage, the scope of an interval or the browser's
device-time formatting.

* `timezone-names.json`: look up the **entire** ASCII name in lowercase,
  without trimming. Accept IANA area/location names and their listed
  links, plus UTC and GMT. No other bare abbreviations, host-specific
  paths or numeric offsets. Use the returned spelling everywhere,
  including policy requests, callback identity and receipt comparison.
  Compare old spellings through the same lookup without mutating them
  on read. Diagnose unknown stored zones by schedule, do not guess.
  An unknown zone rejects automatic or manual execution with
  `invalid_state_transition` before a host policy call. Operators may
  still pause, retire or replace at an exact revision. Authorize the
  existing Enqueue definition with the original spelling and any
  replacement with its known, canonical zone. A rejected old target
  is never implicitly approved by a valid new one.
* `timezone-rules.json`: only needed for non-UTC Cron. Each canonical
  name selects two indexes into `tables`. Each table is a flat integer
  sequence `[initial_offset, utc_second, new_offset, ...]`. Offsets are
  seconds **east** of UTC, effective at equality. Binary search the
  transitions. For UTC seconds before `cycle` use the first index; from
  `cycle` use the second with `cycle + (seconds - cycle) % period`.
  The second table is one 400-year Gregorian cycle of the TZif recurrence
  starting in 2100. Fold the lookup only, never the occurrence timestamp.
  The generator checks the boundary and includes a three-day margin before
  the Unix epoch for wall-clock conversion.
* For a wall second W, candidate UTC instants are W minus the offsets
  found at W ± 86400. Round-trip them through the table: choose the
  earliest matching UTC instant **before** testing the cursor, or skip a
  gap. The generator rejects offsets of a day or more and transitions
  within 48 hours. Interval triggers never consult transition data.

## Refresh and deploy

Use CPython 3.12 with `tzdata==2026.6` **for generation only**. The
generator uses CPython's TZif reader to enumerate transitions, then checks
offsets against public ZoneInfo. No SDK needs that package or a download.
From the repository root:

```sh
python scripts/build-timezones.py --write
python scripts/sync-contracts.py --write
python scripts/build-timezones.py --check
python scripts/sync-contracts.py --check
```

When updating the pin, review alias changes and add a changed location to
[C28](../conformance/timezones.json). Roll all calendar writers (including
declaration endpoints, not just elected schedulers) together per namespace.
Pause them, inspect unknown IDs and policy allowlists, back up, upgrade,
then resume. An existing UTC occurrence is not moved by a data refresh;
use an explicit revision-guarded edit if the next fire needs recalculation.
Pure Job consumers need not participate. Never rely on CAS to reconcile
different proposed calendars.
