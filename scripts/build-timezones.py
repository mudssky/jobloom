"""Compile the pinned public-domain IANA data; a build tool, not an SDK dependency."""

import argparse
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, _zoneinfo

import tzdata

ROOT = Path(__file__).resolve().parents[1] / "spec/v1/timezone"
SOURCE = Path(tzdata.__file__).parent / "zoneinfo"
VERSION = "2026f"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
DAY = 86_400
BEGIN = -3 * DAY
CYCLE = (datetime(2100, 1, 1, tzinfo=timezone.utc) - EPOCH).days * DAY
PERIOD = 146_097 * DAY
END = CYCLE + PERIOD


def names():
    """Use the release's own links, never the build machine's aliases."""
    zones, links = set(), {}
    for line in (SOURCE / "tzdata.zi").read_text().splitlines():
        if line.startswith("Z "):
            zones.add(line.split()[1])
        if line.startswith("L "):
            _, zone, alias = line.split()[:3]
            links[alias] = zone
    result = {}
    for key in sorted(zones | links.keys()):
        if "/" not in key and key not in {"UTC", "GMT"}:
            continue
        zone, seen = key, set()
        while zone in links:
            if zone in seen:
                raise ValueError(f"cyclic IANA link: {key}")
            seen.add(zone)
            zone = links[zone]
        if zone not in zones or not key.isascii() or key.lower() in result:
            raise ValueError(f"invalid IANA name: {key}")
        result[key.lower()] = "UTC" if zone in {"Etc/UTC", "Etc/GMT"} else zone
    return result


def rules(key):
    # The public API gives offsets, but not the set of change instants.
    # Only this offline CPython 3.12 tool needs the reference TZif reader.
    with (SOURCE / key).open("rb") as stream:
        raw = _zoneinfo.ZoneInfo.from_file(stream)
        stream.seek(0)
        zone = ZoneInfo.from_file(stream)

    def offset(second):
        local = (EPOCH + timedelta(seconds=second)).astimezone(zone)
        return int(local.utcoffset().total_seconds())

    changes = set(raw._trans_utc)
    last = max(changes, default=BEGIN)
    if last >= CYCLE:
        raise ValueError(f"{key}: explicit transitions exceed repeat boundary")
    tail = raw._tz_after
    if hasattr(tail, "transitions"):
        for year in range(1969, 2502):
            start, end = tail.transitions(year)
            for at, before in ((start, tail.std), (end, tail.dst)):
                utc = at - int(before.utcoff.total_seconds())
                if utc > last:
                    changes.add(utc)
    past, future = [offset(BEGIN)], [offset(CYCLE)]
    previous = BEGIN - 2 * DAY
    for when in sorted(t for t in changes if BEGIN < t <= END):
        before, after = offset(when - 1), offset(when)
        if before == after:
            continue
        if when - previous <= 2 * DAY or when in (CYCLE, END):
            raise ValueError(f"{key}: unsupported transition spacing or cycle boundary")
        table = past if when < CYCLE else future
        if before != table[-1] or max(abs(before), abs(after)) >= DAY:
            raise ValueError(f"{key}: invalid offset at {when}")
        table.extend((when, after))
        previous = when
    if past[-1] != future[0] or future[-1] != offset(END) or offset(END) != future[0]:
        raise ValueError(f"{key}: discontinuous recurrence")
    return tuple(past), tuple(future)


def compile_data():
    if tzdata.IANA_VERSION != VERSION:
        raise ValueError(f"expected IANA {VERSION}, found {tzdata.IANA_VERSION}")
    aliases = names()
    tables, zones = {}, {}
    for name in sorted(set(aliases.values())):
        zones[name] = [tables.setdefault(table, len(tables)) for table in rules(name)]
    return {"timezone-names.json": aliases,
            "timezone-rules.json": {"version": VERSION, "cycle": CYCLE, "period": PERIOD,
                                    "zones": zones, "tables": list(tables)}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    write = parser.parse_args().write
    for name, data in compile_data().items():
        dest = ROOT / name
        body = (json.dumps(data, separators=(",", ":"), sort_keys=True) + "\n").encode()
        if write:
            dest.write_bytes(body)
        elif not dest.is_file() or dest.read_bytes() != body:
            raise SystemExit(f"{name} out of date; run build-timezones.py --write")
        print(VERSION, name, len(body))
    lua = ROOT.parent / "redis/dispatch.lua"
    original = lua.read_bytes()
    names_json = (ROOT / "timezone-names.json").read_bytes().strip()
    if b"]=]" in names_json:
        raise ValueError("unexpected Lua delimiter in IANA names")
    updated, n = re.subn(rb"zone_names = decode\(\[=\[.*?\]=\]\)",
                         lambda _: b"zone_names = decode([=[" + names_json + b"]=])", original)
    if n != 1:
        raise ValueError("missing or duplicate Redis name table")
    if write and updated != original:
        lua.write_bytes(updated)
    elif updated != original:
        raise SystemExit("Redis timezone table is stale; run build-timezones.py --write")
