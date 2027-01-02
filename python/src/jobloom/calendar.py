"""Millisecond arithmetic and the portable, numeric v1 cron grammar."""

from __future__ import annotations

import json
import re
import time
from bisect import bisect_right
from datetime import datetime, timedelta, timezone
from functools import cache, lru_cache
from importlib.resources import files

from .errors import fail, require

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MAX_MS = 99_999_999_999_999
_FIELDS = ((0, 59), (0, 59), (0, 23), (1, 31), (1, 12), (0, 6))
_TERM = re.compile(r"(\*|[0-9]+)(?:-([0-9]+))?(?:/([0-9]+))?")


@cache
def _zones() -> dict[str, str]:
    return json.loads(
        files("jobloom").joinpath("assets/timezone-names.json").read_bytes()
    )


def normalize_timezone(name: str) -> str | None:
    """Resolve only names in the shared catalog, never machine-local aliases."""
    if name == "UTC":
        return name
    return _zones().get(name.lower()) if name.isascii() else None


@cache
def _rules() -> dict:
    data = json.loads(
        files("jobloom").joinpath("assets/timezone-rules.json").read_bytes()
    )
    data["tables"] = [(row[1::2], row[::2]) for row in data["tables"]]
    return data


def _offset(zone: str, second: int) -> int:
    if zone == "UTC":
        return 0
    rules = _rules()
    cycle = rules["cycle"]
    future = second >= cycle
    if future:
        second = cycle + (second - cycle) % rules["period"]
    times, offsets = rules["tables"][rules["zones"][zone][future]]
    return offsets[bisect_right(times, second)]


def _earliest(zone: str, wall: int) -> int | None:
    # The shared compiler verifies at most one transition within this
    # window. The old offset gives the first fold; a gap never round-trips.
    before = _offset(zone, wall - 86400)
    candidate = wall - before
    if _offset(zone, candidate) == before:
        return candidate
    after = _offset(zone, wall + 86400)
    candidate = wall - after
    return candidate if _offset(zone, candidate) == after else None


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


def instant(value: int | datetime) -> int:
    """Normalize an aware instant to UTC milliseconds without floating point."""
    if isinstance(value, datetime):
        require(value.utcoffset() is not None)
        value = (value - EPOCH) // timedelta(milliseconds=1)
    require(type(value) is int and 0 <= value <= MAX_MS)
    return value


def stamp(ms: int) -> str:
    value = EPOCH + timedelta(milliseconds=instant(ms))
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _field(field: str, lo: int, hi: int, *, day: bool) -> tuple[int, ...]:
    values: set[int] = set()
    for term in field.split(","):
        match = _TERM.fullmatch(term)
        if not match:
            raise ValueError("invalid_argument: invalid cron term")
        start, end, stride = match.groups()
        step = int(stride or 1)
        if start == "*":
            if term != field or end:
                raise ValueError("invalid_argument: do not mix * with lists or ranges")
            if day and stride and step == 1:
                raise ValueError("invalid_argument: use a standalone * for all days")
            left, right = lo, hi
        else:
            if stride and not end:
                raise ValueError("invalid_argument: use */N or an explicit A-B/N range")
            left, right = int(start), int(end or start)
        if not lo <= left <= right <= hi or not 1 <= step <= hi - lo + 1:
            raise ValueError("invalid_argument: cron field out of range")
        values.update(range(left, right + 1, step))
    return tuple(sorted(values))


@lru_cache(maxsize=256)
def cron_plan(expression: str) -> tuple[tuple[int, ...], ...]:
    if len(expression) > 4096 or not re.fullmatch(r"[0-9 *,/-]+", expression):
        raise ValueError("invalid_argument: invalid cron")
    fields = expression.split()
    if len(fields) == 5:
        fields.insert(0, "0")
    if len(fields) != 6:
        raise ValueError("invalid_argument: expected 5 or 6 cron fields")
    return tuple(
        _field(value, *_FIELDS[i], day=i in (3, 5)) for i, value in enumerate(fields)
    )


def supported_calendar(zone: str, expr: str | None) -> bool:
    """Keep historical definitions readable, but never execute another dialect."""
    if normalize_timezone(zone) is None:
        return False
    if expr is not None:
        try:
            cron_plan(expr)
        except ValueError:
            return False
    return True


def next_cron(expression: str, zone: str, now: int) -> int:
    """Find a strictly later UTC occurrence, skipping gaps and the second fold."""
    seconds, minutes, hours, days, months, weekdays = cron_plan(expression)

    parts = expression.split()
    restricted = parts[-3] != "*" and parts[-1] != "*"
    canonical = normalize_timezone(zone)
    require(canonical is not None)
    local = EPOCH + timedelta(
        seconds=instant(now) // 1000 + _offset(canonical, now // 1000)
    )
    day = local.date()
    # This also covers the eight-year leap-day gap around a non-leap century.
    for offset in range(9 * 366):
        date = day + timedelta(days=offset)
        if date.month not in months:
            continue
        dom, dow = date.day in days, date.isoweekday() % 7 in weekdays
        if restricted:
            matches = dom or dow
        else:
            matches = dom and dow
        if not matches:
            continue
        for h in hours:
            if not offset and h < local.hour:
                continue
            for m in minutes:
                if not offset and (h, m) < (local.hour, local.minute):
                    continue
                for s in seconds:
                    if not offset and (h, m, s) <= (
                        local.hour,
                        local.minute,
                        local.second,
                    ):
                        continue
                    wall = (date - EPOCH.date()).days * 86400 + h * 3600 + m * 60 + s
                    candidate = _earliest(canonical, wall)
                    if candidate is not None and candidate * 1000 > now:
                        return instant(candidate * 1000)
    fail("invalid_argument")
