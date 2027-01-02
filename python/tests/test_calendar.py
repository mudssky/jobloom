from datetime import datetime

import pytest

from jobloom import JobLoomError, ScheduleDef
from jobloom.calendar import instant, stamp


@pytest.mark.parametrize(
    ("expression", "after", "expected"),
    [
        ("0 0 29 2 *", "2096-02-29T00:00:00", "2104-02-29T00:00:00.000Z"),
        ("0 0 13 * 1", "2026-01-01T00:00:00", "2026-01-05T00:00:00.000Z"),
        ("0 0 13 * 1", "2026-01-12T00:00:00", "2026-01-13T00:00:00.000Z"),
        ("0 0 1-31 * 1", "2026-01-01T00:00:00", "2026-01-02T00:00:00.000Z"),
        ("15-59/20 9 * * 1-5", "2026-01-02T09:15:00", "2026-01-02T09:35:00.000Z"),
        ("0 0 * * 0", "2026-01-01T00:00:00", "2026-01-04T00:00:00.000Z"),
    ],
)
def test_numeric_cron(expression, after, expected):
    start = instant(datetime.fromisoformat(after + "+00:00"))
    assert stamp(ScheduleDef.cron("s", expression).next_after(start, start)) == expected


def test_non_hour_fold_and_invalid_boundaries():
    s = ScheduleDef.cron("s", "45 1 * * *", timezone="Australia/Lord_Howe")
    before = instant(datetime.fromisoformat("2026-04-04T13:00:00+00:00"))
    first = s.next_after(before, before)
    assert stamp(first) == "2026-04-04T14:45:00.000Z"
    assert stamp(s.next_after(first, first)) == "2026-04-05T15:15:00.000Z"
    with pytest.raises(JobLoomError, match="invalid_argument"):
        ScheduleDef.cron("impossible", "0 0 31 2 *").next_after(before, before)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        instant(datetime(2026, 1, 1))
    for expression in (
        "0 0 *-5 * *",
        "0 0 4-1 * *",
        "0 0 ? * 7",
        "*/0 * * * *",
        "0 1, * * *",
    ):
        with pytest.raises(ValueError):
            ScheduleDef.cron("s", expression)
