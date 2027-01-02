"""Legacy scrapes and the complete scheduler progress extension are distinct profiles."""

import runpy
import unittest
from pathlib import Path

contract = runpy.run_path(str(Path(__file__).with_name("check-extensions.py")))
check_metrics = contract["check_metrics"]
AGE = "jobloom_scheduler_scan_in_progress_seconds"
FAILURES = "jobloom_scheduler_consecutive_failures"


def base_scrape():
    lines = []
    for name, kind in contract["METRICS"].items():
        lines.append(f"# TYPE {name} {kind}")
        if kind == "histogram":
            lines.extend(f'{name}_bucket{{le="{bound}"}} 0' for bound in contract["BUCKETS"])
            lines.extend([f"{name}_count 0", f"{name}_sum 0"])
        else:
            lines.append(f"{name} 0")
    return "\n".join(lines) + "\n"


class SchedulerProgressTests(unittest.TestCase):
    def test_legacy_or_complete_pair(self):
        base = base_scrape()
        age = f"# TYPE {AGE} gauge\n{AGE} 0.125\n"
        count = f"# TYPE {FAILURES} gauge\n{FAILURES} 3\n"
        check_metrics(base)
        check_metrics(base + age + count)
        check_metrics(base + age + count, require_progress=True)
        with self.assertRaises(ValueError):
            check_metrics(base, require_progress=True)
        for partial in (age, count):
            with self.assertRaises(ValueError):
                check_metrics(base + partial)

    def test_reject_invalid_progress(self):
        prefix = base_scrape() + f"# TYPE {AGE} gauge\n# TYPE {FAILURES} gauge\n"
        for age, count in (("-1", "0"), ("1e999", "0"), ("0", "0.5"), ("0", "-1")):
            with self.subTest(age=age, count=count), self.assertRaises(ValueError):
                check_metrics(prefix + f"{AGE} {age}\n{FAILURES} {count}\n")
        with self.assertRaises(ValueError):
            check_metrics(prefix + f'{AGE}{{id="x"}} 1\n{FAILURES} 0\n')
