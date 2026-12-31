import unittest

from jobloom import (
    CachePolicy,
    DatabaseNamingConfig,
    ExecutionResult,
    RateLimitPolicy,
    RetryPolicy,
    ScheduleDef,
)


class ContractTests(unittest.TestCase):
    def test_names_are_dialect_aware(self):
        names = DatabaseNamingConfig(schema="tasks", table_prefix="q_")
        self.assertEqual(names.table("jobs"), '"tasks"."q_jobs"')
        self.assertEqual(names.table("jobs", dialect="sqlite"), '"q_jobs"')
        self.assertEqual(
            DatabaseNamingConfig(table_prefix="").table("runs"), '"jobloom_runs"'
        )
        for prefix in ["a.b", "A", "a" * 41, "1jobs", "tasks ", "x;"]:
            with self.assertRaises(ValueError):
                DatabaseNamingConfig(table_prefix=prefix).table("jobs")
        for logical in ("host_table", None, []):
            with self.assertRaisesRegex(ValueError, "unknown dialect or logical table"):
                names.table(logical)

    def test_schedules(self):
        self.assertEqual(ScheduleDef.every("sync", 30).name, "sync")
        self.assertEqual(ScheduleDef.cron("sync", "*/5 * * * *").timezone, "UTC")
        ScheduleDef.cron("daily", "0 0 1 1,2 * 1-6")
        for config in [
            {},
            {"interval_seconds": 0},
            {"interval_seconds": True},
            {"interval_seconds": 5, "cron_expr": "* * * * *"},
            {"interval_seconds": 5, "timezone": "Not/Here"},
            *({"cron_expr": v} for v in ("", "0 1 @ * *", "0 28 * * *", "*/0 * * * *")),
        ]:
            with self.assertRaises(ValueError):
                ScheduleDef(id="demo", **config)

    def test_policy_boundaries(self):
        self.assertEqual(RetryPolicy().max_attempts, 3)
        self.assertEqual(ExecutionResult.completed([False, 1]).result_json, [False, 1])
        self.assertEqual(
            ExecutionResult.retry("later", retry_after_ms=0).retry_after_ms, 0
        )
        with self.assertRaises(ValueError):
            ExecutionResult.retry("later", retry_after_ms=-1)
        with self.assertRaises(ValueError):
            RetryPolicy(max_attempts=0)
        with self.assertRaises(ValueError):
            RateLimitPolicy("cdn", max_concurrency=0)
        with self.assertRaises(ValueError):
            CachePolicy(True, 0)
