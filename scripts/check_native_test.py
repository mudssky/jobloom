"""Native runner diagnostics and historical Redis script selection."""

import runpy
import unittest
from pathlib import Path

runner = runpy.run_path(str(Path(__file__).with_name("check-native.py")))
source = runner["redis_cutover_source"]
SCRIPT = "JOBLOOM_TEST_REDIS_0002_SCRIPT"
ALIAS = "JOBLOOM_TEST_REDIS_0002"


class PythonFailureTests(unittest.TestCase):
    def test_only_exact_backend_ids_are_safe_parameters(self):
        label = runner["python_failure_name"]
        for test in ("test_C63_due_cursor_ties_and_ineligible_page",
                     "test_atomic_admission_expired_retry_and_clone_bounds"):
            for backend in ("memory", "sqlite", "postgres", "redis"):
                name = f"{test}[{backend}]"
                self.assertEqual(label(name), name)
            for suffix in ("", "[PRIVATE]", "[redis-PRIVATE]", "[sqlite][PRIVATE]", "[postgres"):
                self.assertEqual(label(test + suffix), test)
        self.assertEqual(label("test_invalid\nPRIVATE[redis]"), "<unknown>")


class RedisCutoverTests(unittest.TestCase):
    def test_historical_source_is_relative_to_the_runner(self):
        for sdk in ("go", "rust", "python", "ts"):
            with self.subTest(sdk=sdk):
                self.assertFalse(source(sdk, {}))
                env = {SCRIPT: "old.lua"}
                self.assertTrue(source(sdk, env))
                self.assertEqual(env[SCRIPT], str(Path("old.lua").absolute()))

    def test_go_alias_and_conflicts(self):
        for env in ({ALIAS: "old.lua"}, {ALIAS: "old.lua", SCRIPT: "old.lua"}):
            self.assertTrue(source("go", env))
            self.assertEqual(env, {SCRIPT: str(Path("old.lua").absolute())})
        with self.assertRaisesRegex(SystemExit, f"Conflicting {SCRIPT} and {ALIAS}"):
            source("go", {SCRIPT: "old.lua", ALIAS: "different.lua"})
        self.assertFalse(source("ts", {ALIAS: "old.lua"}))
