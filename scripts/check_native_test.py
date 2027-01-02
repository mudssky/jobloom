"""C76 must not silently skip or substitute a requested historical script."""

import runpy
import unittest
from pathlib import Path

source = runpy.run_path(str(Path(__file__).with_name("check-native.py")))["redis_cutover_source"]
SCRIPT = "JOBLOOM_TEST_REDIS_0002_SCRIPT"
ALIAS = "JOBLOOM_TEST_REDIS_0002"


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
