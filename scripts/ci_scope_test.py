"""A filtered run must still rebuild every consumer of a changed input."""

import unittest

from ci_scope import gates


class ScopeTests(unittest.TestCase):
    def test_browser_imports_and_embedded_hosts(self):
        for source in ("index.ts", "types.ts", "ordinal.ts", "shared/future.ts"):
            with self.subTest(source=source):
                selected = gates(["ts/src/" + source])
                self.assertEqual({key for key, run in selected.items() if run}, {"ts", "webui"})
        for source in ("go/worker.go", "rust/src/lib.rs"):
            self.assertTrue(gates([source])["webui"])

    def test_server_only_changes_and_renames(self):
        for path in ("ts/src/worker.ts", "ts/src/worker/lease.ts", "ts/src/sqlite.ts",
                     "ts/src/sql/driver.ts", "ts/src/redis/wire.ts", "ts/test/runtime.test.mjs"):
            selected = gates([path])
            self.assertTrue(selected["ts"])
            self.assertFalse(selected["webui"])
        self.assertTrue(gates(["ts/src/ordinal.ts", "ts/src/worker/ordinal.ts"])["webui"])
        self.assertTrue(gates(["python/examples/hello.py"])["website"])
        self.assertFalse(gates(["python/src/jobloom/runtime.py"])["website"])

    def test_full_sweep(self):
        for paths in (None, ["spec/v1/conformance/phase-labels.json"], ["scripts/check-native.py"],
                      ["webui/src/Details.tsx"], [".github/workflows/ci.yml"]):
            self.assertTrue(all(gates(paths).values()))
