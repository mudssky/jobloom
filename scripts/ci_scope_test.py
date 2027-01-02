"""A filtered run must still rebuild every consumer of a changed input."""

import unittest

from ci_scope import gates


class ScopeTests(unittest.TestCase):
    def test_alert_examples_run_without_sdk_rebuilds(self):
        for name in ("jobloom.rules.yml", "jobloom.test.yml"):
            selected = gates(["docs/prometheus/" + name])
            self.assertEqual({key for key, run in selected.items() if run}, {"alerts"})

    def test_browser_imports_and_embedded_hosts(self):
        for source in ("index.ts", "types.ts", "ordinal.ts", "shared/future.ts"):
            with self.subTest(source=source):
                selected = gates(["ts/src/" + source])
                self.assertEqual({key for key, run in selected.items() if run}, {"ts", "webui", "bundles"})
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

    def test_download_inputs_need_static_checks_not_the_browser(self):
        for path in (
            "go/go.sum", "go/jobloom.go", "go/backend/sqlite/backend.go",
            "go/internal/contracts/dispatch.lua", "go/webui/assets/assets/app.js",
            "rust/src/lib.rs", "rust/Cargo.lock", "rust/contracts/sqlite.sql", "rust/webui/index.html",
            "ts/src/worker/calendar.ts", "ts/contracts/timezone-names.json", "ts/package-lock.json",
            "ts/tsconfig.json", "python/src/jobloom/calendar.py", "python/src/jobloom/assets/postgres.sql",
            "go/README.md", "rust/README.md", "python/README.md",
        ):
            with self.subTest(path=path):
                selected = gates([path])
                self.assertTrue(selected["bundles"])
                self.assertFalse(selected["website"])
        for path in ("go/worker_test.go", "go/internal/conformance/config.go", "ts/test/config.test.mjs",
                     "python/tests/test_ops.py", "rust/tests/config.rs", "docs/verification.md"):
            self.assertFalse(gates([path])["bundles"], path)
        for path in ("website/src/bundles.ts", "python/examples/basic.py", "go/go.mod", "ts/package.json"):
            selected = gates([path])
            self.assertTrue(selected["website"] and selected["bundles"], path)

    def test_full_sweep(self):
        for paths in (None, ["spec/v1/conformance/phase-labels.json"], ["scripts/check-native.py"],
                      ["webui/src/Details.tsx"], [".github/workflows/ci.yml"]):
            self.assertTrue(all(gates(paths).values()))
