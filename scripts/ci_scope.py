"""Map NUL-delimited paths from git diff --no-renames to CI gates."""

import argparse
import os
import sys

SDKS = ("rust", "go", "python", "ts")
SITE_FILES = {"README.md", "README.zh-CN.md", "LICENSE", "ts/README.md",
              "rust/Cargo.toml", "go/go.mod", "python/pyproject.toml", "ts/package.json"}
SITE_DIRS = ("website/", *(f"{sdk}/examples/" for sdk in SDKS))
# website/src/bundles.ts packages SDK sources, not just examples. The static
# tests also compare install commands with every SDK README.
BUNDLE_FILES = {"rust/Cargo.lock", "go/go.sum", "ts/package-lock.json", "ts/tsconfig.json",
                *(f"{sdk}/README.md" for sdk in SDKS)}
BUNDLE_DIRS = ("python/src/jobloom/", "rust/src/", "rust/contracts/", "rust/webui/",
               "go/internal/contracts/", "go/webui/assets/", "ts/src/", "ts/contracts/")


def bundle_input(path):
    if path in BUNDLE_FILES or path.startswith(BUNDLE_DIRS):
        return True
    return (path.startswith("go/") and path.endswith(".go")
            and not path.endswith("_test.go") and not path.startswith("go/internal/conformance/"))


def browser_input(path):
    # Vite imports the browser SDK source directly. New shared modules must
    # trigger a rebuild by default; only skip known server-only entrypoints.
    return (path.startswith("ts/src/")
            and not path.startswith(("ts/src/worker/", "ts/src/redis/", "ts/src/sql/"))
            and path not in {"ts/src/worker.ts", "ts/src/redis.ts", "ts/src/sqlite.ts", "ts/src/postgres.ts"})


def gates(paths):
    if paths is None or any(p.startswith(("spec/", "scripts/", ".github/", "webui/")) for p in paths):
        return dict.fromkeys((*SDKS, "webui", "website", "bundles", "alerts"), True)
    enabled = {sdk: any(p.startswith(sdk + "/") for p in paths) for sdk in SDKS}
    enabled["alerts"] = any(p.startswith("docs/prometheus/") for p in paths)
    enabled["webui"] = enabled["go"] or enabled["rust"] or any(browser_input(p) for p in paths)
    enabled["website"] = any(p in SITE_FILES or p.startswith(SITE_DIRS) for p in paths)
    enabled["bundles"] = enabled["website"] or any(bundle_input(p) for p in paths)
    return enabled


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true")
    changed = None if parser.parse_args().all else os.fsdecode(sys.stdin.buffer.read()).split("\0")
    for name, run in gates(changed).items():
        print(f"{name}={str(run).lower()}")
