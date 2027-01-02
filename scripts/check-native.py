"""Run one real native matrix and require every applicable non-interop vector."""

import argparse
import json
import os
import re
import runpy
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

import yaml
from disposable import SERVICES, isolated_service

ROOT = Path(__file__).resolve().parents[1]
CHECK = runpy.run_path(str(ROOT / "scripts/check-conformance.py"))
RUST_TARGETS = {"conformance_memory": "memory", "sql_postgres": "postgres",
                "sqlite": "sqlite", "redis": "redis", "redis_faults": "redis"}


def rust_cases(log):
    """Keep the test binary name: C01 on Memory is not a PG result."""
    target = None
    calendar = False
    for line in log.splitlines():
        if "Running " in line:
            path = re.search(r"Running tests/([a-z_]+)\.rs ", line)
            target = path[1] if path else None
        if re.search(r"^test result:.*; [1-9][0-9]* ignored", line):
            raise SystemExit("Rust matrix contains ignored tests")
        result = re.fullmatch(r"test (c([0-9]{2})_\w+) \.\.\. ok", line)
        if not result:
            continue
        test, code = result[1], "C" + result[2]
        backend = RUST_TARGETS.get(target)
        if target == "ops" and code in {"C29", "C49", "C50", "C51", "C73", "C74", "C84"}:
            backend = test.removeprefix(code.lower() + "_")
        if target == "runtime" and test == "c28_cron_dst_and_fixed_rate_coalescing":
            calendar = True
        if backend:
            yield backend, code, f"{target}::{test}"
    if not calendar:
        raise SystemExit("Missing Rust C28 time-zone vectors")


def go_cases(log):
    module = "github.com/mudssky/jobloom/go"
    packages = {module: "memory", **{f"{module}/backend/{name}": name
                                   for name in ("postgres", "sqlite", "redis")}}
    contention = set()
    for line in log.splitlines():
        if not line.startswith("{"):
            continue
        event = json.loads(line)
        test = event.get("Test")
        if not test:
            continue
        if event["Action"] in {"skip", "fail"}:
            raise SystemExit(f"Go matrix did not execute {test} successfully")
        backend = packages.get(event["Package"])
        if event["Action"] == "pass" and backend:
            if test.endswith("/worker-contention"):
                contention.add(backend)
            case = re.search(r"C[0-9]{2}(?![0-9])", test)
            if case:
                yield backend, case[0], f"{event['Package']}:{test}"
    if contention != set(packages.values()):
        raise SystemExit("Missing Go worker contention coverage")


def python_failure_name(name):
    """Pytest IDs can contain private data; keep only an exact backend parameter."""
    test, _, params = name.partition("[")
    if not re.fullmatch(r"test_[A-Za-z0-9_]+", test):
        return "<unknown>"
    if params.endswith("]") and params[:-1] in CHECK["BACKENDS"]:
        return name
    return test


def python_cases(log):
    """Read pytest's machine report, not dots or stdout from the test."""
    root = ET.fromstring(log)
    for case in root.iter("testcase"):
        if any(case.find(tag) is not None for tag in ("failure", "error", "skipped")):
            raise SystemExit("Python matrix contains a failed or skipped test")
        name = case.get("name", "")
        match = re.fullmatch(r"test_(C[0-9]{2})_\w+\[(memory|sqlite|postgres|redis)\]", name)
        if match:
            yield match[2], match[1], case.get("classname", "") + "::" + name


def ts_cases(log):
    """Require individual successful tests and a clean, complete TAP footer."""
    footer = dict(re.findall(r"^# (tests|pass|skip\w*|fail|cancelled|todo) (\d+)$", log, re.MULTILINE))
    if (not footer.get("tests") or footer["tests"] != footer.get("pass")
            or any(footer.get(key) != "0" for key in ("skipped", "fail", "cancelled", "todo"))):
        raise SystemExit("TypeScript matrix failed, skipped tests or returned incomplete TAP")
    for line in log.splitlines():
        if re.search(r"^\s*(?:not ok\b|ok\b.*#\s*(?:SKIP|TODO)\b)", line, re.IGNORECASE):
            raise SystemExit("TypeScript matrix contains a skipped or unsuccessful test")
        match = re.fullmatch(r"ok \d+ - ((memory|sqlite|postgres|redis) (C[0-9]{2}) .+)", line)
        if match:
            yield match[2], match[3], match[1]


READERS = {"rust": rust_cases, "go": go_cases, "python": python_cases, "ts": ts_cases}


def reports(sdk, log):
    doc = yaml.safe_load(CHECK["SCENARIOS"].read_text(encoding="utf-8"))
    ids = CHECK["check_vectors"](doc)
    found = defaultdict(list)
    for backend, code, test in READERS[sdk](log):
        found[backend, code].append(test)
    complete = []
    for suite, scope in doc["coverage"].items():
        if suite == "interop":
            continue
        for backend in scope["backends"]:
            results = []
            for code in scope["cases"]:
                tests = found[backend, code]
                if not tests:
                    raise SystemExit(f"No passed test for {sdk}/{backend}/{suite}/{code}")
                results.append({"id": code, "test": ", ".join(tests), "status": "passed"})
            report = {"spec_version": "v1", "sdk": sdk, "backend": backend,
                      "suite": suite, "results": results}
            CHECK["check_evidence"](report, ids, doc["coverage"])
            complete.append(report)
    return complete


def redis_cutover_source(sdk, env):
    """Resolve before the runner switches to the SDK directory. Each SDK pins the hash."""
    key = "JOBLOOM_TEST_REDIS_0002_SCRIPT"
    alias = "JOBLOOM_TEST_REDIS_0002"
    path = env.get(key)
    if sdk == "go" and env.get(alias):
        legacy = env.pop(alias)
        if path and legacy != path:
            raise SystemExit(f"Conflicting {key} and {alias}; unset the legacy alias")
        path = legacy
    if path:
        env[key] = os.path.abspath(path)
    return bool(path)


def run(opts, env, work):
    xml = work / "results.xml"
    if opts.sdk == "rust":
        cmd = ["cargo", "test", "--color=never", "--locked", "--all-targets", "--all-features",
               "--", "--include-ignored", "--test-threads=4"]
    elif opts.sdk == "python":
        cmd = [sys.executable, "-m", "pytest", "-q", "tests", "--junitxml", str(xml)]
    elif opts.sdk == "ts":
        subprocess.run(["npm", "run", "build"], cwd=ROOT / "ts", check=True)
        tests = sorted(p.name for p in (ROOT / "ts/test").glob("*.test.mjs"))
        cmd = ["node", "--test", "--test-reporter=tap", *("test/" + t for t in tests)]
    else:
        env["CGO_ENABLED"] = "1" if opts.race else "0"
        cmd = ["go", "test", "-json", "-count=1", *(["-race"] if opts.race else []), "./..."]
    print(f"Running {opts.sdk} integration tests" + (" with race detection" if opts.race else ""),
          flush=True)
    process = subprocess.run(cmd, check=False, cwd=ROOT / opts.sdk, env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True)
    if process.returncode:
        # Only report the failing tests, never browser requests or raw driver errors.
        for line in process.stdout.splitlines():
            if opts.sdk == "go" and line.startswith("{"):
                event = json.loads(line)
                if event.get("Action") == "fail":
                    print(event.get("Package"), event.get("Test", "build or package failure"))
            elif opts.sdk == "rust" and line.startswith("test ") and line.endswith(" FAILED"):
                print(line)
            elif opts.sdk == "ts" and line.startswith("not ok "):
                print("Failed TypeScript test", line.split(" - ", 1)[0])
        if opts.sdk == "python" and xml.exists():
            for case in ET.parse(xml).iter("testcase"):
                if case.find("failure") is not None or case.find("error") is not None:
                    print("Failed Python test", python_failure_name(case.get("name", "")))
        raise SystemExit("Native runner failed. Run the SDK suite directly on a disposable database.")
    log = xml.read_text(encoding="utf-8") if opts.sdk == "python" else process.stdout
    return reports(opts.sdk, log)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", choices=tuple(READERS))
    parser.add_argument("--race", action="store_true", help="Go race detector only")
    parser.add_argument("--monitor", action="store_true",
                        help="capture and validate real metrics, SSE and webhook samples (requires jsonschema)")
    parser.add_argument("--evidence-dir", type=Path)
    opts = parser.parse_args()
    env = os.environ.copy()
    if opts.race and opts.sdk != "go":
        parser.error("--race requires Go")
    historical = redis_cutover_source(opts.sdk, env)
    for backend in SERVICES:
        isolated_service(backend)
    with tempfile.TemporaryDirectory(prefix="jobloom-native-") as tmp:
        work = Path(tmp)
        if opts.monitor:
            samples = Path(env.get("JOBLOOM_MONITOR_EVIDENCE") or work / "monitor").resolve()
            if samples.exists() and (not samples.is_dir() or any(samples.iterdir())):
                parser.error("JOBLOOM_MONITOR_EVIDENCE must name a new or empty directory")
            env["JOBLOOM_MONITOR_EVIDENCE"] = str(samples)
        complete = run(opts, env, work)
        if opts.monitor:
            subprocess.run([sys.executable, ROOT / "scripts/check-extensions.py",
                            "--samples", samples, "--require-progress"], check=True)
    if opts.evidence_dir:
        opts.evidence_dir.mkdir(parents=True, exist_ok=True)
        for report in complete:
            tag = "go-race" if opts.race else opts.sdk
            path = opts.evidence_dir / f"{tag}-{report['backend']}-{report['suite']}.json"
            path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    count = sum(len(r["results"]) for r in complete)
    print("C76 Redis:", "verified historical 0002 Lua" if historical else "layout and marker only")
    print(f"{opts.sdk}: {count} case/backend checks across {len(complete)} suites; no skipped tests")


if __name__ == "__main__":
    main()
