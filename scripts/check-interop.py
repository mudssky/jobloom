"""C30: every distinct SDK pair plus an independent read-only CLI on real stores."""

import argparse
import hashlib
import itertools
import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from contract_catalog import revisions
from disposable import SERVICES, isolated_service

ROOT = Path(__file__).resolve().parents[1]
EXACT = "9007199254740993"
BACKENDS = ("sqlite", "postgres", "redis")
SDKS = ("rust", "go", "python", "ts")
PRIVATE = {
    "trace_parent", "payload_json", "submission_id", "dedup_key", "result_json",
    "item_key", "cache_key", "locked_by", "locked_until", "active_attempt_id",
    "last_error_message", "error_message", "worker_id", "metadata_json",
}


PRINT_LOCK = threading.Lock()


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def compile_fixture(command, directory, env, target):
    proc = subprocess.run(
        command, cwd=directory, env=env, check=False, capture_output=True
    )
    require(proc.returncode == 0, f"C30 {target}: build failed; check the SDK toolchain and dependencies")
    return proc.stdout


def build_rust(env):
    """Use Cargo's artifact path even when CARGO_TARGET_DIR is overridden."""
    output = compile_fixture(
        ["cargo", "build", "--locked", "--example", "c30",
         "--features", "sqlite,postgres,redis,http-service", "--message-format=json-render-diagnostics"],
        ROOT / "rust", env, "rust",
    )
    artifacts = [json.loads(line) for line in output.splitlines()]
    rust = next((entry["executable"] for entry in artifacts
                 if entry.get("executable") and entry["target"]["name"] == "c30"), None)
    require(rust, "C30 rust: missing executable")
    return [rust]


def build_go(tmp, env):
    built = {}
    for key, source in (("go", "../scripts/interop-go.go"), ("cli", "./cmd/jobloom")):
        binary = str(tmp / key)
        compile_fixture(["go", "build", "-mod=readonly", "-o", binary, source], ROOT / "go", env, key)
        built[key] = [binary]
    return built


def build_ts(tmp, env):
    # Compile the current checkout, not an old dist or a global package.
    # Isolate artifacts from parallel native tests. Self-resolution exercises
    # the package exports; only the selected optional driver gets imported.
    source, package = ROOT / "ts", tmp / "ts"
    node = shutil.which("node", path=env.get("PATH"))
    compiler = source / "node_modules/typescript/bin/tsc"
    require(node and compiler.is_file(), "C30 ts: install Node 22+ and run npm ci --prefix ts")
    compile_fixture(
        [node, str(compiler), "--project", "tsconfig.json", "--outDir", str(package / "dist")],
        source, env, "ts",
    )
    shutil.copyfile(source / "package.json", package / "package.json")
    shutil.copytree(source / "contracts", package / "contracts")
    (package / "node_modules").symlink_to(source / "node_modules", target_is_directory=True)
    script = package / "interop-ts.mjs"
    shutil.copyfile(ROOT / "scripts/interop-ts.mjs", script)
    return [node, str(script)]


def build(tmp, env):
    """Build Rust, Go and TypeScript C30 fixtures concurrently."""
    commands = {
        "python": [sys.executable, "-B", str(ROOT / "scripts/interop-python.py")],
    }
    with ThreadPoolExecutor(max_workers=3) as pool:
        rust_future = pool.submit(build_rust, env)
        go_future = pool.submit(build_go, tmp, env)
        ts_future = pool.submit(build_ts, tmp, env)
        commands["rust"] = rust_future.result()
        commands.update(go_future.result())
        commands["ts"] = ts_future.result()
    return commands


def invoke(commands, env, sdk, *args):
    phase = f"{env['JOBLOOM_C30_BACKEND']}/{sdk}/{args[0]}"
    if sdk == "python":
        env = dict(env, PYTHONPATH=str(ROOT / "python/src"))
    try:
        proc = subprocess.run(
            [*commands[sdk], *args], env=env, check=False, capture_output=True, timeout=20
        )
    except subprocess.TimeoutExpired:
        raise SystemExit(f"C30 {phase}: timed out") from None
    # The children see test connection credentials. Never forward their raw
    # output or a driver exception, even on a failed conformance assertion.
    require(proc.returncode == 0, f"C30 {phase}: exited {proc.returncode}")
    try:
        data = json.loads(proc.stdout)
    except ValueError:
        raise SystemExit(f"C30 {phase}: invalid JSON result") from None
    require(isinstance(data, dict), f"C30 {phase}: expected a JSON object")
    return data


def verify_cli(commands, env, backend, fixture, name):
    target = "sqlite:" + env["JOBLOOM_C30_FILE"] if backend == "sqlite" else env[SERVICES[backend]]
    cli_env = dict(env, JOBLOOM_DSN=target)
    flags = ["--json", "--prefix", env["JOBLOOM_C30_NS"] if backend == "redis" else "wire_"]
    if backend == "postgres":
        flags.extend(("--schema", env["JOBLOOM_C30_NS"]))
    page = invoke(commands, cli_env, "cli", "job", "list", *flags)
    attempt_page = invoke(commands, cli_env, "cli", "job", "attempts", fixture["id"], *flags)
    jobs, attempts = page["jobs"], attempt_page["attempts"]
    require(len(jobs) == len(attempts) == 1, f"{name}: duplicate or missing row")
    job, attempt = jobs[0], attempts[0]
    seconds, millis = divmod(fixture["at"], 1000)
    stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds)) + f".{millis:03d}Z"
    require(job["id"] == attempt["job_id"] == fixture["id"] and job["run_at"] == stamp
            and job["status"] == attempt["status"] == "completed"
            and job["job_type"] == "collect" and job["queue"] == "default" and job["attempts"] == 1
            and job["fencing_token"] == attempt["fencing_token"] == attempt["attempt_no"] == EXACT,
            f"{name}: timestamp, identity, status or ordinal mismatch")
    require(not (PRIVATE & (job.keys() | attempt.keys())), f"{name}: unsafe CLI projection")
    require(job.get("phase") is None and attempt.get("phase") is None, f"{name}: unreviewed phase exposed")


def fixture_env(tmp, base, backend):
    ns = "c30_" + secrets.token_hex(8)
    return dict(base, JOBLOOM_TEST_EPHEMERAL="1", JOBLOOM_C30_NS=ns,
                JOBLOOM_C30_FILE=str(tmp / (ns + ".db")), JOBLOOM_C30_BACKEND=backend)


def verify_upgrades(tmp, commands, base, backend):
    """Every SDK must upgrade every prior SQL prefix, independently of its own bootstrap."""
    scripts = [(v, pair[backend].read_bytes()) for v, pair in revisions(ROOT / "spec/v1/schema").items()]
    ledger = [(v, hashlib.sha256(data).hexdigest()) for v, data in scripts]
    sqlite = backend == "sqlite"
    if sqlite:
        database_error = sqlite3.Error
    else:
        import psycopg
        database_error = psycopg.Error

    for sdk, n in itertools.product(SDKS, range(1, len(ledger))):
        env = fixture_env(tmp, base, backend)
        name = f"{backend}/{sdk} upgrade from {ledger[n - 1][0]}"
        try:
            connection = (sqlite3.connect(env["JOBLOOM_C30_FILE"]) if sqlite else
                          psycopg.connect(env["JOBLOOM_TEST_PG_DSN"]))
            with closing(connection) as db:
                if not sqlite:
                    schema = psycopg.sql.Identifier(env["JOBLOOM_C30_NS"])
                    db.execute(psycopg.sql.SQL("CREATE SCHEMA {}").format(schema))
                    db.execute(psycopg.sql.SQL("SET search_path TO {}").format(schema))
                stamp, bind = ("0", "?") if sqlite else ("clock_timestamp()", "%s")
                for i, (_, raw) in enumerate(scripts[:n]):
                    # Only checked-in canonical DDL and a fixed test prefix.
                    ddl = raw.decode().replace("jobloom_", "wire_")
                    if sqlite:
                        db.executescript(ddl)
                    else:
                        db.execute(ddl)
                    db.execute(f"INSERT INTO wire_schema_migrations VALUES ({bind},{bind},{stamp})", ledger[i])
                db.execute(f"INSERT INTO wire_jobs(id,job_type,run_at,created_at,updated_at) "
                           f"VALUES ('prior','prior',{stamp},{stamp},{stamp})")
                db.commit()
                invoke(commands, env, sdk, "produce")
                rows = db.execute("SELECT version,checksum FROM wire_schema_migrations ORDER BY version").fetchall()
                require(rows == ledger, f"{name}: unexpected migration ledger")
                require(db.execute("SELECT id FROM wire_jobs WHERE id='prior'").fetchone() == ("prior",),
                        f"{name}: preexisting job lost")
        except database_error:
            raise SystemExit(f"{name}: SQL fixture failed") from None
    print(f"{backend}: {len(SDKS) * (len(ledger) - 1)} historical SDK upgrades passed", flush=True)


def run_case(tmp, commands, base, backend, producer, consumer):
    name = f"C30 {backend} {producer} -> {consumer}"
    env = fixture_env(tmp, base, backend)
    fixture = invoke(commands, env, producer, "produce")
    require(isinstance(fixture.get("id"), str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,255}", fixture["id"])
            and type(fixture.get("at")) is int and 0 <= fixture["at"] < 100_000_000_000_000,
            f"{name}: invalid admission")
    env.update(JOBLOOM_C30_ID=fixture["id"], JOBLOOM_C30_AT=str(fixture["at"]))
    for sdk, action in (("go", "seed"), (consumer, "consume"), (producer, "inspect")):
        result = invoke(commands, env, sdk, action)
        require(result.get("ok") is True and len(result) == 1, f"{name}: {action} failed")
    verify_cli(commands, env, backend, fixture, name)
    with PRINT_LOCK:
        print(name + ": passed", flush=True)
    return {"spec_version": "v1", "sdk": producer, "peer_sdk": consumer, "backend": backend, "suite": "interop",
            "results": [{"id": "C30", "test": name, "status": "passed"}]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=BACKENDS, help="one store only; sqlite needs no external services")
    parser.add_argument("--evidence-dir", type=Path)
    parser.add_argument(
        "--jobs",
        type=int,
        default=min(8, max(2, os.cpu_count() or 4)),
        help="concurrent directed SDK/store cases (each case owns an isolated namespace)",
    )
    options = parser.parse_args()
    require(options.jobs >= 1, "C30: --jobs must be >= 1")
    backends = (options.backend,) if options.backend else BACKENDS
    # Preflight all requested services before building or admitting any work.
    endpoints = {b: isolated_service(b) if b in SERVICES else {} for b in backends}
    base = {k: v for k, v in os.environ.items() if not k.startswith("JOBLOOM_")}
    base["CGO_ENABLED"] = "0"
    labels = json.loads((ROOT / "spec/v1/conformance/phase-labels.json").read_text(encoding="utf-8"))
    base["JOBLOOM_C30_LABEL"] = labels["valid"][-1]
    cases = [
        (backend, producer, consumer)
        for backend in backends
        for producer, consumer in itertools.permutations(SDKS, 2)
    ]
    with tempfile.TemporaryDirectory(prefix="jobloom-c30-") as work:
        tmp = Path(work)
        commands = build(tmp, base)
        for backend in backends:
            if backend != "redis":
                verify_upgrades(tmp, commands, {**base, **endpoints[backend]}, backend)
        if options.jobs == 1 or len(cases) <= 1:
            reports = [
                run_case(tmp, commands, {**base, **endpoints[backend]}, backend, producer, consumer)
                for backend, producer, consumer in cases
            ]
        else:
            # Each C30 case sleeps ~2s waiting for a delayed run_at in its own random
            # SQLite file / Postgres schema / Redis key prefix, so running cases in
            # parallel cuts wall time without weakening any cross-SDK contract check.
            with ThreadPoolExecutor(max_workers=min(options.jobs, len(cases))) as pool:
                reports = list(pool.map(
                    lambda item: run_case(
                        tmp, commands, {**base, **endpoints[item[0]]}, item[0], item[1], item[2]
                    ),
                    cases,
                ))
    if options.evidence_dir:
        options.evidence_dir.mkdir(parents=True, exist_ok=True)
        for r in reports:
            filename = f"c30-{r['backend']}-{r['sdk']}-{r['peer_sdk']}.json"
            (options.evidence_dir / filename).write_text(json.dumps(r, indent=2) + "\n", encoding="utf-8")
    print(f"C30: passed {len(reports)} directed SDK/store combinations.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, TypeError, ValueError, IndexError):
        raise SystemExit("C30: build, process I/O or evidence validation failed") from None
