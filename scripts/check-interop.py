"""C30 and M8–M10: exchange SDK roles and verify durable state on real stores."""

import argparse
import hashlib
import itertools
import json
import os
import re
import runpy
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from functools import partial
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
    shutil.copyfile(ROOT / "scripts/interop-dispatch.mjs", package / "interop-dispatch.mjs")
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
    # CLI reads use the same namespace as the SDK but no phase prefix.
    markers = {"JOBLOOM_M10": "M10", "JOBLOOM_M9": "M9", "JOBLOOM_M8_LANE": "M8"}
    suite = next((name for key, name in markers.items() if key in env), "C30")
    phase = f"{suite} {env['JOBLOOM_C30_BACKEND']}/{sdk}/{args[0]}"
    if sdk == "python":
        env = dict(env, PYTHONPATH=str(ROOT / "python/src"))
    timeout = 90 if args[0] in {"m9-seed", "m9-probe"} else 20
    try:
        proc = subprocess.run(
            [*commands[sdk], *args], env=env, check=False, capture_output=True, timeout=timeout
        )
    except subprocess.TimeoutExpired:
        raise SystemExit(f"{phase}: timed out") from None
    # The children see test connection credentials. Never forward their raw
    # output or a driver exception, even on a failed conformance assertion.
    require(proc.returncode == 0, f"{phase}: exited {proc.returncode}")
    try:
        data = json.loads(proc.stdout)
    except ValueError:
        raise SystemExit(f"{phase}: invalid JSON result") from None
    require(isinstance(data, dict), f"{phase}: expected a JSON object")
    return data


def cli_source(env, backend):
    target = "sqlite:" + env["JOBLOOM_C30_FILE"] if backend == "sqlite" else env[SERVICES[backend]]
    cli_env = dict(env, JOBLOOM_DSN=target)
    flags = ["--json", "--prefix", env["JOBLOOM_C30_NS"] if backend == "redis" else "wire_"]
    if backend == "postgres":
        flags.extend(("--schema", env["JOBLOOM_C30_NS"]))
    return cli_env, flags


def cli_reader(commands, env, backend):
    cli_env, flags = cli_source(env, backend)

    def read(*args):
        return invoke(commands, cli_env, "cli", *args, *flags)

    return read


def instant(milliseconds):
    seconds, millis = divmod(milliseconds, 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds)) + f".{millis:03d}Z"


def verify_cli(commands, env, backend, fixture, name):
    read = cli_reader(commands, env, backend)
    page = read("job", "list")
    attempt_page = read("job", "attempts", fixture["id"])
    jobs, attempts = page["jobs"], attempt_page["attempts"]
    require(len(jobs) == len(attempts) == 1, f"{name}: duplicate or missing row")
    job, attempt = jobs[0], attempts[0]
    stamp = instant(fixture["at"])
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
                require(db.execute("SELECT count(*) FROM wire_job_steps").fetchone() == (0,),
                        f"{name}: invented a checkpoint")
        except database_error:
            raise SystemExit(f"{name}: SQL fixture failed") from None
    print(f"{backend}: {len(SDKS) * (len(ledger) - 1)} historical SDK upgrades passed", flush=True)


def run_case(tmp, commands, base, backend, producer, consumer):
    name = f"C30 {backend} {producer} -> {consumer}"
    env = fixture_env(tmp, base, backend)
    if backend == "postgres":
        # Start listening before admission. Even a polling-only producer must
        # publish the same empty post-commit hint on the physical namespace.
        physical = env["JOBLOOM_C30_NS"] + ":wire_"
        channel = "jlq_" + hashlib.sha256(physical.encode()).hexdigest()[:32]
        with pg_control(env) as db:
            db.execute(f'LISTEN "{channel}"')
            fixture = invoke(commands, env, producer, "produce")
            note = next(db.notifies(timeout=1, stop_after=1), None)
            require(note and note.channel == channel and note.payload == "", f"{name}: missing or unsafe PG hint")
    else:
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


@contextmanager
def pg_control(env):
    import psycopg

    try:
        with psycopg.connect(env["JOBLOOM_TEST_PG_DSN"], autocommit=True) as db:
            yield db
    except psycopg.Error:
        raise SystemExit("Interop: PostgreSQL fixture failed") from None


def wait_for_locks(db, table, n):
    """pg_locks stays live inside the coordinator's transaction. Only count
    blocked sessions using the relation of this random namespace."""
    until = time.monotonic() + 6
    while time.monotonic() < until:
        count, = db.execute("""
            SELECT count(DISTINCT held.pid) FROM pg_locks held
            JOIN pg_locks waiting ON waiting.pid=held.pid AND NOT waiting.granted
            WHERE held.relation=to_regclass(%s) AND held.granted AND held.pid<>pg_backend_pid()
        """, (table,)).fetchone()
        if count == n:
            return
        time.sleep(0.01)
    raise SystemExit(f"M8: {n} peer(s) never reached the PostgreSQL lock barrier")


def reverse_claims(commands, env, left, right):
    """No global capacity lock: opposite A/B priorities must still lock A first."""
    schema = env["JOBLOOM_C30_NS"]
    table = schema + ".wire_resource_limits"
    with ThreadPoolExecutor(max_workers=2) as pool, pg_control(env) as db:
        with db.transaction():
            db.execute(f"SELECT 1 FROM {table} WHERE resource_key='race-A' FOR UPDATE")
            claims = [pool.submit(invoke, commands, dict(env, JOBLOOM_M8_LANE=lane), sdk, "m8-race")
                      for lane, sdk in (("east", left), ("west", right))]
            wait_for_locks(db, table, 2)
            db.execute(f"SELECT 1 FROM {table} WHERE resource_key='race-B' FOR UPDATE NOWAIT")
        keys = [f.result()["keys"] for f in claims]
        require(keys in ([["race-A", "race-B"], []], [[], ["race-B", "race-A"]]),
                "M8: reverse contenders lost priority or overbooked a key")
        rows = db.execute(f"""
            SELECT j.concurrency_key, j.attempts, a.status FROM {schema}.wire_jobs j
            JOIN {schema}.wire_attempts a ON a.job_id=j.id
            WHERE j.queue IN ('east-race','west-race') ORDER BY j.concurrency_key
        """).fetchall()
        require(rows == [("race-A", 1, "running"), ("race-B", 1, "running")],
                "M8: reverse lock contention produced the wrong Attempts")
    with PRINT_LOCK:
        print(f"M8 postgres {left} vs {right}: reverse resource barrier passed", flush=True)


def worker_race(commands, env, controller, worker, old, name):
    """Race offline cleanup and re-registration; either order must retain the replacement."""
    pg = env["JOBLOOM_C30_BACKEND"] == "postgres"
    with ThreadPoolExecutor(max_workers=1) as pool:
        if pg:
            # Keep the registration live on one session until the other SDK
            # commits its SKIP LOCKED pass. This is not a scheduling lottery.
            table = env["JOBLOOM_C30_NS"] + ".wire_workers"
            with pg_control(env) as db, db.transaction():
                db.execute(f"SELECT 1 FROM {table} WHERE worker_id=%s FOR UPDATE", (env["JOBLOOM_M8_LANE"],))
                fresh = pool.submit(invoke, commands, env, worker, "m8-register")
                wait_for_locks(db, table, 1)
                report = invoke(commands, env, controller, "m8-clean")
        else:
            fresh = pool.submit(invoke, commands, env, worker, "m8-register")
            report = invoke(commands, env, controller, "m8-clean")
        require(fresh.result() == {"ok": True}, f"{name}: registration failed")
    require(report["generation"] == str(int(old["generation"]) + 1), f"{name}: wrong maintenance term")
    require(report["removed"] in ((2,) if pg else (2, 3)), f"{name}: wrong offline cleanup count")
    return report["removed"]


def verify_governance_cli(commands, env, dead, name):
    """A reader must neither migrate nor expose unreviewed errors or storage keys."""
    read = cli_reader(commands, env, env["JOBLOOM_C30_BACKEND"])
    q = env["JOBLOOM_M8_LANE"]
    scopes = read("queue", "pauses", "--queue", q + "-idle")["pauses"]
    require(len(scopes) == 1 and scopes[0]["queue"] == q + "-idle" and "job_type" not in scopes[0],
            f"{name}: CLI pause scope mismatch")
    rows = read("job", "dead", "--queue", q, "--limit", "3")["jobs"]
    require(len(rows) == len(dead) and all(
        set(j) == {"id", "queue", "job_type", "finished_at", "fencing_token"} and j["queue"] == q
        for j in rows), f"{name}: unsafe CLI dead preview")
    require({j["job_type"]: {"id": j["id"], "fencing_token": j["fencing_token"]} for j in rows} == dead,
            f"{name}: CLI selection differs from the claimant")


def exchange(commands, env, controller, worker):
    """Exchange only observed values: no regenerated proof, raw DB write or implicit retry."""
    name = f"M8 {env['JOBLOOM_C30_BACKEND']} {controller} -> {worker}"
    count = invoke(commands, env, "python", "m8-prepare")["blocked"]
    require(type(count) is int and count > 256, f"{name}: missing overflow")
    bound = count // 64 + 1
    until = invoke(commands, env, controller, "m8-set")["until"]
    require(type(until) is int and until > 0, f"{name}: invalid resource clock")
    env.update(JOBLOOM_M8_UNTIL=str(until), JOBLOOM_M8_BLOCKED=str(count), JOBLOOM_M8_BOUND=str(bound))
    outcome = invoke(commands, env, worker, "m8-claim")
    dead = outcome["dead"]
    require(set(dead) == {"fetch", "changed", "taken"}, f"{name}: incorrect preview")
    targets = [dead[k] for k in ("changed", "fetch", "taken")]
    require(all(set(t) == {"id", "fencing_token"} and re.fullmatch(r"[a-zA-Z0-9_-]{1,255}", t["id"])
                and t["fencing_token"] == "1" for t in targets) and len({t["id"] for t in targets}) == 3,
            f"{name}: bad replay proofs")
    verify_governance_cli(commands, env, dead, name)
    env["JOBLOOM_M8_TARGETS"] = json.dumps(targets)
    old = invoke(commands, env, "python", "m8-shift")
    require(invoke(commands, env, controller, "m8-reset") == {"ok": True}, f"{name}: recovery failed")
    calls = outcome["calls"] + invoke(commands, env, worker, "m8-finish")["calls"]
    require(len(calls) == 3 and all(type(n) is int and 1 <= n <= bound for n in calls),
            f"{name}: no bounded progress")
    removed = worker_race(commands, env, controller, worker, old, name)
    env.update(JOBLOOM_M8_OLD=old["generation"], JOBLOOM_M8_END=str(old["expires"]))
    require(invoke(commands, env, "python", "m8-audit") == {"ok": True}, f"{name}: audit failed")
    with PRINT_LOCK:
        print(f"{name}: passed (standalone/run/replay claims: {calls})", flush=True)
    return {"backend": env["JOBLOOM_C30_BACKEND"], "controller": controller, "worker": worker,
            "blocked": count, "calls": dict(zip(("standalone", "run", "replay"), calls, strict=True)),
            "offline_removed": removed, "status": "passed"}


def run_pair(tmp, commands, base, backend, left, right):
    # Swap the SDK roles on exactly the same namespace; keep queues and resource
    # names disjoint so the first live cooldown remains in force during reversal.
    env = fixture_env(tmp, base, backend)
    first = exchange(commands, dict(env, JOBLOOM_M8_LANE="east"), left, right)
    second = exchange(commands, dict(env, JOBLOOM_M8_LANE="west"), right, left)
    if backend == "postgres":
        reverse_claims(commands, env, left, right)
        first["reverse_claim_barrier"] = second["reverse_claim_barrier"] = "passed"
    return [first, second]


def verify_dispatch_cli(read, name, fixture, member, result):
    """Compare both SDK views to an independent read-only Ops projection."""
    (definition,) = read("schedule", "definitions")["definitions"]
    (receipt,) = read("schedule", "deliveries", "digest")["deliveries"]
    history = read("run", "finishes", fixture["run"])
    attempts = read("job", "attempts", result["job"])["attempts"]
    jobs = read("job", "list")["jobs"]
    require(not any(PRIVATE.intersection(row) or {"input", "target", "on_finish"}.intersection(row)
                    for row in [definition, definition["schedule"], receipt, *history["finishes"], *attempts, *jobs]),
            f"{name}: private dispatch data escaped")
    stamp = instant(fixture["due"])
    schedule = definition["schedule"]
    require(definition["kind"] == "enqueue" and definition["id"] == schedule["id"] == "digest" and
            definition["queue"] == "bulk" and definition["job_type"] == "fetch" and
            schedule["last_status"] == "completed" and schedule["next_run_at"] > stamp and
            schedule["consecutive_failures"] == 0 and receipt["scheduled_for"] == stamp and
            receipt["id"] == result["delivery"] and receipt["job_id"] == result["job"] and
            receipt["trigger_source"] == "schedule" and receipt["outcome"] == "enqueued" and
            receipt["job_status"] == "dead" and receipt["revision"] == 1,
            f"{name}: delivery and Job state diverged")
    states = [(row["attempt_no"], row["status"]) for row in attempts]
    require(sorted(states) == [("1", "retry"), ("2", "retry"), ("3", "failed")],
            f"{name}: worker did not exhaust the retry budget")
    snapshots = history["finishes"]
    require(not history["truncated"] and [row["job_id"] for row in snapshots] == result["finishes"] and
            [(row["terminal_generation"], row["status"], row["completed_items"], row["failed_items"])
             for row in snapshots] == [("2", "completed", 1, 0), ("1", "failed", 0, 1)] and
            all(row["run_id"] == fixture["run"] and row["outcome"] == "enqueued" and
                row["job_status"] == "pending" for row in snapshots), f"{name}: changed finish snapshots")
    by_id = {row["id"]: row for row in jobs}
    require(len(jobs) == len(by_id) == 4 and set(by_id) == {member, result["job"], *result["finishes"]} and
            by_id[member]["run_id"] == fixture["run"] and by_id[member]["status"] == "completed" and
            all(by_id[i]["job_type"] == "summarize" and by_id[i]["queue"] == "reports" and
                not by_id[i].get("run_id") for i in result["finishes"]), f"{name}: orphan or duplicate Job")


def verify_browser(serve, tmp, commands, env, backend, **identities):
    """Exercise the same Go-produced, Python-consumed IDs through a real viewer."""
    cli_env, flags = cli_source(env, backend)
    command = [*commands["cli"], "ui", "--addr", "127.0.0.1:0", *flags]
    allowed = {"PATH", "HOME", "TMPDIR", "PLAYWRIGHT_BROWSERS_PATH", "JOBLOOM_CHROME"}
    browser = {key: value for key, value in os.environ.items() if key in allowed}
    with serve(command, tmp, cli_env, gateway=True) as url:
        request = {"url": url, "out": str(tmp), "backend": backend, **identities}
        response = subprocess.run(
            ["node", ROOT / "scripts/interop-webui.mjs"], input=json.dumps(request), text=True,
            env=browser, capture_output=True, timeout=60,
        )
        require(response.returncode == 0, f"{backend}: WebUI verification failed; check Chromium and webui dependencies")


def dispatch_exchange(tmp, commands, base, backend, scheduler, worker, *, serve=None):
    """No process survives a phase boundary. Admission and settlement alternate SDKs."""
    name = f"M9 {backend} {scheduler} -> {worker}"
    env = dict(fixture_env(tmp, base, backend), JOBLOOM_M9="1")
    fixture = invoke(commands, env, scheduler, "m9-produce")
    require(set(fixture) == {"run", "due"}, f"{name}: unexpected producer fields")
    env["JOBLOOM_M9_RUN"] = fixture["run"]
    failed = invoke(commands, env, worker, "m9-consume")
    require(set(failed) == {"member"}, f"{name}: unexpected Worker fields")
    env["JOBLOOM_M9_MEMBER"] = failed["member"]
    result = invoke(commands, env, scheduler, "m9-reopen")
    require(set(result) == {"job", "delivery", "finishes"}, f"{name}: unexpected readback fields")
    require(result == invoke(commands, env, worker, "m9-observe"), f"{name}: peer readback mismatch")
    verify_dispatch_cli(cli_reader(commands, env, backend), name, fixture, failed["member"], result)
    if serve and (scheduler, worker) == ("go", "python"):
        verify_browser(serve, tmp, commands, env, backend, **fixture, **result)
        result["webui"] = "passed"
    with PRINT_LOCK:
        print(f"{name}: delivery -> retry, retry, dead; failed -> running -> completed; two finishes", flush=True)
    return {"backend": backend, "scheduler": scheduler, "worker": worker, **fixture, **result,
            "member": failed["member"], "status": "passed"}


def dispatch_barriers(tmp, commands, base, backend):
    env = dict(fixture_env(tmp, base, backend), JOBLOOM_M9="1", JOBLOOM_M9_TS=commands["ts"][1])
    seed = invoke(commands, env, "go", "m9-seed")
    env["JOBLOOM_M9_DUE"] = str(seed["due"])
    proof = invoke(commands, env, "python", "m9-probe")
    require(set(proof) == {"ticks", "lifecycle", "callbacks", "leader", "finishes", "queues", "calendar"}
            and proof["callbacks"]["stale_rejected"] is True and proof["calendar"]["delivered"] is True,
            f"M9 {backend}: missing cross-process evidence")
    print(f"M9 {backend}: due pages, callback, leader, acknowledgement loss, settlement, policy and calendar passed.",
          flush=True)
    return {"backend": backend, **proof}


def step_exchange(tmp, commands, base, backend, writer, successor, *, serve=None):
    """The first handler exits without settlement. The other SDK waits for
    its lease to expire, rescues the Job and must not call the first closure.
    """
    name = f"M10 {backend} {writer} -> {successor}"
    handoff = json.loads((ROOT / "spec/v1/conformance/steps.json").read_text(encoding="utf-8"))["handoff"]
    env = dict(fixture_env(tmp, base, backend), JOBLOOM_M10=json.dumps(handoff))
    read = cli_reader(commands, env, backend)
    first = invoke(commands, env, writer, "m10-save")
    job = first["id"]
    require(isinstance(job, str) and re.fullmatch("[a-zA-Z0-9_-]{1,255}", job)
            and first == {"id": job, "calls": [1]}, f"{name}: expected one call before exit")
    size = len(json.dumps(handoff["value"], separators=(",", ":"), ensure_ascii=False).encode())
    before = read("job", "steps", job)
    (saved,) = before["steps"]
    expected = dict(ordinal=1, label=None, size_bytes=size, committed_attempt="1",
                    committed_at=saved["committed_at"], reused_attempt=None, reused_at=None)
    require(before == dict(job_id=job, present=True, steps=[expected]), f"{name}: unsafe first receipt")
    env["JOBLOOM_M10_ID"] = job
    second = invoke(commands, env, successor, "m10-resume")
    require(second == {"id": job, "calls": [2]}, f"{name}: callback repeated or skipped")
    after = read("job", "steps", job)
    one, two = after["steps"]
    final = dict(ordinal=2, label=None, size_bytes=4, committed_attempt="2",
                 committed_at=two["committed_at"], reused_attempt=None, reused_at=None)
    reused = dict(expected, reused_attempt="2", reused_at=one["reused_at"])
    require(after == dict(job_id=job, present=True, steps=[reused, final]) and
            all(re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", t)
                for t in (one["committed_at"], one["reused_at"], two["committed_at"])),
            f"{name}: invalid reuse, capacity or metadata disclosure")
    attempts = read("job", "attempts", job)["attempts"]
    (row,) = read("job", "list")["jobs"]
    states = sorted((a["attempt_no"], a["status"]) for a in attempts)
    require(row["status"] == "completed" and row["id"] == job and row["attempts"] == 2 and
            states == [("1", "lost"), ("2", "completed")] and
            all(a["job_id"] == job and a["fencing_token"] == a["attempt_no"] for a in attempts) and
            not any(PRIVATE.intersection(r) or "step_key" in r for r in [*attempts, row]),
            f"{name}: unexpected Job or Attempt history")
    result = {"backend": backend, "writer": writer, "successor": successor, "status": "passed",
              "job": job, "attempts": states, "calls": [first["calls"], second["calls"]], "steps": after["steps"]}
    if serve and (writer, successor) == ("go", "python"):
        verify_browser(serve, tmp, commands, env, backend, checkpoint=job)
        result["webui"] = "passed"
    with PRINT_LOCK:
        print(f"{name}: saved -> exited -> rescued -> reused -> completed", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=BACKENDS, help="one store only; sqlite needs no external services")
    parser.add_argument("--evidence-dir", type=Path, help="new or empty directory for this run only")
    parser.add_argument("--webui", action="store_true", help="also verify Go -> Python with Chromium on each store")
    parser.add_argument(
        "--jobs",
        type=int,
        default=min(8, max(2, os.cpu_count() or 4)),
        help="concurrent isolated cases (one C30/M9/M10 direction or both M8 directions per SDK pair)",
    )
    options = parser.parse_args()
    require(options.jobs >= 1, "Interop: --jobs must be >= 1")
    # A single-store rerun must not leave unrelated results from an older matrix.
    if options.evidence_dir and options.evidence_dir.exists():
        require(options.evidence_dir.is_dir() and not any(options.evidence_dir.iterdir()),
                "Interop: --evidence-dir must be a new or empty directory")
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

        # C30, M9 and M10 use fresh namespaces per direction. M8 swaps roles
        # on the same authority. Load the viewer once, outside worker threads.
        serve = runpy.run_path(str(ROOT / "scripts/check-webui.py"))["serve"] if options.webui else None
        run_dispatch = partial(dispatch_exchange, serve=serve)
        run_steps = partial(step_exchange, serve=serve)

        def execute(fn, case):
            backend, a, b = case
            return fn(tmp, commands, {**base, **endpoints[backend]}, backend, a, b)

        pairs = [(backend, a, b) for backend in backends for a, b in itertools.combinations(SDKS, 2)]
        with ThreadPoolExecutor(max_workers=min(options.jobs, len(cases))) as pool:
            reports = list(pool.map(lambda case: execute(run_case, case), cases))
            exchanges = list(pool.map(lambda pair: execute(run_pair, pair), pairs))
            dispatch = list(pool.map(lambda case: execute(run_dispatch, case), cases))
            steps = list(pool.map(lambda case: execute(run_steps, case), cases))
            barriers = list(pool.map(lambda b: dispatch_barriers(tmp, commands, {**base, **endpoints[b]}, b), backends))
        coverage = {(r["backend"], r["writer"], r["successor"]) for r in steps}
        require(len(steps) == len(cases) and coverage == set(cases), "M10: missing SDK direction")
        coverage = {(r["backend"], r["scheduler"], r["worker"]) for r in dispatch}
        require(len(dispatch) == len(cases) and coverage == set(cases), "M9: missing SDK direction")
        governance = list(itertools.chain.from_iterable(exchanges))
        coverage = {(r["backend"], r["controller"], r["worker"]) for r in governance}
        require(len(governance) == len(cases) and coverage == set(cases), "M8: missing SDK direction")
        images = {}
        if options.webui:
            require({row["backend"] for row in dispatch if row.get("webui") == "passed"} == set(backends),
                    "M9: missing browser interchange")
            images = {f.name: f.read_bytes() for f in tmp.glob("m9-*.png")}
            require(len(images) == 3 * len(backends), "M9: incomplete browser captures")
            require({row["backend"] for row in steps if row.get("webui") == "passed"} == set(backends),
                    "M10: missing browser interchange")
            for backend in backends:
                path = tmp / f"m10-{backend}-steps.png"
                images[path.name] = path.read_bytes()
    if options.evidence_dir:
        options.evidence_dir.mkdir(parents=True, exist_ok=True)
        for r in reports:
            filename = f"c30-{r['backend']}-{r['sdk']}-{r['peer_sdk']}.json"
            (options.evidence_dir / filename).write_text(json.dumps(r, indent=2) + "\n", encoding="utf-8")
        (options.evidence_dir / "m8.json").write_text(json.dumps(governance, indent=2) + "\n", encoding="utf-8")
        (options.evidence_dir / "m9.json").write_text(json.dumps(dispatch, indent=2) + "\n", encoding="utf-8")
        (options.evidence_dir / "m9-barriers.json").write_text(json.dumps(barriers, indent=2) + "\n", encoding="utf-8")
        (options.evidence_dir / "m10.json").write_text(json.dumps(steps, indent=2) + "\n", encoding="utf-8")
        for name, content in images.items():
            (options.evidence_dir / name).write_bytes(content)
    print(f"M10: passed {len(steps)} directed step handoffs.")
    print(f"M9: passed {len(dispatch)} directed dispatch exchanges.")
    print(f"M8: passed {len(governance)} directed governance exchanges.")
    print(f"C30: passed {len(reports)} directed SDK/store combinations.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, TypeError, ValueError, IndexError, subprocess.TimeoutExpired):
        raise SystemExit("Interop: build, process I/O or evidence validation failed") from None
