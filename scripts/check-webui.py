"""Run Chromium against actual nested Go/Axum hosts and both CLI viewer modes."""

import contextlib
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "webui"
ADDRESS = re.compile(r"127\.0\.0\.1:[1-9]\d{0,4}")


def build(tmp, env):
    for name, package in [("jobloom", "./cmd/jobloom"), ("host", "./webui/example")]:
        subprocess.run(["go", "build", "-mod=readonly", "-o", tmp / name, package],
                       cwd=ROOT / "go", env=env, check=True)
    cargo = subprocess.run(
        ["cargo", "build", "--locked", "--features", "webui,axum", "--example", "webui",
         "--message-format=json-render-diagnostics"],
        cwd=ROOT / "rust", env=env, capture_output=True, check=True,
    )
    for line in cargo.stdout.splitlines():
        item = json.loads(line)
        if item.get("executable") and item["target"]["name"] == "webui":
            return Path(item["executable"])
    raise SystemExit("Cargo did not produce the WebUI example")


@contextlib.contextmanager
def serve(cmd, tmp, env, *, gateway=False):
    """Never pass credentials on argv, echo a startup reply or leave a listener behind."""
    with (
        subprocess.Popen(cmd, cwd=tmp, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, text=True, env=env) as process,
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        try:
            line = executor.submit(process.stdout.readline).result(timeout=15).strip()
            if gateway:
                address = json.loads(line)["address"]
                if not ADDRESS.fullmatch(address):
                    raise SystemExit("Expected a loopback viewer")
                yield f"http://{address}/"
            else:
                if not re.fullmatch(r"http://127\.0\.0\.1:[1-9]\d{0,4}/_jobloom/", line):
                    raise SystemExit("Expected a nested loopback example")
                yield line
        finally:
            if process.poll() is None:
                if gateway:
                    process.send_signal(signal.SIGINT)
                else:
                    process.stdin.close()
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if process.returncode != 0 and sys.exc_info()[0] is None:
                raise SystemExit("A WebUI fixture failed to stop gracefully")


def exercise(tmp):
    env = {k: v for k, v in os.environ.items() if not k.startswith("JOBLOOM_")}
    env["CGO_ENABLED"] = "0"
    rust = build(tmp, env)
    cli = tmp / "jobloom"
    viewer = [cli, "ui", "--addr", "127.0.0.1:0", "--json"]
    direct = dict(env, JOBLOOM_DSN="sqlite:" + str(tmp / "empty.db"))
    subprocess.run([cli, "db", "upgrade"], env=direct, cwd=tmp, check=True, stdout=subprocess.DEVNULL)
    direct_token, go_token, rust_token = (secrets.token_hex(24) for _ in range(3))
    with contextlib.ExitStack() as stack:
        go = stack.enter_context(serve([tmp / "host"], tmp, dict(env, JOBLOOM_WEBUI_TOKEN=go_token)))
        axum = stack.enter_context(serve([rust], tmp, dict(env, JOBLOOM_WEBUI_TOKEN=rust_token)))
        local = stack.enter_context(serve(viewer, tmp, direct, gateway=True))
        controls = "ops:read,ops:control"
        all_scopes = controls + ",ops:replay,ops:dispatch"
        federated = dict(
            env,
            JOBLOOM_UI_TOKEN=direct_token,
            JOBLOOM_UI_SCOPES=all_scopes,
            JOBLOOM_UPSTREAM_GO_TOKEN=go_token,
            JOBLOOM_UPSTREAM_GO_SCOPES=all_scopes,
            JOBLOOM_UPSTREAM_RUST_TOKEN=rust_token,
            JOBLOOM_UPSTREAM_RUST_SCOPES=controls,
        )
        gateway = stack.enter_context(serve(
            [*viewer, "--allow-writes", "--endpoints", f"go={go},rust={axum}"], tmp, federated, gateway=True,
        ))
        # The test browser only receives the caller credential. In particular
        # neither the TS runner nor the bundled application gets upstream keys.
        browser = dict(env, JOBLOOM_BROWSER_NATIVE="1", JOBLOOM_BROWSER_CALLER=direct_token,
                       JOBLOOM_BROWSER_GO=go, JOBLOOM_BROWSER_AXUM=axum,
                       JOBLOOM_BROWSER_DIRECT=local, JOBLOOM_BROWSER_FEDERATED=gateway)
        if "JOBLOOM_CHROME" in os.environ:
            browser["JOBLOOM_CHROME"] = os.environ["JOBLOOM_CHROME"]
        subprocess.run(["pnpm", "run", "test:browser"], check=True, cwd=WEB, env=browser, timeout=180)


if __name__ == "__main__":
    subprocess.run([sys.executable, ROOT / "scripts/sync-webui.py", "--check"], check=True)
    with tempfile.TemporaryDirectory(prefix="jobloom-ui-") as directory:
        exercise(Path(directory))
