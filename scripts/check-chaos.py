"""Kill a real worker after renewal and verify fenced recovery on each durable store."""

import argparse
import asyncio
import os
import re
import secrets
import signal
import sys
import tempfile
from pathlib import Path

from disposable import SERVICES, isolated_service

BACKENDS = ("sqlite", "postgres", "redis")
LEASE_MS = 1500
TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


class ProbeFailure(Exception):
    """A fixed diagnostic that may be shown after cleanup."""


def check(ok, reason):
    if not ok:
        raise ProbeFailure(reason)


async def connect(backend, name, directory, *, initialize=False):
    from jobloom import DatabaseNamingConfig

    check(re.fullmatch(r"kill_[a-f0-9]{16}", name), "Invalid test namespace")
    names = DatabaseNamingConfig(schema=name, table_prefix="probe_")
    if backend == "sqlite":
        from jobloom.sqlite import SQLiteBackend

        return await SQLiteBackend.open(
            directory / (name + ".db"), naming=names, auto_migrate=initialize
        )
    service = isolated_service(backend)[SERVICES[backend]]
    if backend == "postgres":
        from jobloom.postgres import PostgresBackend

        return await PostgresBackend.open(service, naming=names, auto_migrate=initialize)
    from jobloom.redis import RedisBackend

    return await RedisBackend.open(service, key_prefix=name)


async def worker(backend, name):
    """Block inside the registered handler, not before a claim or in a SQL transaction."""
    from jobloom import JobLoom

    store = await connect(backend, name, Path.cwd())

    async def wait_for_kill(job):
        check(job.trace_parent == TRACE and job.fencing_token == 1, "Unexpected initial claim")
        print("handling", flush=True)
        await asyncio.Event().wait()

    try:
        app = JobLoom(store, lease_ms=LEASE_MS, instance_id="victim")
        app.register_job("probe", wait_for_kill)
        await app.run_once()
        raise ProbeFailure("Worker returned before the kill")
    finally:
        await store.close()


async def interrupt(db, backend, name, directory, job_id):
    # Arguments and stdout never contain credentials, lease proofs or database paths.
    # Pass only this store's disposable endpoint to the child.
    env = {k: v for k, v in os.environ.items() if not k.startswith("JOBLOOM_")}
    if env.get("PYTHONPATH"):
        # The worker runs in a private directory. Resolve source checkouts
        # before changing cwd so parent and child import the same SDK.
        env["PYTHONPATH"] = os.pathsep.join(
            str(Path(entry).resolve()) for entry in env["PYTHONPATH"].split(os.pathsep)
        )
    if backend in SERVICES:
        env.update(isolated_service(backend))
    env["JOBLOOM_TEST_EPHEMERAL"] = "1"
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-B", str(Path(__file__).resolve()), "--backend", backend, "--worker", name,
        env=env, cwd=directory, stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        check(await process.stdout.readline() == b"handling\n", "Worker failed to enter handler")
        # The parent's independent connection must observe an actual extension,
        # not just a sleeping process or a notification sent by the handler.
        while True:
            live = await db.get_job(job_id)
            check(process.returncode is None and live.status == "running", "Lost worker before renewal")
            check(live.locked_by == "victim" and live.fencing_token == 1, "Unexpected owner")
            if live.locked_until > live.started_at + LEASE_MS:
                break
            await asyncio.sleep(0.025)
        check(not await db.rescue_expired_leases(), "Live lease rescued")
        process.kill()
        check(await process.wait() == -signal.SIGKILL, "Worker did not exit via SIGKILL")
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()
    # A last heartbeat can commit between the observation and SIGKILL.
    abandoned = await db.get_job(job_id)
    check(abandoned.status == "running" and abandoned.fencing_token == 1, "Unexpected abandonment")
    check(abandoned.active_attempt_id == live.active_attempt_id, "Attempt changed during kill")
    check(abandoned.locked_until >= live.locked_until, "Renewal lost on disconnect")
    return abandoned


async def recover(db, peer, abandoned):
    from jobloom import JobLoomError

    job_id = abandoned.id
    old = (job_id, abandoned.active_attempt_id, abandoned.fencing_token)
    while await db.now() < abandoned.locked_until:
        await asyncio.sleep(0.025)
    try:
        await db.complete(*old)
    except JobLoomError as exc:
        check(exc.code == "fencing_mismatch", "Unexpected expired owner error")
    else:
        raise ProbeFailure("Expired worker completed before rescue")
    rescued = await asyncio.gather(db.rescue_expired_leases(), peer.rescue_expired_leases())
    check(sorted(rescued) == [[], [job_id]], "Rescue did not have exactly one winner")
    claims = await asyncio.gather(db.claim("replacement-a"), peer.claim("replacement-b"))
    winners = claims[0] + claims[1]
    check(len(winners) == 1, "Replacement did not have exclusive ownership")
    current = winners[0]
    check(current.job.id == job_id and current.job.trace_parent == TRACE, "Lost trace or identity")
    check(current.job.fencing_token == 2 and current.attempt.id != old[1], "Stale ownership reused")
    for op in (
        lambda: db.heartbeat(*old),
        lambda: db.complete(*old),
        lambda: db.fail_or_retry(*old),
        lambda: db.fail_or_retry(*old, retry_at=abandoned.locked_until),
    ):
        try:
            await op()
        except JobLoomError as exc:
            check(exc.code == "fencing_mismatch", "Unexpected stale owner error")
        else:
            raise ProbeFailure("Stale worker mutation accepted")
    await peer.complete(*current.owner, result_json={"recovered": True})
    final = await db.get_job(job_id)
    check(final.status == "completed" and final.attempts == 2, "Unconfirmed replacement")
    check(final.result_json == {"recovered": True} and final.trace_parent == TRACE, "Lost result or trace")
    history = sorted(await db.list_attempts(job_id), key=lambda a: a.attempt_no)
    check([(a.id, a.fencing_token, a.status) for a in history] == [
        (old[1], 1, "lost"), (current.attempt.id, 2, "completed")
    ], "Incorrect attempt history")
    check(not await peer.claim("late") and not await db.rescue_expired_leases(), "Unexpected replay")


async def exercise(backend, directory):
    from jobloom import EnqueueRequest

    name = "kill_" + secrets.token_hex(8)
    db = await connect(backend, name, directory, initialize=True)
    try:
        req = EnqueueRequest("probe", submission_id="probe-once", max_attempts=2, trace_parent=TRACE)
        admitted = await db.enqueue(req)
        abandoned = await interrupt(db, backend, name, directory, admitted.job.id)
        peer = await connect(backend, name, directory)
        try:
            await recover(db, peer, abandoned)
            again = await peer.enqueue(req)
            check(again.deduplicated and again.job.id == abandoned.id, "Receipt not preserved")
        finally:
            await peer.close()
    finally:
        await db.close()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=BACKENDS, help="sqlite alone needs no Docker")
    parser.add_argument("--worker", help=argparse.SUPPRESS)
    opts = parser.parse_args()
    if opts.worker:
        check(opts.backend and os.getenv("JOBLOOM_TEST_EPHEMERAL") == "1", "Invalid worker invocation")
        await worker(opts.backend, opts.worker)
        return
    check(os.name == "posix", "This gate requires POSIX SIGKILL")
    backends = (opts.backend,) if opts.backend else BACKENDS
    for backend in backends:
        if backend in SERVICES:
            isolated_service(backend)
    with tempfile.TemporaryDirectory(prefix="jobloom-kill-") as tmp:
        for backend in backends:
            print(f"{backend}: checking worker death after automatic renewal", flush=True)
            await asyncio.wait_for(exercise(backend, Path(tmp).resolve()), timeout=30)
            print(f"{backend}: SIGKILL, single rescue, stale writes fenced, lost -> completed")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except ProbeFailure as exc:
        raise SystemExit(str(exc)) from None
    except asyncio.TimeoutError:
        raise SystemExit("Timed out waiting for worker or recovery") from None
    except Exception:  # noqa: BLE001 - never echo driver messages, URLs or lease proofs
        raise SystemExit("Worker recovery probe failed; check SDK installation and disposable services") from None
