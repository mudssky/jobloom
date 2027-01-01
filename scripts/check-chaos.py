"""Verify fenced step recovery after SIGKILL and real PG polling during listener loss."""

import argparse
import asyncio
import os
import re
import secrets
import signal
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import AsyncMock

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


def external_call(path, effect):
    # A local append stands in for an external side effect. The database
    # transaction cannot roll it back, and the killed process holds no fd.
    with path.open("a", encoding="ascii") as stream:
        print(effect, file=stream)


async def worker(backend, name):
    """Withhold a real commit reply while another callback is still running."""
    from jobloom import JobLoom, current_context

    store = await connect(backend, name, Path.cwd())
    effects = Path(name + ".effects")
    commit = store.commit_step

    async def withhold(*args, **kwargs):
        await commit(*args, **kwargs)
        print("handling", flush=True)
        await asyncio.Event().wait()

    store.commit_step = withhold

    async def saved():
        external_call(effects, "saved")
        return None

    async def uncommitted():
        external_call(effects, "pending")
        # The inner step commits null. The outer step has already made its
        # external call but cannot finish until it receives that reply.
        await current_context().step("saved@v1", saved)

    async def wait_for_kill(job):
        check(job.trace_parent == TRACE and job.fencing_token == 1, "Unexpected initial claim")
        await current_context().step("pending@v1", uncommitted)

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
        timeline = await db.list_job_steps(job_id)
        check(timeline.present and len(timeline.steps) == 1 and timeline.steps[0].size_bytes == 4,
              "Commit was not independently visible before the kill")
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


async def recover(db, peer, abandoned, effects):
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
        lambda: db.load_step(*old, "saved@v1"),
        lambda: db.commit_step(*old, "saved@v1", "null"),
        lambda: db.commit_step(*old, "pending@v1", "false"),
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
    check(await peer.load_step(*current.owner, "saved@v1") == "null", "Lost committed JSON null")
    check(await peer.load_step(*current.owner, "pending@v1") is None, "Fabricated uncommitted result")
    external_call(effects, "pending")
    await peer.commit_step(*current.owner, "pending@v1", "true")
    first, second = (await db.list_job_steps(job_id)).steps
    check((first.committed_attempt, first.reused_attempt, second.committed_attempt, second.reused_attempt)
          == (1, 2, 2, None), "Incorrect checkpoint reuse history")
    check(effects.read_text(encoding="ascii").splitlines() == ["pending", "saved", "pending"],
          "External calls did not match the commit windows")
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
            await recover(db, peer, abandoned, directory / (name + ".effects"))
            again = await peer.enqueue(req)
            check(again.deduplicated and again.job.id == abandoned.id, "Receipt not preserved")
        finally:
            await peer.close()
    finally:
        await db.close()


async def compare_steps(backend, directory):
    """Measure one-shot execution only. Do not gate on machine-dependent wall time."""
    from jobloom import EnqueueRequest, JobLoom, current_context

    n = 16
    async with await connect(backend, "kill_" + secrets.token_hex(8), directory, initialize=True) as store:
        app = JobLoom(store)
        store.load_step = AsyncMock(wraps=store.load_step)
        store.commit_step = AsyncMock(wraps=store.commit_step)

        async def value():
            return 1

        async def run(job):
            if job.job_type == "plain":
                return await value()
            return await current_context().step("cost@v1", value)

        for kind, count in [("plain", 0), ("stepped", n)]:
            app.register_job(kind, run)
            jobs = await store.enqueue_batch([EnqueueRequest(kind) for _ in range(n)])
            start = time.perf_counter()
            settled = await app.run_once(limit=n)
            elapsed = (time.perf_counter() - start) * 1000
            calls = store.load_step.await_count, store.commit_step.await_count
            check(settled == n and calls == (count, count), "Unexpected step operation count")
            # A failed attempt also counts as processed; verify success outside the timed interval.
            for job in jobs:
                final = await store.get_job(job.id)
                check(final.status == "completed" and final.result_json == 1, "Cost probe did not complete")
            print(f"{backend}: {n} {kind} Jobs: {calls[0]} loads, {calls[1]} commits, {elapsed:.2f} ms")


async def lose_notifications():
    """Keep a real PG worker running with the LISTEN socket gone, then reconnect."""
    from unittest.mock import patch

    import psycopg
    from jobloom import DatabaseNamingConfig, EnqueueRequest, JobLoom
    from jobloom.postgres import PostgresBackend

    dsn = isolated_service("postgres")[SERVICES["postgres"]]
    names = DatabaseNamingConfig(schema="lost_" + secrets.token_hex(8), table_prefix="probe_")
    async with (
        await PostgresBackend.open(dsn, naming=names, auto_migrate=True, enable_listen_notify=False) as writer,
        await PostgresBackend.open(dsn, naming=names) as worker_store,
        await PostgresBackend.open(dsn, naming=names) as observer,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True) as control,
    ):
        listener = worker_store._listener
        check(listener is not None and observer._listener is listener, "Expected a shared LISTEN socket")
        original = listener.connection.info.backend_pid
        check(original != control.info.backend_pid, "Not a dedicated listener")
        reconnect = listener._connect
        offline, release, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()

        # Hold only the reconnect handshake, not the worker's poll, clock,
        # queries or events. Otherwise a fast reconnect can mask a missed hint.
        async def held_reconnect():
            offline.set()
            await release.wait()
            return await reconnect()

        await writer.upsert_config("global", "default", {"draining": True})
        app = JobLoom(worker_store, instance_id="polling", poll_interval_ms=40, lease_ms=1500)
        seen = []

        async def record(job):
            seen.append(job.id)

        app.register_job("during-outage", record)
        with patch.object(listener, "_connect", held_reconnect):
            killed = await control.execute("SELECT pg_terminate_backend(%s)", (original,))
            check((await killed.fetchone())[0], "Failed to drop the isolated listener")
            await offline.wait()
            observer.wakeup_event.clear()
            worker_store.wakeup_event.clear()
            running = asyncio.create_task(app.start(stop))
            try:
                while not await writer.list_workers(status="draining"):
                    check(not running.done(), "Worker stopped before config polling")
                    await asyncio.sleep(0.02)
                row = await writer.enqueue(EnqueueRequest("during-outage", max_attempts=1))
                await writer.upsert_config("global", "default", {"draining": False})
                while (await writer.get_job(row.job.id)).status != "completed":
                    check(not running.done(), "Worker stopped while listener was down")
                    await asyncio.sleep(0.02)
                check(seen == [row.job.id] and len(await writer.list_attempts(row.job.id)) == 1,
                      "Polling lost or repeated work")
                check(listener.connection is None and not observer.wakeup_event.is_set(),
                      "Notification or reconnect masked a missed poll")
            finally:
                stop.set()
                release.set()
                await running

        while listener.connection is None:
            await asyncio.sleep(0.02)
        check(listener.connection.info.backend_pid != original, "Listener did not reconnect")
        for event in (observer.wakeup_event, worker_store.wakeup_event):
            event.clear()
        later = await writer.enqueue(EnqueueRequest("after-reconnect"))
        await asyncio.gather(observer.wakeup_event.wait(), worker_store.wakeup_event.wait())
        check((await observer.get_job(later.job.id)).status == "pending", "Wake preceded visibility")
    check(listener.connection is None and listener._task.done(), "Orphaned listener")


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
            print(f"{backend}: SIGKILL, only uncommitted effect repeated, lost reply reused, stale writes fenced")
            await asyncio.wait_for(compare_steps(backend, Path(tmp)), timeout=30)
            if backend == "postgres":
                await asyncio.wait_for(lose_notifications(), timeout=20)
                print("postgres: LISTEN lost, config and claim recovered by polling, shared listener reconnected")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except ProbeFailure as exc:
        raise SystemExit(str(exc)) from None
    except asyncio.TimeoutError:
        raise SystemExit("Timed out waiting for worker or recovery") from None
    except Exception:  # noqa: BLE001 - never echo driver messages, URLs or lease proofs
        raise SystemExit("Worker recovery probe failed; check SDK installation and disposable services") from None
