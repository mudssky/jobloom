"""Cross-process dispatch barriers. Loaded only by the isolated Python driver."""

import asyncio
import json
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

from jobloom import (
    EnqueueTarget,
    FinishPolicy,
    JobLoom,
    JobLoomError,
    QueuePolicy,
    ScheduleDef,
)
from jobloom.calendar import instant, stamp

FIXTURE = Path(__file__).resolve().parents[1] / "spec/v1/conformance/queue-policies.json"
TARGET = EnqueueTarget("bulk", "fetch", {"page": 1})


def require(ok):
    if not ok:
        raise ValueError("M9 invariant failed")


async def rejected(operation, code):
    try:
        await operation
    except JobLoomError as exc:
        require(exc.code == code)
        return
    raise ValueError("M9 stale operation accepted")


async def until(store, instant):
    while (now := await store.now()) < instant:
        await asyncio.sleep(min(25, instant - now) / 1000)


@asynccontextmanager
async def peer(phase, **options):
    """One other SDK process per phase. Only the two explicit drop cases
    may close their reply channel without a JSON acknowledgement."""
    script = Path(os.environ["JOBLOOM_M9_TS"])
    require(script.name == "interop-ts.mjs" and script.is_absolute())
    process = await asyncio.create_subprocess_exec(
        "node", str(script), "m9-" + phase, env=dict(os.environ, JOBLOOM_M9_CASE=json.dumps(options)),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def ready(process, phase):
    msg = json.loads(await asyncio.wait_for(process.stdout.readline(), 10))
    require(msg["phase"] == phase)
    return msg


async def result(process, *, dropped=False):
    output, _ = await asyncio.wait_for(process.communicate(), 15)
    require(process.returncode == 0)
    if dropped:
        require(not output)
        return None
    return json.loads(output)


class Measured:
    """Count calls at the SDK/storage boundary, not inferred table sizes."""

    def __init__(self, store):
        self.store = store
        self.stats = {}
        self.guard = None

    def __getattr__(self, key):
        return getattr(self.store, key)

    async def now(self):
        self.stats["clock"] += 1
        return await self.store.now()

    async def try_acquire(self, *args):
        self.guard = await self.store.try_acquire(*args)
        return self.guard

    async def renew(self, *args):
        self.guard = await self.store.renew(*args)
        return self.guard

    async def list_due_schedules(self, cutoff, **page):
        self.stats["pages"] += 1
        rows = await self.store.list_due_schedules(cutoff, **page)
        self.stats.update(cutoff=cutoff, rows=len(rows))
        if rows:
            self.stats.update(first=rows[0].id, last=rows[-1].id)
        return rows

    async def get_schedule(self, name):
        self.stats["lookup"] += 1
        return await self.store.get_schedule(name)

    async def list_schedules(self):
        self.stats["inventory"] += 1
        return await self.store.list_schedules()

    async def dispatch_schedule(self, *args, **kwargs):
        self.stats["writes"] += 1
        return await self.store.dispatch_schedule(*args, **kwargs)

    async def tick(self, app):
        self.stats = dict(clock=0, pages=0, inventory=0, lookup=0, writes=0)
        self.stats["won"] = await app.tick()
        return self.stats


async def contend(store, due):
    """Go created 66 tied occurrences and 4096 future callbacks. TS and
    Python must reach the same authorized row before either starts CAS."""
    await until(store, due)
    async with peer("race") as other:
        await ready(other, "race")

        async def approve(request):
            if request.schedule.id != "s0065" or request.target != TARGET:
                return False
            other.stdin.write(b"go\n")
            return True

        measured = Measured(store)
        app = JobLoom(measured, scheduler_only=True, dispatch_namespace="interop", dispatch_policy=approve)
        ticks = {"python": [await measured.tick(app), await measured.tick(app)],
                 "ts": (await result(other))["ticks"]}
    for first, second in ticks.values():
        require(first["cutoff"] == second["cutoff"] >= due and first["won"] == 0)
        require((first["rows"], first["first"], first["last"], first["writes"]) == (64, "s0000", "s0063", 0))
        require((second["rows"], second["first"], second["last"], second["writes"]) == (2, "s0064", "s0065", 1))
        for row in (first, second):
            require(row["clock"] == row["pages"] == 1 and not row["inventory"] and not row["lookup"])
    require(sorted(pair[1]["won"] for pair in ticks.values()) == [0, 1])
    (sent,) = await store.list_schedule_deliveries("s0065")
    (job,) = await store.list_jobs()
    require(sent.job_id == job.id and sent.scheduled_for == due and sent.outcome == "enqueued")
    require((await store.get_schedule("s0064")).next_run_at == due)
    inventory = await store.list_schedules()
    require(len(inventory) == 4162 and sum(row.next_run_at > due for row in inventory) == 4097)
    # Remove the ineligible prefix from the next, independent leader exercise.
    for i in range(64):
        await store.pause_schedule(f"s{i:04}")
    await store.set_schedule_paused("s0064", expected_revision=1, paused=True)
    return ticks


async def recreate(store):
    app = JobLoom(store, dispatch_namespace="interop", dispatch_policy=lambda req: req.schedule.id == "s0065")
    (old,) = await app.list_schedule_deliveries("s0065")
    async with peer("retire") as other:
        require(await result(other) == {"revision": 2})
    (tombstone,) = await app.list_schedule_definitions("s0065")
    require(tombstone.deleted and tombstone.revision == 2)
    calendar = ScheduleDef.every("s0065", 3600)
    await rejected(app.declare_schedule(calendar, TARGET, expected_revision=0), "invalid_state_transition")
    new = await app.declare_schedule(calendar, TARGET, expected_revision=2)
    require(new.revision == 3)
    intent = secrets.token_hex(16)
    async with peer("drop-manual", intent=intent) as other:
        await result(other, dropped=True)
    manual, original = await app.list_schedule_deliveries("s0065")
    require(original == old and manual.revision == 3 and manual.id == "srun_" + intent and manual.scheduled_for is None)
    require(new.schedule.next_run_at == (await store.get_schedule("s0065")).next_run_at)
    require({j.id for j in await store.list_jobs()} == {old.job_id, manual.job_id} and old.job_id != manual.job_id)
    return {"revisions": [old.revision, tombstone.revision, new.revision], "manual_reconciled": True}


async def handoff(store):
    measured = Measured(store)
    app = JobLoom(measured, instance_id="previous", scheduler_only=True, dispatch_leader=True,
                  dispatch_namespace="interop", dispatch_policy=lambda r: r.schedule.id == "handoff",
                  leader_ttl_ms=1200, scheduler_interval_ms=200)
    idle = [await measured.tick(app)]
    old = measured.guard
    await until(store, old.expires_at - 1000)
    idle.append(await measured.tick(app))
    require(all(row["pages"] == 1 and not row["rows"] and not row["won"] for row in idle))
    renewed = measured.guard
    require(renewed.generation == old.generation and renewed.expires_at > old.expires_at)
    due = await store.now() + 350
    await store.declare_schedule(ScheduleDef.every("handoff", 3600, mode="leader"), TARGET, due, expected_revision=0)
    # Both participants bind the same leader callback. The TS successor
    # pauses at 'handoff', which sorts before 'mirror' on the same page.
    mirror = ScheduleDef.every("mirror", 3600, mode="leader")
    await store.upsert_schedule(mirror, due)
    prior = await app.register_schedule(mirror, lambda: None)
    await until(store, max(renewed.expires_at, due))
    async with peer("leader") as other:
        guard = await ready(other, "leader")
        require(int(guard["generation"]) > renewed.generation)
        proof = dict(instance_id=renewed.holder_id, trigger_source="schedule",
                     scheduled_for=due, next_run_at=due + 3600000, expected_revision=1, leader=renewed)
        require(prior.revision == guard["callback"] == 1)
        await rejected(store.dispatch_schedule("handoff", **proof), "fencing_mismatch")
        await rejected(store.claim_schedule_run("mirror", **proof), "fencing_mismatch")
        for name in ("handoff", "mirror"):
            require((await store.get_schedule(name)).next_run_at == due)
        other.stdin.write(b"go\n")
        require((await result(other))["won"] == 2)
    await app.shutdown()
    (row,) = await store.list_schedule_deliveries("handoff")
    require(row.scheduled_for == due)
    (callback,) = await store.list_schedule_runs("mirror")
    require(callback.scheduled_for == due and callback.instance_id == "successor" and callback.status == "completed")
    return {"idle": [row["rows"] for row in idle], "old": str(renewed.generation),
            "new": str(guard["generation"]), "callback": callback.instance_id}


async def callbacks(store):
    events = []
    app = JobLoom(store, instance_id="python", observer=events.append)
    calls = []
    due = await store.now() + 500
    for name in ("left", "right"):
        await store.upsert_schedule(ScheduleDef.every(name, 3600), due)
    await app.register_schedule(ScheduleDef.every("left", 3600), lambda: calls.append("left"))
    await app.register_schedule(ScheduleDef.every("binding", 3600), lambda: calls.append("stale"))
    async with peer("callbacks") as other:
        require((await ready(other, "callbacks"))["revision"] == 2)
        await rejected(asyncio.wait_for(app.start(), 5), "invalid_state_transition")
        await rejected(app.trigger_schedule_now("binding"), "invalid_state_transition")
        events.clear()
        await until(store, due)
        other.stdin.write(b"go\n")
        require(await app.tick() == 1)
        require(any(e.kind == "error" and e.code == "invalid_state_transition" for e in events))
        require((await store.get_schedule("binding")).next_run_at == due)
        require(not await store.list_schedule_runs("binding"))
        # Python tick counts admission. Wait for the automatic lease to
        # settle before requesting a non-reentrant manual callback.
        while (state := await store.get_schedule("left")).running_run_id:
            await asyncio.sleep(0.01)
        before = state.next_run_at
        await app.trigger_schedule_now("left")
        require((await store.get_schedule("left")).next_run_at == before)
        require((await result(other))["calls"] == 2 and calls == ["left", "left"])
    for name, owner in (("left", "python"), ("right", "ts")):
        rows = await store.list_schedule_runs(name)
        require(sorted(row.trigger_source for row in rows) == ["manual", "schedule"])
        require(all(row.status == "completed" and row.instance_id == owner for row in rows))
    await app.unregister_schedule("binding", expected_revision=2)
    return {"left": "python", "right": "ts", "manual_preserved_cursor": True, "stale_rejected": True}


async def settle(store):
    app = JobLoom(store, dispatch_namespace="interop", dispatch_policy=lambda r: r.target.job_type == "report")
    expiry = await store.now() + 700
    cases = {"pair": [{}, {}], "cancel": [{}, {}], "skip": [{}], "expiry": [{"expires_at": expiry}],
             "rescue": [{"execution_timeout_ms": 200}], "lost": [{}]}
    ids = {}
    for queue, items in cases.items():
        policy = FinishPolicy("reports", "report", {"case": queue}, when=("completed",) if queue == "skip" else None)
        run = await app.submit_run("item", items, queue=queue, run_concurrency=2, max_attempts=1, on_finish=policy)
        ids[queue] = run.id
    async with peer("seal", **ids) as other:
        state = await ready(other, "seal")
        (member,) = await store.claim("python", queue="pair")
        await until(store, max(expiry, state["until"]))
        other.stdin.write(b"go\n")
        await store.complete(*member.owner)
        require((await result(other))["done"])
        await rejected(store.complete(*member.owner), "fencing_mismatch")
    async with peer("drop-complete") as other:
        await result(other, dropped=True)
    require(not await store.expire_jobs(limit=64) and not await store.rescue_expired_leases())
    expected = {"pair": "completed", "cancel": "cancelled", "skip": "cancelled",
                "expiry": "failed", "rescue": "failed", "lost": "completed"}
    targets = set()
    for queue, run_id in ids.items():
        (row,) = (await store.list_run_finishes(run_id)).finishes
        run = await store.get_run(run_id)
        require(row.status == run.status == expected[queue] and row.terminal_generation == run.terminal_generation == 1)
        require(row.total_items == len(cases[queue]) and not run.running_items)
        if queue == "skip":
            require(row.outcome == "skipped" and not row.job_id)
            continue
        job = await store.get_job(row.job_id)
        require(not job.run_id and job.payload_json == {"input": {"case": queue}, "run": row.snapshot()})
        targets.add(job.id)
    require(len(targets) == 5 and targets == {job.id for job in await store.list_jobs(queue="reports")})
    return {"terminal": expected, "enqueued": len(targets), "skipped": 1, "completion_reconciled": True}


class Probes:
    """Allow real claims only; inject the requested failure precisely at B."""

    def __init__(self, store, fault=None):
        self.store = store
        self.fault = fault
        self.probes = []

    def __getattr__(self, key):
        return getattr(self.store, key)

    async def claim(self, worker, **options):
        name = options["queue"].rsplit("-", 1)[-1]
        self.probes.append(name)
        require(options["limit"] == 1 and options["accepted_job_types"] == ["item"])
        if self.fault and name == "b":
            raise JobLoomError(self.fault)
        return await self.store.claim(worker, **options)


async def shared_slot(store, policy):
    """Hold the first handler while a second invocation requests the only slot."""
    meter = Probes(store)
    worker = JobLoom(meter, queue_policy=policy, concurrency=1)
    active, requested, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def hold(_):
        active.set()
        await release.wait()

    async def second():
        await active.wait()
        requested.set()
        return await worker.run_once()

    worker.register_job("item", hold)
    calls = asyncio.gather(worker.run_once(), second())
    try:
        await asyncio.wait_for(requested.wait(), 5)
        running = await store.list_jobs(status="running")
        require(len(meter.probes) == 1 and sum(j.queue in policy.queues for j in running) == 1)
    finally:
        release.set()
        counts = await asyncio.wait_for(calls, 5)
    require(counts == [1, 1] and len(meter.probes) == 2)
    return {"concurrent_calls": 2, "slots": 1, "probes": meter.probes}


async def queues(store):
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    async with peer("queues", fixture=fixture) as other:
        seeded = (await result(other))["seeded"]
    report = {}
    holes = {row["strategy"]: row["probes"] for row in fixture["holes"]}
    for case in fixture["backlog"]:
        strategy, turns = case["strategy"], fixture["turns"]
        record = report[strategy] = {}
        for condition in ("backlog", "empty", "unsupported", "saturated", "paused",
                          "all_empty", "backend_unavailable", "outcome_unknown"):
            names = [f"{strategy}-{condition}-{q}" for q in fixture["queues"]]
            policy = QueuePolicy(strategy, names, case.get("weights"))
            fault = condition if condition in ("backend_unavailable", "outcome_unknown") else None
            meter = Probes(store, fault)
            app = JobLoom(meter, queue_policy=policy, concurrency=1)
            seen = []
            app.register_job("item", lambda job, out=seen: out.append(job.queue.rsplit("-", 1)[-1]))
            if fault:
                await rejected(app.run_once(), fault)
                require(not seen and meter.probes == ["a", "b"])
            elif condition == "all_empty":
                require(await app.run_once() == 0 and meter.probes == fixture["queues"])
            elif condition == "backlog":
                require(await app.run_once(limit=turns) == turns)
                require(meter.probes == seen == (case["cycle"] * turns)[:turns])
                record["capacity"] = await shared_slot(store, policy)
            else:
                for expected in holes[strategy]:
                    start = len(meter.probes)
                    require(await app.run_once() == 1 and seen[-1] == expected[-1])
                    require(meter.probes[start:] == expected)
                blocked = await store.list_jobs(queue=names[0])
                require(len(blocked) == int(condition != "empty") and all(j.attempts == 0 for j in blocked))
            record[condition] = {"probes": meter.probes, "claims": seen, "error": fault}
    return {"seeded": seeded, "strategies": report}


async def calendars(store):
    """Compare an actual cursor across SDKs and dispatch a foreign lower-case declaration."""
    fixture = json.loads(FIXTURE.with_name("timezones.json").read_text(encoding="utf-8"))
    zone, expr, after, expected = next(row for row in fixture["cron"] if row[0] == "America/Vancouver")
    anchor = instant(datetime.fromisoformat(after.replace("Z", "+00:00")))
    west = ScheduleDef.cron("tz-west", expr, timezone=zone)
    at = west.next_after(anchor, anchor)
    require(stamp(at) == expected)
    await store.upsert_schedule(west, at)
    async with peer("calendar", anchor=anchor) as other:
        cursors = await result(other)
    east = await store.get_schedule("tz-east")
    require(cursors == {"west": at, "east": east.next_run_at} and east.timezone == "Asia/Shanghai")
    await until(store, east.next_run_at)
    app = JobLoom(store, dispatch_namespace="interop", dispatch_policy=lambda r: (
        r.schedule.id == east.id and r.schedule.timezone == east.timezone and r.target.queue == "clock"
    ))
    for _ in range(4):
        if await app.tick():
            break
    (receipt,) = await app.list_schedule_deliveries(east.id)
    require(receipt.scheduled_for == east.next_run_at and receipt.revision == 1)
    return {"version": fixture["version"], "west": expected, "east": east.timezone, "delivered": True}


async def exercise(store):
    """Go creates tied definitions. TS and Python alternate owners on this authority."""
    due = int(os.environ["JOBLOOM_M9_DUE"])
    return {
        "ticks": await contend(store, due),
        "lifecycle": await recreate(store),
        "callbacks": await callbacks(store),
        "leader": await handoff(store),
        "finishes": await settle(store),
        "queues": await queues(store),
        "calendar": await calendars(store),
    }
