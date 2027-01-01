"""C65–69. Terminal edges are independent of how a member stops running."""

import asyncio
from dataclasses import replace

import pytest

from jobloom import (
    CachePolicy,
    FinishPolicy,
    JobLoom,
    JobLoomError,
    RetentionPolicy,
    ScheduleDef,
)
from jobloom.models import MAX_TOKEN

from .dispatch_support import FINISH, TARGET, dispatcher, edit_number, reopened
from .support import Case, error

pytestmark = pytest.mark.asyncio


async def test_C65_two_last_members_one_finish(case: Case):
    private = {"format": "brief"}
    app = dispatcher(case.store)
    run = await app.submit_run(
        "fetch",
        [{"item_key": "x", "priority": 1}, {"item_key": "y"}],
        run_concurrency=2,
        on_finish=replace(FINISH, payload_json=private),
    )
    private.clear()
    (first,) = await case.claim()
    (second,) = await case.claim("b")
    assert [first.job.item_key, second.job.item_key] == ["x", "y"]
    await asyncio.gather(
        case.store.complete(*first.owner), case.peer.complete(*second.owner)
    )
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await case.store.complete(*first.owner)
    parent = await case.peer.get_run(run.id)
    assert (
        parent.terminal_generation,
        parent.status,
        parent.completed_items,
        parent.running_items,
    ) == (1, "completed", 2, 0)
    (target,) = await case.peer.claim("w", queue="reports", limit=3)
    assert target.job.run_id is None and target.job.max_attempts == 3
    assert target.job.payload_json == {
        "input": {"format": "brief"},
        "run": {
            "run_id": run.id,
            "terminal_generation": "1",
            "status": "completed",
            "total_items": 2,
            "completed_items": 2,
            "failed_items": 0,
            "cancelled_items": 0,
            "finished_at_ms": parent.finished_at,
        },
    }
    await case.peer.fail_or_retry(*target.owner, error_message="not the parent")
    (row,) = (await app.list_run_finishes(run.id)).finishes
    assert (row.outcome, row.job_id, row.job_status) == (
        "enqueued",
        target.job.id,
        "dead",
    )
    assert parent == await case.store.get_run(run.id)
    assert len(await case.store.list_jobs()) == 3


async def test_C66_reopened_run_new_generation(case: Case):
    app = dispatcher(case.store)
    r = await app.submit_run("fetch", [{"item_key": "x"}], on_finish=FINISH)
    (first,) = await case.claim()
    dead = await case.store.fail_or_retry(*first.owner, error_message="failed")
    (original,) = (await app.list_run_finishes(r.id)).finishes
    assert original.job_status == "pending" and original.finished_at == dead.finished_at
    for child in (await app.rerun_failed(r.id), await app.clone_run(r.id)):
        await case.peer.cancel_run(child.id)
        assert not (await app.list_run_finishes(child.id)).finishes
    await case.peer.retry_dead_job(first.job.id)
    open_run = await case.store.get_run(r.id)
    assert (open_run.status, open_run.finished_at, open_run.terminal_generation) == (
        "running",
        None,
        1,
    )
    (second,) = await case.claim("b")
    assert second.job.id == first.job.id and second.job.fencing_token == 2
    await case.peer.complete(*second.owner)
    latest, prior = (await app.list_run_finishes(r.id)).finishes
    assert prior == original and prior.job_id != latest.job_id
    assert (prior.status, prior.failed_items, prior.terminal_generation) == (
        "failed",
        1,
        1,
    )
    assert (
        latest.status,
        latest.completed_items,
        latest.failed_items,
        latest.terminal_generation,
    ) == ("completed", 1, 0, 2)
    assert len(await case.store.list_jobs()) == 5
    for row in (latest, prior):
        job = await case.peer.get_job(row.job_id)
        assert job.payload_json["run"] == row.snapshot()


async def test_C67_cancel_versus_last_completion(case: Case):
    app = dispatcher(case.store)
    condition = replace(FINISH, when=("cancelled",))
    for order in ("race", "cancel", "complete"):
        run = await app.submit_run("fetch", [{}], on_finish=condition)
        (held,) = await case.claim()
        if order == "race":
            a, b = await asyncio.gather(
                case.store.complete(*held.owner),
                case.peer.cancel_run(run.id),
                return_exceptions=True,
            )
            assert error(a, "fencing_mismatch") != error(b, "invalid_state_transition")
        elif order == "cancel":
            await case.peer.cancel_run(run.id)
            with pytest.raises(JobLoomError, match="fencing_mismatch"):
                await case.store.complete(*held.owner)
        else:
            await case.store.complete(*held.owner)
            with pytest.raises(JobLoomError, match="invalid_state_transition"):
                await case.peer.cancel_run(run.id)
        (row,) = (await case.peer.list_run_finishes(run.id)).finishes
        assert row.terminal_generation == 1
        if row.status == "cancelled":
            assert (
                row.cancelled_items == 1
                and row.job_status == "pending"
                and order != "complete"
            )
        else:
            assert (
                row.completed_items == 1
                and row.job_id is None
                and row.outcome == "skipped"
                and order != "cancel"
            )
    whole = await app.submit_run("fetch", [{}, {}, {}], on_finish=condition)
    await case.claim()
    await case.peer.cancel_run(whole.id)
    (only,) = (await app.list_run_finishes(whole.id)).finishes
    assert (only.status, only.cancelled_items, only.outcome) == (
        "cancelled",
        3,
        "enqueued",
    )


async def test_C68_expiry_rescue_and_member_cancel(case: Case):
    app = dispatcher(case.store)
    expires = await case.store.now() + 500
    mixed = await app.submit_run(
        "fetch",
        [{"item_key": "x", "priority": 2}, {"expires_at": expires}],
        on_finish=FINISH,
    )
    (first,) = await case.claim()
    await case.store.complete(*first.owner)
    assert (await app.list_run_finishes(mixed.id)).finishes == []
    await case.store.pause_run(mixed.id)
    lost = await app.submit_run(
        "fetch", [{"execution_timeout_ms": 100}], max_attempts=1, on_finish=FINISH
    )
    (timeout,) = await case.claim()
    cancelled = await app.submit_run(
        "fetch", [{"item_key": "single"}], on_finish=FINISH
    )
    (single,) = await case.store.list_jobs(run_id=cancelled.id)
    await case.peer.cancel_job(single.id)
    await case.until(max(expires, timeout.job.locked_until))
    assert await case.peer.expire_jobs(limit=1) == 1
    assert await case.peer.rescue_expired_leases() == [timeout.job.id]
    with pytest.raises(JobLoomError, match="fencing_mismatch"):
        await case.store.complete(*timeout.owner)
    assert not await app.expire_jobs() and not await case.peer.rescue_expired_leases()
    for run, expected in [
        (mixed, ("partial_failed", 1, 0, 1)),
        (lost, ("failed", 0, 1, 0)),
        (cancelled, ("failed", 0, 0, 1)),
    ]:
        (row,) = (await app.list_run_finishes(run.id)).finishes
        assert (
            row.status,
            row.completed_items,
            row.failed_items,
            row.cancelled_items,
        ) == expected
        assert (await case.peer.get_job(row.job_id)).payload_json[
            "run"
        ] == row.snapshot()
    assert len(await case.peer.list_jobs(queue="reports")) == 3

    by_key = await app.submit_run("fetch", [{"dedup_key": "k"}], on_finish=FINISH)
    member = await case.store.get_job_by_dedup_key("default", "k")
    await case.peer.cancel_by_dedup_key("default", "k", member.id, 0)
    assert (await app.list_run_finishes(by_key.id)).finishes[0].status == "failed"
    exhausted = await app.submit_run("fetch", [{}], max_attempts=1, on_finish=FINISH)
    (claim,) = await case.claim()
    await case.store.fail_or_retry(
        *claim.owner, error_message="fail", retry_at=await case.store.now()
    )
    assert (await app.list_run_finishes(exhausted.id)).finishes[0].status == "failed"
    rescue = await app.submit_run("fetch", [{}], max_attempts=1, on_finish=FINISH)
    (lease,) = await case.claim(lease_ms=100)
    await case.until(lease.job.locked_until)
    assert await case.store.rescue_expired_leases() == [lease.job.id]
    assert (await app.list_run_finishes(rescue.id)).finishes[0].status == "failed"

    cache = await app.submit_run("cached", [{"cache_key": "v1:hit"}], on_finish=FINISH)
    await case.peer.cache_set("v1:hit", {"cached": True}, None)
    calls = []
    app.register_job("cached", lambda _: calls.append(1), cache=CachePolicy(True, 60))
    assert await app.run_once() == 1 and not calls
    assert (await app.list_run_finishes(cache.id)).finishes[0].status == "completed"


async def test_C69_finish_retention_and_large_generation(case: Case):
    old = await reopened(case)
    (member,) = await case.claim()
    await case.store.complete(*member.owner)
    history = await case.peer.list_run_finishes(old.id)
    assert len(history.finishes) == 16 and history.truncated
    row = history.finishes[0]
    assert row.terminal_generation == 9007199254740993
    await case.until(row.finished_at + 2)
    removed = await case.store.cleanup(RetentionPolicy(jobs_ms=1, limit=1))
    assert removed.runs == removed.jobs == 1
    with pytest.raises(JobLoomError, match="not_found"):
        await case.peer.list_run_finishes(old.id)
    (target,) = await case.peer.claim("w", queue="reports")
    assert target.job.payload_json["run"]["terminal_generation"] == "9007199254740993"
    await case.peer.complete(*target.owner)
    assert len(await case.store.list_jobs()) == 1

    r = await dispatcher(case.store).submit_run("fetch", [{}], on_finish=FINISH)
    for i in range(17):
        (member,) = await case.claim()
        await case.store.fail_or_retry(*member.owner, error_message="failed")
        if i != 16:
            await case.peer.retry_dead_job(member.job.id)
    rows = (await case.peer.list_run_finishes(r.id)).finishes
    assert [x.terminal_generation for x in rows] == list(range(17, 1, -1))
    await edit_number(case, "runs", r.id, "terminal_generation", MAX_TOKEN)
    with pytest.raises(JobLoomError, match="invalid_state_transition"):
        await case.store.retry_dead_job(member.job.id)
    assert (await case.peer.get_job(member.job.id)).status == "dead"


async def test_private_target_bounds_and_authorization(case: Case):
    app, untrusted = dispatcher(case.store), JobLoom(case.peer)
    for policy in (
        replace(FINISH, when=[]),
        replace(FINISH, when=["failed", "failed"]),
        replace(FINISH, when=["pending"]),
        replace(FINISH, queue=" "),
        replace(TARGET, dedup_key="not-allowed"),
        {"job_type": "arbitrary"},
    ):
        with pytest.raises(JobLoomError, match="invalid_argument"):
            await app.submit_run("fetch", [{}], on_finish=policy)
    with pytest.raises(JobLoomError, match="forbidden"):
        await untrusted.submit_run("fetch", [{}], on_finish=FINISH)
    exact = "界" * 5460 + "ab"  # two quotes + UTF-8 text = 16384
    d = ScheduleDef.every("bounded", 5)
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.declare_schedule(
            d, replace(TARGET, payload_json=exact + "x"), expected_revision=0
        )
    with pytest.raises(JobLoomError, match="invalid_argument"):
        await app.submit_run(
            "fetch", [{}], on_finish=FinishPolicy("reports", "finish", exact + "x")
        )
    assert await case.peer.list_runs() == await case.peer.list_jobs() == []
    await app.declare_schedule(
        d, replace(TARGET, payload_json=exact), expected_revision=0
    )
    await app.submit_run(
        "fetch", [{}], on_finish=FinishPolicy("reports", "finish", exact)
    )
    assert len(await case.peer.list_jobs()) == 1
