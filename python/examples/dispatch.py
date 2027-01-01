"""A callback-free scheduler and an independent worker on one Memory authority."""

import asyncio
from secrets import token_hex

from jobloom import (
    DispatchRequest,
    EnqueueTarget,
    FinishPolicy,
    JobLoom,
    MemoryBackend,
    QueuePolicy,
    ScheduleDef,
)

CALENDAR = ScheduleDef.every("catalog", 60)
FETCH = EnqueueTarget("bulk", "refresh", {"page": 1})
REPORT = FinishPolicy("reports", "summarize")


def authorize(request: DispatchRequest) -> bool:
    if request.namespace != "example" or request.service_name != "catalog":
        return False
    if request.action == "on_finish":
        return (
            request.task_type == "refresh"
            and request.source_queue == "bulk"
            and request.target == REPORT
        )
    return (
        request.action in {"declare", "manual", "automatic", "unregister"}
        and request.schedule == CALENDAR
        and request.target == FETCH
    )


async def main():
    store = MemoryBackend()
    scheduler = JobLoom(
        store,
        service_name="catalog",
        scheduler_only=True,
        dispatch_namespace="example",
        dispatch_policy=authorize,
    )
    worker = JobLoom(
        store,
        queue_policy=QueuePolicy("weighted", ["bulk", "reports"], [3, 1]),
    )

    @worker.task("refresh")
    async def refresh(job):
        return {"refreshed": job.payload_json["page"]}

    @worker.task("summarize")
    async def summarize(job):
        print("batch:", job.payload_json["run"]["status"])

    # This example owns a fresh namespace. On restart read the definition;
    # do not redeclare unconditionally or silently replace a tombstone.
    state = await scheduler.declare_schedule(CALENDAR, FETCH, expected_revision=0)
    request_id = token_hex(16)  # Persist this intent before sending in a durable host.
    receipt = await scheduler.dispatch_schedule_now(
        state.id, expected_revision=state.revision, request_id=request_id
    )
    print("delivery:", receipt.outcome, "job:", receipt.job_status)
    await scheduler.submit_run(
        "refresh", [{"payload_json": {"page": 2}}], queue="bulk", on_finish=REPORT
    )
    await worker.run_once(limit=3)
    print("job:", (await store.get_job(receipt.job_id)).status)
    await scheduler.unregister_schedule(state.id, expected_revision=state.revision)


if __name__ == "__main__":
    asyncio.run(main())
