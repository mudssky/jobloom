//! C75. The observed writer is used only for the two marked mutations
//! and reconciliation. Independent reader traffic cannot spend a fault.
use chrono::Duration;
use jobloom::*;
use serde_json::json;
use tokio::time::sleep;

pub fn configured() -> SubmitRunRequest {
    let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!({}))]);
    req.on_finish = Some(RunFinishPolicy::new("reports", "summarize"));
    req
}

pub async fn check(
    writer: &dyn Backend,
    peer: &dyn Backend,
    arm: impl Fn(),
    counts: impl Fn() -> (usize, usize),
    reconnect: impl AsyncFn(),
) {
    let run = peer.submit_run(configured()).await.unwrap();
    let due = peer.now().await.unwrap() + Duration::milliseconds(300);
    let record = peer
        .dispatch_store()
        .unwrap()
        .declare_schedule(
            ScheduleDef::every("s", 10),
            EnqueueTarget::new("bulk", "fetch"),
            0,
            due,
        )
        .await
        .unwrap();
    let next = due + Duration::seconds(10);
    while peer.now().await.unwrap() < due {
        sleep(std::time::Duration::from_millis(10)).await;
    }
    let request = DispatchRequest::automatic(&record, "writer", next, None).unwrap();
    let initial = counts();
    arm();
    let err = writer
        .dispatch_store()
        .unwrap()
        .dispatch_schedule(request.clone())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "outcome_unknown");
    assert_eq!(counts(), (initial.0 + 1, initial.1 + 1));
    assert_eq!(
        peer.dispatch_store()
            .unwrap()
            .dispatch_schedule(request)
            .await
            .unwrap_err()
            .code(),
        "invalid_state_transition"
    );
    assert_eq!(
        peer.get_schedule("s").await.unwrap().next_run_at,
        Some(next)
    );
    let owner = peer
        .claim(ClaimRequest::new("peer"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(owner.job.run_id.as_ref(), Some(&run.id));
    reconnect().await;
    arm();
    let err = writer.complete(&owner.lease(), None).await.unwrap_err();
    assert_eq!(err.code(), "outcome_unknown");
    assert_eq!(counts(), (initial.0 + 2, initial.1 + 2));
    reconnect().await;
    assert_eq!(counts(), (initial.0 + 2, initial.1 + 2));
    for reader in [peer, writer] {
        let receipts = reader
            .dispatch_reader()
            .unwrap()
            .list_schedule_deliveries("s", Page::default())
            .await
            .unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].scheduled_for, Some(due));
        let history = reader
            .run_finish_store()
            .unwrap()
            .list_run_finishes(&run.id)
            .await
            .unwrap();
        assert_eq!(history.finishes.len(), 1);
        let row = &history.finishes[0];
        assert_eq!(
            (row.status, row.outcome, row.terminal_generation),
            (RunStatus::Completed, FinishOutcome::Enqueued, 1)
        );
        assert_eq!(
            reader.get_job(&receipts[0].job_id).await.unwrap().queue,
            "bulk"
        );
        assert_eq!(
            reader
                .get_job(row.job_id.as_deref().unwrap())
                .await
                .unwrap()
                .queue,
            "reports"
        );
        assert_eq!(reader.list_jobs(Default::default()).await.unwrap().len(), 3);
    }
}
