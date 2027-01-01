//! C75/C87. The observed writer is used only for the two marked mutations
//! and reconciliation. Independent reader traffic cannot spend a fault.
use chrono::Duration;
use jobloom::*;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::time::sleep;

pub fn configured() -> SubmitRunRequest {
    let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!({}))]);
    req.on_finish = Some(RunFinishPolicy::new("reports", "summarize"));
    req
}

#[derive(Clone, Copy)]
pub enum Case {
    Dispatch,
    Step,
}

pub async fn check(
    case: Case,
    writer: &dyn Backend,
    peer: Arc<dyn Backend>,
    arm: impl Fn(),
    counts: impl Fn() -> (usize, usize),
    reconnect: impl AsyncFn(),
) {
    if matches!(case, Case::Step) {
        peer.enqueue(EnqueueRequest::new("fetch", json!({})))
            .await
            .unwrap();
        let owner = peer
            .claim(ClaimRequest::new("writer"))
            .await
            .unwrap()
            .pop()
            .unwrap();
        let lease = owner.lease();
        let initial = counts();
        let effects = Arc::new(AtomicUsize::new(0));
        let external_call = || {
            effects.fetch_add(1, Ordering::SeqCst);
            "null"
        };
        let saved = external_call();
        arm();
        let error = writer
            .step_store()
            .unwrap()
            .commit_step(&lease, "x@v1", saved, None)
            .await
            .unwrap_err();
        assert_eq!(error.code(), "outcome_unknown");
        let recovered = peer
            .step_store()
            .unwrap()
            .load_step(&lease, "x@v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered, saved);
        reconnect().await;
        peer.fail_or_retry(
            &lease,
            None,
            "lost reply".into(),
            Some(peer.now().await.unwrap()),
        )
        .await
        .unwrap();
        // Re-enter through a real handler on the independent handle.
        let app = JobLoom::with_backend("reconcile", peer.clone());
        let calls = effects.clone();
        app.register_job("fetch", move |ctx, _| {
            let calls = calls.clone();
            async move {
                let value = ctx
                    .step("x@v1", || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        async { Ok(serde_json::Value::Null) }
                    })
                    .await
                    .unwrap();
                assert!(value.is_null());
                ExecutionResult::completed(None)
            }
        })
        .unwrap();
        assert_eq!(app.run_once("default", 1).await.unwrap(), 1);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        let rows = peer.list_job_steps(&lease.job_id).await.unwrap();
        assert_eq!(rows.steps.len(), 1);
        assert_eq!(rows.steps[0].size_bytes, 4);
        assert_eq!(rows.steps[0].reused_attempt, Some(2));
        assert_eq!(counts(), (initial.0 + 1, initial.1 + 1));
        return;
    }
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
    for reader in [peer.as_ref(), writer] {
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
