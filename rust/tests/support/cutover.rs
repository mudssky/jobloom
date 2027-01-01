//! Live upgrade assertions. Only test-owned, unclaimed fixtures receive a
//! synthetic high ordinal. The upgraded adapter performs every transition.
use jobloom::*;

pub async fn check(store: &dyn Backend) {
    let governance = store.governance_store().unwrap();
    governance.pause_queue("default").await.unwrap();
    assert!(
        store
            .claim(ClaimRequest::new("paused"))
            .await
            .unwrap()
            .is_empty()
    );
    governance.resume_queue("default").await.unwrap();
    let receipt = store
        .enqueue(EnqueueRequest {
            submission_id: Some("kept".into()),
            ..EnqueueRequest::new("fetch", serde_json::json!({}))
        })
        .await
        .unwrap();
    assert!(receipt.deduplicated);
    assert_eq!(receipt.job.id, "legacy");
    assert_eq!(receipt.job.fencing_token, 9_007_199_254_740_993);
    assert_eq!(
        (receipt.job.expires_at, receipt.job.execution_timeout_ms),
        (None, None)
    );
    let claim = store
        .claim(ClaimRequest::new("upgraded"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.job.id, receipt.job.id);
    assert_eq!(
        (claim.job.attempts, claim.attempt.fencing_token),
        (1, 9_007_199_254_740_994)
    );
    assert!(claim.attempt.execution_deadline.is_none());
    let timeline = store.list_job_steps(&claim.job.id).await.unwrap();
    assert!(timeline.present && timeline.steps.is_empty());
    store.complete(&claim.lease(), None).await.unwrap();
}

/// New writes start only after the offline migration completed.
pub async fn declare(store: &dyn Backend) {
    let now = store.now().await.unwrap();
    store
        .dispatch_store()
        .unwrap()
        .declare_schedule(
            ScheduleDef::every("s", 1),
            EnqueueTarget::new("bulk", "fetch"),
            0,
            now + chrono::Duration::seconds(1),
        )
        .await
        .unwrap();
}

/// Re-open the upgraded authority for reads. Index reconstruction cannot
/// reinterpret a callback receipt or invent a legacy finish policy.
pub async fn verify_dispatch(store: &dyn Backend) {
    let reader = store.dispatch_reader().unwrap();
    let defs = reader.list_schedule_definitions(Some("cb")).await.unwrap();
    assert_eq!(defs.len(), 1);
    assert_eq!(
        (defs[0].kind, defs[0].revision, defs[0].deleted),
        (ScheduleKind::Callback, 7, false)
    );
    let cb = defs[0].schedule.as_ref().unwrap();
    assert!(cb.paused && cb.enabled);
    assert_eq!(cb.next_run_at.unwrap().timestamp_millis(), 60_000);
    let history = store
        .list_schedule_runs("cb", Page::default())
        .await
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(
        (history[0].id.as_str(), history[1].id.as_str()),
        ("old2", "old1")
    );
    assert!(
        history
            .iter()
            .all(|row| row.status == ScheduleRunStatus::Completed)
    );
    for id in ["cb", "s"] {
        assert!(
            reader
                .list_schedule_deliveries(id, Page::default())
                .await
                .unwrap()
                .is_empty()
        );
    }
    let r = store.get_run("r").await.unwrap();
    assert_eq!(
        (r.status, r.completed_items, r.terminal_generation),
        (RunStatus::Completed, 1, 0)
    );
    let x = store.get_job("x").await.unwrap();
    assert_eq!(
        (x.status, x.run_id.as_deref(), x.attempts),
        (JobStatus::Completed, Some("r"), 1)
    );
    let timeline = store.list_job_steps("x").await.unwrap();
    assert!(timeline.present && timeline.steps.is_empty());
    let rows = store
        .run_finish_store()
        .unwrap()
        .list_run_finishes("r")
        .await
        .unwrap();
    assert!(rows.finishes.is_empty() && !rows.truncated);
}
