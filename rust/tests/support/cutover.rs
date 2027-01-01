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
    store.complete(&claim.lease(), None).await.unwrap();
}
