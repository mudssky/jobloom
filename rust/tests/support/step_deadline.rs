//! C86: wait inside each mutation after the initial clock and lock checks.
use jobloom::*;

pub async fn check(db: &dyn Backend, install_delay: impl Future<Output = ()>) {
    let steps = db.step_store().unwrap();
    let claim = async |ms| {
        db.claim(ClaimRequest {
            lease_duration_ms: ms,
            ..ClaimRequest::new("owner")
        })
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease()
    };
    db.enqueue(EnqueueRequest::new("fetch", serde_json::json!({})))
        .await
        .unwrap();
    let old = claim(30_000).await;
    steps
        .commit_step(&old, "saved@v1", "1", None)
        .await
        .unwrap();
    db.fail_or_retry(&old, None, "retry".into(), Some(db.now().await.unwrap()))
        .await
        .unwrap();

    install_delay.await;
    let next = claim(250).await;
    assert_eq!(
        steps.load_step(&next, "saved@v1").await.unwrap_err().code(),
        "fencing_mismatch"
    );
    assert_eq!(
        db.list_job_steps(&old.job_id).await.unwrap().steps[0].reused_attempt,
        None
    );
    db.enqueue(EnqueueRequest {
        execution_timeout_ms: Some(250),
        ..EnqueueRequest::new("fetch", serde_json::json!({}))
    })
    .await
    .unwrap();
    let other = claim(30_000).await;
    assert_eq!(
        steps
            .commit_step(&other, "late@v1", "2", None)
            .await
            .unwrap_err()
            .code(),
        "fencing_mismatch"
    );
    assert!(
        db.list_job_steps(&other.job_id)
            .await
            .unwrap()
            .steps
            .is_empty()
    );
}
