#[path = "monitor/scheduler.rs"]
mod scheduler_progress;
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::DateTime;
use jobloom::MemoryBackend;

async fn fixture(_case: &str) -> support::Fixture {
    let clock = Arc::new(AtomicI64::new(1_767_225_600_000));
    let stored = clock.clone();
    let backend = MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(stored.load(Ordering::SeqCst)).unwrap()
    });
    support::Fixture::new(Arc::new(backend), Some(clock))
}

support::conformance!(fixture);

#[tokio::test]
async fn blocked_runs_types_and_delayed_unkeyed_jobs_do_not_hide_eligible_work() {
    use jobloom::*;
    let b = MemoryBackend::new();
    let hot = EnqueueRequest {
        priority: Priority::HIGH,
        ..EnqueueRequest::new("fetch", serde_json::json!({}))
    };
    b.enqueue_batch(vec![
        EnqueueRequest {
            run_at: Some(b.now().await.unwrap() + chrono::Duration::hours(1)),
            ..hot.clone()
        };
        300
    ])
    .await
    .unwrap();
    b.enqueue_batch(vec![
        EnqueueRequest {
            job_type: "ignored".into(),
            ..hot.clone()
        };
        300
    ])
    .await
    .unwrap();
    b.enqueue_batch(vec![
        EnqueueRequest {
            job_type: "paused".into(),
            ..hot
        };
        300
    ])
    .await
    .unwrap();
    b.pause_job_type("default", "paused").await.unwrap();
    let run = b
        .submit_run(SubmitRunRequest::new(
            "fetch",
            vec![
                SubmitRunItem {
                    priority: Some(Priority::HIGH),
                    ..SubmitRunItem::new(serde_json::json!({}))
                };
                300
            ],
        ))
        .await
        .unwrap();
    b.pause_run(&run.id).await.unwrap();
    let eligible = b
        .enqueue(EnqueueRequest::new("fetch", serde_json::json!({})))
        .await
        .unwrap()
        .job;
    let req = ClaimRequest {
        accepted_job_types: Some(vec!["fetch".into(), "paused".into()]),
        ..ClaimRequest::new("typed")
    };
    assert_eq!(b.claim(req).await.unwrap()[0].job.id, eligible.id);
}

#[tokio::test]
async fn deadline_overflow_rejects_every_reservation_before_any_write() {
    use jobloom::*;
    let b =
        MemoryBackend::with_clock(|| DateTime::from_timestamp_millis(99_999_999_999_998).unwrap());
    b.set_resource_limit(ResourceLimitRequest::new("resource").max_concurrency(1))
        .await
        .unwrap();
    assert_eq!(
        b.cooldown_resource("resource", 2).await.unwrap_err().code(),
        "invalid_argument"
    );
    assert!(
        b.get_resource_limit("resource")
            .await
            .unwrap()
            .unwrap()
            .cooldown_until
            .is_none()
    );
    let items = vec![
        SubmitRunItem {
            priority: Some(Priority::HIGH),
            execution_timeout_ms: Some(1),
            ..SubmitRunItem::new(serde_json::json!({}))
        },
        SubmitRunItem {
            execution_timeout_ms: Some(2),
            ..SubmitRunItem::new(serde_json::json!({}))
        },
    ];
    let mut req = SubmitRunRequest::new("fetch", items);
    req.run_concurrency = 2;
    let run = b.submit_run(req).await.unwrap();
    let claim = ClaimRequest {
        limit: 2,
        lease_duration_ms: 1,
        ..ClaimRequest::new("worker")
    };
    assert_eq!(b.claim(claim).await.unwrap_err().code(), "invalid_argument");
    assert_eq!(b.get_run(&run.id).await.unwrap().running_items, 0);
    for job in b.list_jobs(Default::default()).await.unwrap() {
        assert_eq!(
            (job.status, job.attempts, job.fencing_token),
            (JobStatus::Pending, 0, 0)
        );
        assert!(
            b.list_attempts(&job.id, Default::default())
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c83_step_cleanup_and_replay() {
    let db = Arc::new(MemoryBackend::new());
    support::cleanup_steps(db.clone(), db).await;
}
