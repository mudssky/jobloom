use std::sync::Arc;

use chrono::{Duration, Utc};
use jobloom::{
    BackendMode, ClaimRequest, EnqueueRequest, ExecutionResult, JobLoom, JobLoomError, JobStatus,
    MemoryBackend, Priority, RunControlStatus, RunStatus, ScheduleDef, ScheduleRunStatus,
    SubmitRunItem, SubmitRunRequest, TriggerSource,
};
use serde_json::json;

#[tokio::test]
async fn c01_c02_c03_c04_queue_priority_and_dedup_bump() {
    let loom = JobLoom::memory();

    let low = loom
        .enqueue("scrape.song", json!({"song_id": 1}))
        .unwrap()
        .dedup_key("song:1")
        .priority(Priority::LOW)
        .send()
        .await
        .unwrap();
    assert!(!low.deduplicated);

    let normal = loom
        .enqueue("scrape.song", json!({"song_id": 2}))
        .unwrap()
        .dedup_key("song:2")
        .priority(Priority::NORMAL)
        .send()
        .await
        .unwrap();

    // C03 + C04: Re-enqueuing song:1 with URGENT bumps it in place ahead of song:2 without duplicating.
    let bumped = loom
        .enqueue("scrape.song", json!({"song_id": 1}))
        .unwrap()
        .dedup_key("song:1")
        .priority(Priority::URGENT)
        .send()
        .await
        .unwrap();
    assert!(bumped.deduplicated);
    assert!(bumped.priority_bumped);
    assert_eq!(bumped.job.id, low.job.id);
    assert_eq!(bumped.job.priority, Priority::URGENT);

    let claimed = loom
        .backend()
        .claim(ClaimRequest {
            queue: "default".to_string(),
            worker_id: "w1".to_string(),
            limit: 10,
            lease_duration_ms: 10_000,
            now: Utc::now(),
        })
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);
    assert_eq!(claimed[0].job.id, low.job.id);
    assert_eq!(claimed[1].job.id, normal.job.id);
}

#[tokio::test]
async fn c05_c08_c09_delayed_lease_rescue_and_fencing_guard() {
    let loom = JobLoom::memory();
    let t0 = Utc::now();

    // C05: future job is not claimed before run_at
    let delayed = loom
        .backend()
        .enqueue(EnqueueRequest {
            queue: "default".to_string(),
            job_type: "crawl.page".to_string(),
            payload_json: json!({"url": "https://example.com"}),
            run_id: None,
            item_key: None,
            dedup_key: None,
            priority: Priority::NORMAL,
            max_attempts: 3,
            run_at: Some(t0 + Duration::seconds(60)),
        })
        .await
        .unwrap();

    let empty = loom
        .backend()
        .claim(ClaimRequest {
            queue: "default".to_string(),
            worker_id: "worker-a".to_string(),
            limit: 1,
            lease_duration_ms: 5_000,
            now: t0,
        })
        .await
        .unwrap();
    assert!(empty.is_empty());

    // Claim once due
    let t1 = t0 + Duration::seconds(61);
    let claimed_a = loom
        .backend()
        .claim(ClaimRequest {
            queue: "default".to_string(),
            worker_id: "worker-a".to_string(),
            limit: 1,
            lease_duration_ms: 5_000,
            now: t1,
        })
        .await
        .unwrap();
    assert_eq!(claimed_a.len(), 1);
    let token_a = claimed_a[0].job.fencing_token;
    let attempt_a = claimed_a[0].attempt.id.clone();

    // C08: rescue after lease expires
    let t2 = t1 + Duration::seconds(10);
    let rescued = loom.backend().rescue_expired_leases(t2).await.unwrap();
    assert_eq!(rescued, vec![delayed.job.id.clone()]);

    // Worker B claims the rescued job with a higher fencing token
    let claimed_b = loom
        .backend()
        .claim(ClaimRequest {
            queue: "default".to_string(),
            worker_id: "worker-b".to_string(),
            limit: 1,
            lease_duration_ms: 5_000,
            now: t2,
        })
        .await
        .unwrap();
    assert_eq!(claimed_b.len(), 1);
    assert!(claimed_b[0].job.fencing_token > token_a);

    // C09: stale worker A MUST be rejected with fencing_mismatch
    let stale_res = loom
        .backend()
        .complete(&delayed.job.id, &attempt_a, token_a, None, t2)
        .await;
    assert!(matches!(stale_res, Err(JobLoomError::FencingMismatch { .. })));

    // Worker B succeeds cleanly
    let done = loom
        .backend()
        .complete(
            &delayed.job.id,
            &claimed_b[0].attempt.id,
            claimed_b[0].job.fencing_token,
            Some(json!({"ok": true})),
            t2,
        )
        .await
        .unwrap();
    assert_eq!(done.status, JobStatus::Completed);
}

#[tokio::test]
async fn c10_c11_c12_batch_run_pause_rerun_failed_and_cancel() {
    let loom = JobLoom::memory();
    let now = Utc::now();

    let run = loom
        .backend()
        .submit_run(
            SubmitRunRequest {
                task_type: "crawl.batch".to_string(),
                queue: "crawl".to_string(),
                run_concurrency: 2,
                max_attempts: 1,
                items: vec![
                    SubmitRunItem {
                        item_key: Some("k1".to_string()),
                        dedup_key: None,
                        payload_json: json!({"ok": true}),
                        priority: None,
                    },
                    SubmitRunItem {
                        item_key: Some("k2".to_string()),
                        dedup_key: None,
                        payload_json: json!({"ok": false}),
                        priority: None,
                    },
                ],
                metadata_json: None,
            },
            now,
        )
        .await
        .unwrap();

    // Pause prevents claiming
    let paused = loom.backend().pause_run(&run.id, now).await.unwrap();
    assert_eq!(paused.control_status, RunControlStatus::Paused);
    let none = loom
        .backend()
        .claim(ClaimRequest {
            queue: "crawl".to_string(),
            worker_id: "w1".to_string(),
            limit: 5,
            lease_duration_ms: 5_000,
            now,
        })
        .await
        .unwrap();
    assert!(none.is_empty());

    // Resume and process via registered handler
    loom.backend().resume_run(&run.id, now).await.unwrap();
    loom.register_job("crawl.batch", |_ctx, job| async move {
        if job.payload_json["ok"].as_bool().unwrap_or(false) {
            ExecutionResult::completed(Some(json!({"saved": true})))
        } else {
            ExecutionResult::failed("upstream 500")
        }
    })
    .unwrap();

    let processed = loom.run_once("crawl", 5).await.unwrap();
    assert_eq!(processed, 2);

    let after = loom.backend().get_run(&run.id).await.unwrap();
    assert_eq!(after.status, RunStatus::PartialFailed);
    assert_eq!(after.completed_items, 1);
    assert_eq!(after.failed_items, 1);

    // C11: rerun_failed clones only the 1 failed item
    let rerun = loom
        .backend()
        .rerun_failed(&run.id, Some("retry failures".to_string()), Utc::now())
        .await
        .unwrap();
    assert_eq!(rerun.total_items, 1);
    assert_eq!(rerun.parent_run_id.as_deref(), Some(run.id.as_str()));

    // C12: cancel marks pending items cancelled
    let cancelled = loom.backend().cancel_run(&rerun.id, Utc::now()).await.unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    assert_eq!(cancelled.cancelled_items, 1);
}

#[tokio::test]
async fn c13_c14_c16_schedules_and_redis_fallback_health() {
    let loom = JobLoom::memory();
    loom.register_schedule(ScheduleDef::every("library.scan", 1800), || async {
        Ok(Some("scanned 120 tracks".to_string()))
    })
    .await
    .unwrap();

    // C14: manual Run Now succeeds and records history
    let run = loom.trigger_schedule_now("library.scan").await.unwrap();
    assert_eq!(run.trigger_source, TriggerSource::Manual);
    assert_eq!(run.status, ScheduleRunStatus::Completed);
    assert_eq!(run.summary.as_deref(), Some("scanned 120 tracks"));

    // C14 re-entrancy guard: claiming while already running returns ScheduleAlreadyRunning
    let active = loom
        .backend()
        .claim_schedule_run("library.scan", TriggerSource::Manual, "i1", None, Utc::now())
        .await
        .unwrap();
    let dup = loom
        .backend()
        .claim_schedule_run("library.scan", TriggerSource::Manual, "i2", None, Utc::now())
        .await;
    assert!(matches!(dup, Err(JobLoomError::ScheduleAlreadyRunning(_))));
    loom.backend()
        .finish_schedule_run(
            "library.scan",
            &active.id,
            ScheduleRunStatus::Completed,
            None,
            None,
            Utc::now(),
        )
        .await
        .unwrap();

    // C16: fallback health reporting
    let fallback_loom = JobLoom::with_backend(
        "melo",
        Arc::new(MemoryBackend::as_redis_fallback("redis connection refused")),
    );
    let health = fallback_loom.health();
    assert_eq!(health.backend_mode, BackendMode::RedisMemoryFallback);
    assert!(health.degraded);
}
