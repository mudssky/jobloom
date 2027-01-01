//! Tokio time and the Memory authority advance together. No sleeps against
//! host wall time or fake storage acknowledgements.
use super::timed_loom;
use jobloom::*;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout};

fn cache() -> JobOptions {
    JobOptions {
        cache: CachePolicy {
            enabled: true,
            ttl_seconds: Some(60),
        },
        coalesce_cache: true,
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn hard_cutoff_cancels_handler_without_ack_or_cache_publication() {
    let app = timed_loom();
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.register_job_with_options("late", cache(), move |ctx, _| {
        tx.send(ctx.cancellation).unwrap();
        async {
            sleep(Duration::from_millis(95)).await;
            ExecutionResult::completed(Some(json!("late")))
        }
    })
    .unwrap();
    let job = app
        .enqueue("late", 0)
        .unwrap()
        .execution_timeout_ms(95)
        .cache_key("v1:x")
        .send()
        .await
        .unwrap()
        .job;
    let mut events = app.observe();
    assert_eq!(
        app.run_once("default", 1).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    assert!(rx.try_recv().unwrap().is_cancelled());
    let b = app.backend();
    let row = b.get_job(&job.id).await.unwrap();
    assert_eq!((row.status, row.result_json), (JobStatus::Running, None));
    assert_eq!(
        row.locked_until,
        Some(row.started_at.unwrap() + chrono::Duration::milliseconds(95))
    );
    assert!(
        b.cache_store()
            .unwrap()
            .cache_get("v1:x")
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        events.try_recv(),
        Ok(Observation::Error {
            code: "fencing_mismatch"
        })
    ));
    assert!(events.try_recv().is_err());
    assert_eq!(b.rescue_expired_leases().await.unwrap().len(), 1);
    assert!(b.rescue_expired_leases().await.unwrap().is_empty());
    assert_eq!(
        b.list_attempts(&job.id, Page::default()).await.unwrap()[0]
            .error_code
            .as_deref(),
        Some("execution_timeout")
    );
}

#[tokio::test(start_paused = true)]
async fn timed_out_fill_waiter_never_invokes_handler_or_publishes_result() {
    let app = timed_loom();
    let release = Arc::new(Notify::new());
    let hold = release.clone();
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.register_job_with_options("fetch", cache(), move |_, job| {
        tx.send(job.id).unwrap();
        let hold = hold.clone();
        async move {
            hold.notified().await;
            ExecutionResult::completed(Some(json!(42)))
        }
    })
    .unwrap();
    let first = app
        .enqueue("fetch", 1)
        .unwrap()
        .cache_key("fill:v1")
        .send()
        .await
        .unwrap()
        .job;
    let task = tokio::spawn({
        let app = app.clone();
        async move { app.run_once("default", 1).await }
    });
    assert_eq!(rx.recv().await.unwrap(), first.id);
    let waiter = app
        .enqueue("fetch", 2)
        .unwrap()
        .cache_key("fill:v1")
        .execution_timeout_ms(15)
        .send()
        .await
        .unwrap()
        .job;
    assert_eq!(
        app.run_once("default", 1).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    assert!(rx.try_recv().is_err());
    assert_eq!(
        app.backend().rescue_expired_leases().await.unwrap(),
        [waiter.id]
    );
    assert!(
        app.backend()
            .cache_store()
            .unwrap()
            .cache_get("fill:v1")
            .await
            .unwrap()
            .is_none()
    );
    release.notify_one();
    assert_eq!(task.await.unwrap().unwrap(), 1);
    assert_eq!(
        app.backend()
            .cache_store()
            .unwrap()
            .cache_get("fill:v1")
            .await
            .unwrap(),
        Some(json!(42))
    );
}

async fn supervisor(app: JobLoom, options: RuntimeOptions, stop: CancellationToken) {
    app.start_with(options, stop).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn expiry_runs_without_handlers_but_offline_deletion_is_opt_in_and_fenced() {
    let app = timed_loom();
    let b = app.backend();
    let locks = b.leader_lock().unwrap();
    let scheduler = locks
        .try_acquire("scheduler", "separate", 5000)
        .await
        .unwrap()
        .unwrap();
    let now = b.now().await.unwrap();
    let pending = app
        .enqueue("missing", ())
        .unwrap()
        .expires_at(now + chrono::Duration::milliseconds(11))
        .send()
        .await
        .unwrap()
        .job;
    app.pause_queue("default").await.unwrap();
    for id in ["a", "b", "c"] {
        b.upsert_worker(WorkerUpsertRequest {
            ttl_ms: 3,
            ..WorkerUpsertRequest::new(id)
        })
        .await
        .unwrap();
    }
    let mut options = RuntimeOptions {
        concurrency: 0,
        rescue_interval: Duration::from_millis(10),
        ..Default::default()
    };
    assert!(options.maintenance.is_none());
    let stop = CancellationToken::new();
    let baseline = tokio::spawn(supervisor(app.clone(), options.clone(), stop.clone()));
    sleep(Duration::from_millis(30)).await;
    assert_eq!(
        b.get_job(&pending.id)
            .await
            .unwrap()
            .last_error_code
            .as_deref(),
        Some("job_expired")
    );
    assert_eq!(app.list_workers(Default::default()).await.unwrap().len(), 3);
    stop.cancel();
    baseline.await.unwrap();

    let policy = RetentionPolicy {
        workers_ms: 1,
        limit: 1,
        ..Default::default()
    };
    options.maintenance = Some(MaintenanceOptions {
        interval: Duration::from_millis(50),
        policy,
    });
    let stop = CancellationToken::new();
    let first = tokio::spawn(supervisor(app.clone(), options.clone(), stop.clone()));
    let peer = JobLoom::with_backend("peer", b.clone());
    let second = tokio::spawn(supervisor(peer, options, stop.clone()));
    sleep(Duration::from_millis(15)).await;
    // Two hosts, one lease, one bounded pass, no immediate backlog drain.
    assert_eq!(app.list_workers(Default::default()).await.unwrap().len(), 2);
    assert!(
        locks
            .try_acquire("maintenance", "third", 5000)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        b.retention_store()
            .unwrap()
            .cleanup(policy)
            .await
            .unwrap_err()
            .code(),
        "fencing_mismatch"
    );
    sleep(Duration::from_millis(50)).await;
    assert_eq!(app.list_workers(Default::default()).await.unwrap().len(), 1);
    stop.cancel();
    first.await.unwrap();
    second.await.unwrap();
    assert!(locks.renew(&scheduler, 5000).await.unwrap().is_some());
    assert!(
        locks
            .try_acquire("maintenance", "third", 5000)
            .await
            .unwrap()
            .is_some()
    );
    sleep(Duration::from_millis(300)).await;
    assert_eq!(app.list_workers(Default::default()).await.unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn dropping_runtime_aborts_maintenance_and_does_not_release_another_term() {
    let app = timed_loom();
    let options = RuntimeOptions {
        concurrency: 0,
        maintenance: Some(MaintenanceOptions {
            interval: Duration::from_millis(20),
            policy: RetentionPolicy {
                workers_ms: 1,
                ..Default::default()
            },
        }),
        ..Default::default()
    };
    let task = tokio::spawn(supervisor(app.clone(), options, CancellationToken::new()));
    sleep(Duration::from_millis(10)).await;
    let locks = app.backend().leader_lock().unwrap();
    assert!(
        locks
            .try_acquire("maintenance", "other", 10)
            .await
            .unwrap()
            .is_none()
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    app.backend()
        .upsert_worker(WorkerUpsertRequest {
            ttl_ms: 5,
            ..WorkerUpsertRequest::new("expired")
        })
        .await
        .unwrap();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(app.list_workers(Default::default()).await.unwrap().len(), 1);
    assert!(
        locks
            .try_acquire("maintenance", "other", 1000)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test(start_paused = true)]
async fn cancelling_replay_stops_before_the_next_rate_slot() {
    let app = timed_loom();
    let b = app.backend();
    let mut targets = Vec::new();
    for _ in 0..2 {
        let job = app.enqueue("fetch", ()).unwrap().send().await.unwrap().job;
        let owner = b
            .claim(ClaimRequest::new("a"))
            .await
            .unwrap()
            .pop()
            .unwrap();
        b.fail_or_retry(&owner.lease(), None, "failed".into(), None)
            .await
            .unwrap();
        targets.push(ReplayTarget {
            id: job.id,
            fencing_token: owner.job.fencing_token,
        });
    }
    let ids: Vec<_> = targets.iter().map(|t| t.id.clone()).collect();
    assert!(
        timeout(Duration::from_millis(50), app.replay_dead_jobs(targets, 1))
            .await
            .is_err()
    );
    sleep(Duration::from_secs(2)).await;
    assert_eq!(b.get_job(&ids[0]).await.unwrap().status, JobStatus::Pending);
    assert_eq!(b.get_job(&ids[1]).await.unwrap().status, JobStatus::Dead);
}
