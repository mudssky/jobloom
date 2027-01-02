use chrono::{DateTime, Utc};
use jobloom::{
    CachePolicy, CancellationToken, ClaimRequest, ExecutionResult, JobLoom, JobLoomError,
    JobOptions, MemoryBackend, Observation, RuntimeOptions, ScheduleClaim, ScheduleDef,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;
use tokio::time::timeout;

#[cfg(feature = "http-service")]
#[path = "monitor/http.rs"]
mod http_tests;
#[cfg(feature = "webhook")]
#[path = "monitor/webhook.rs"]
mod webhook_tests;

#[cfg(any(feature = "http-service", feature = "webhook"))]
fn sample(name: &str, data: &[u8]) {
    assert!(!String::from_utf8_lossy(data).contains("PRIVATE"));
    if let Some(dir) = std::env::var_os("JOBLOOM_MONITOR_EVIDENCE") {
        use std::io::Write;
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::File::create_new(dir.join(name))
            .unwrap()
            .write_all(data)
            .unwrap();
    }
}

fn clocked() -> (JobLoom, Arc<AtomicI64>) {
    let time = Arc::new(AtomicI64::new(0));
    let t = time.clone();
    let backend = MemoryBackend::with_clock(move || {
        DateTime::<Utc>::from_timestamp_millis(1_767_225_600_000 + t.load(Ordering::Relaxed))
            .unwrap()
    });
    (JobLoom::with_backend("PRIVATE", Arc::new(backend)), time)
}

#[tokio::test]
async fn per_attempt_histograms_include_retry_and_cache_hits_without_labels() {
    let (loom, time) = clocked();
    let monitor = loom.monitor();
    let initial = monitor.metrics().await.unwrap();
    assert_eq!(
        initial.lines().filter(|l| l.starts_with("# TYPE ")).count(),
        9
    );
    assert!(initial.contains("jobloom_queue_wait_seconds_count 0\n"));
    assert!(initial.contains("jobloom_job_duration_seconds_count 0\n"));
    let t = time.clone();
    let policy = JobOptions {
        cache: CachePolicy {
            enabled: true,
            ttl_seconds: Some(60),
        },
        ..Default::default()
    };
    loom.register_job_with_options("PRIVATE", policy, move |_, j| {
        t.fetch_add(3000, Ordering::Relaxed);
        async move {
            assert_eq!(j.trace_parent.as_deref(), Some("PRIVATE-trace"));
            if j.attempts == 1 {
                ExecutionResult::retry("PRIVATE retry", Some(1000))
            } else {
                ExecutionResult::completed(Some(json!("PRIVATE result")))
            }
        }
    })
    .unwrap();
    let enqueue = || {
        loom.enqueue("PRIVATE", json!({"PRIVATE":1}))
            .unwrap()
            .queue("PRIVATE-queue")
            .trace_parent("PRIVATE-trace")
            .cache_key("PRIVATE-cache")
    };
    let now = loom.backend().now().await.unwrap();
    for (id, secs) in [("PRIVATE-early", 1), ("PRIVATE-late", 4)] {
        loom.backend()
            .upsert_schedule(
                ScheduleDef::every(id, 60),
                Some(now + chrono::Duration::seconds(secs)),
            )
            .await
            .unwrap();
    }
    loom.backend()
        .pause_schedule("PRIVATE-early")
        .await
        .unwrap();
    enqueue().send().await.unwrap();
    enqueue()
        .run_at(now + chrono::Duration::hours(1))
        .send()
        .await
        .unwrap();
    time.store(2000, Ordering::Relaxed);
    loom.run_once("PRIVATE-queue", 1).await.unwrap();
    assert!(
        monitor
            .metrics()
            .await
            .unwrap()
            .contains("jobloom_queue_depth 2\n")
    );
    time.store(11000, Ordering::Relaxed);
    loom.run_once("PRIVATE-queue", 1).await.unwrap();
    enqueue().send().await.unwrap();
    let mut events = loom.observe();
    loom.run_once("PRIVATE-queue", 1).await.unwrap();
    assert!(matches!(
        events.recv().await.unwrap(),
        Observation::Settled {
            cache_hit: true,
            ..
        }
    ));
    let metrics = loom.clone().monitor().metrics().await.unwrap();
    // 2s before Attempt 1; (11-6)s before Attempt 2; immediate cache hit.
    for expected in [
        "jobloom_queue_wait_seconds_sum 7",
        "jobloom_queue_wait_seconds_count 3",
        "jobloom_queue_wait_seconds_bucket{le=\"1\"} 1",
        "jobloom_queue_wait_seconds_bucket{le=\"10\"} 3",
        "jobloom_job_duration_seconds_count 3",
        "jobloom_job_duration_seconds_sum 6",
        "jobloom_queue_depth 1",
        "jobloom_schedule_lag_seconds 10",
    ] {
        assert!(metrics.lines().any(|l| l == expected), "missing {expected}");
    }
    assert!(!metrics.contains("PRIVATE"));
    assert!(!metrics.contains("job_id"));
    assert!(
        metrics
            .lines()
            .all(|line| !line.contains('{') || line.contains("{le="))
    );
    assert_eq!(monitor.metrics().await.unwrap(), metrics);
    assert_eq!(
        JobLoom::memory().monitor().metrics().await.unwrap(),
        initial
    );
}

#[tokio::test]
async fn ownership_loss_does_not_record_a_successful_settlement() {
    let loom = JobLoom::memory();
    let monitor = loom.monitor();
    let backend = loom.backend().clone();
    loom.register_job("fetch", move |_, j| {
        let backend = backend.clone();
        async move {
            backend.cancel_job(&j.id).await.unwrap();
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    loom.enqueue("fetch", ()).unwrap().send().await.unwrap();
    let mut events = loom.observe();
    assert_eq!(
        loom.run_once("default", 1).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    assert!(matches!(
        events.recv().await.unwrap(),
        Observation::Error {
            code: "fencing_mismatch"
        }
    ));
    let metrics = monitor.metrics().await.unwrap();
    assert!(metrics.contains("jobloom_queue_wait_seconds_count 1\n"));
    assert!(metrics.contains("jobloom_job_duration_seconds_count 0\n"));
    assert!(metrics.contains("jobloom_fencing_mismatch_total 1\n"));
}

async fn rescue_pair(loom: &JobLoom, time: &AtomicI64) {
    loom.enqueue("PRIVATE", ()).unwrap().send().await.unwrap();
    loom.backend()
        .claim(ClaimRequest::new("PRIVATE"))
        .await
        .unwrap();
    loom.backend()
        .upsert_schedule(ScheduleDef::every("PRIVATE", 60), None)
        .await
        .unwrap();
    loom.backend()
        .claim_schedule_run(ScheduleClaim::manual("PRIVATE", "w"))
        .await
        .unwrap();
    time.fetch_add(60000, Ordering::Relaxed);
    let stop = CancellationToken::new();
    let mut events = loom.observe();
    let task = tokio::spawn({
        let (loom, stop) = (loom.clone(), stop.clone());
        async move {
            loom.start_with(
                RuntimeOptions {
                    concurrency: 0,
                    ..Default::default()
                },
                stop,
            )
            .await
        }
    });
    assert_eq!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap(),
        Observation::Rescued {
            jobs: 1,
            schedules: 1
        }
    );
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn reconciliation_counts_both_classes_and_degradation_uses_only_health_flag() {
    let (loom, time) = clocked();
    let monitor = loom.monitor();
    rescue_pair(&loom, &time).await;
    let metrics = monitor.metrics().await.unwrap();
    assert!(metrics.contains("jobloom_lease_rescued_total 2\n"));
    assert!(metrics.contains("jobloom_queue_wait_seconds_count 0\n")); // direct store claim
    let app = JobLoom::with_backend(
        "PRIVATE",
        Arc::new(MemoryBackend::as_redis_fallback("PRIVATE")),
    );
    let metrics = app.monitor().metrics().await.unwrap();
    assert!(metrics.contains("jobloom_backend_degraded 1\n"));
    assert!(!metrics.contains("PRIVATE"));
}

#[tokio::test]
async fn private_filter_never_falls_back_or_mutates_the_job() {
    let loom = JobLoom::memory();
    let monitor = loom.monitor();
    let job = loom
        .enqueue("x", json!({"PRIVATE":1}))
        .unwrap()
        .send()
        .await
        .unwrap()
        .job;
    assert_eq!(monitor.private_payload(&job), None);
    let filter = monitor.clone().with_payload_redactor(|mut payload| {
        payload["PRIVATE"] = json!(2);
        Ok(Some(json!(payload["PRIVATE"])))
    });
    assert_eq!(filter.private_payload(&job), Some(json!(2)));
    assert_eq!(job.payload_json["PRIVATE"], 1);
    let failed = monitor
        .clone()
        .with_payload_redactor(|_| Err(JobLoomError::Internal("PRIVATE".into())));
    assert_eq!(failed.private_payload(&job), None);
    let panicked = monitor.with_payload_redactor(|_| panic!("filter failure"));
    assert_eq!(panicked.private_payload(&job), None);
}
