//! Requires an isolated Redis server. The proxy affects only test-owned traffic.
#![cfg(feature = "redis")]
#[path = "redis/proxy.rs"]
mod proxy;

use chrono::Duration as Delta;
use jobloom::backend::redis::RedisBackend;
use jobloom::*;
use proxy::Proxy;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

fn config() -> RedisConfig {
    RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("set JOBLOOM_TEST_REDIS_URL"),
        key_prefix: format!("jobloom-fault-{}", Uuid::new_v4().simple()),
        ..Default::default()
    }
}

fn job(priority: Priority) -> EnqueueRequest {
    EnqueueRequest {
        priority,
        disposable: true,
        ..EnqueueRequest::new("fetch", json!({"item":"sample"}))
    }
}

async fn claimed(backend: &RedisBackend) -> ClaimedJob {
    backend
        .claim(ClaimRequest::new("worker"))
        .await
        .unwrap()
        .pop()
        .expect("expected eligible Job")
}

async fn connected(backend: &RedisBackend, expected: bool) {
    timeout(Duration::from_secs(10), async {
        while backend.now().await.is_ok() != expected {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("probe did not observe network transition");
}

fn unavailable<T>(result: Result<T>) {
    assert_eq!(result.err().map(|e| e.code()), Some("backend_unavailable"));
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c16_redis_fallback_to_memory() {
    let mut cfg = config();
    let proxy = Proxy::new(&cfg.url, false).await;
    cfg.url = proxy.url();
    unavailable(RedisBackend::connect(cfg.clone()).await);
    cfg.fallback = FallbackPolicy::FallbackMemory;
    let local = Arc::new(RedisBackend::connect(cfg).await.unwrap());
    let loom = JobLoom::with_backend("suite", local.clone());
    let health = loom.health();
    assert_eq!(health.backend_mode, BackendMode::RedisMemoryFallback);
    assert!(health.degraded);
    #[cfg(feature = "http-service")]
    {
        use http_body_util::{BodyExt, Empty};
        let req = http::Request::get("/api/v1/health")
            .body(Empty::<bytes::Bytes>::new())
            .unwrap();
        let res = jobloom::ops::OpsService::new(loom.clone())
            .handle(req)
            .await;
        assert_eq!(res.status(), 200);
        let response: serde_json::Value =
            serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(response["backend_mode"], "redis_memory_fallback");
        assert_eq!(response["degraded"], true);
        assert!(!response.to_string().contains("://"));
    }
    assert_eq!(health.degraded_reason.as_deref(), Some("Redis unavailable"));
    unavailable(local.enqueue(EnqueueRequest::new("fetch", json!({}))).await);
    unavailable(
        local
            .enqueue(EnqueueRequest {
                submission_id: Some("receipt".into()),
                ..job(Priority::HIGH)
            })
            .await,
    );
    unavailable(local.enqueue_batch(vec![job(Priority::HIGH)]).await);
    unavailable(
        local
            .submit_run(SubmitRunRequest::new(
                "fetch",
                vec![SubmitRunItem::new(json!({}))],
            ))
            .await,
    );
    unavailable(local.try_acquire("scheduler", "a", 200).await);
    unavailable(
        local
            .claim_schedule_run(ScheduleClaim::manual("s", "a"))
            .await,
    );
    unavailable(local.cache_get("cache").await);
    unavailable(local.get_job("remote").await);
    let j = local.enqueue(job(Priority::NORMAL)).await.unwrap().job;
    let item = claimed(&local).await;
    assert_eq!(item.job.id, j.id);
    assert!(local.job_cache(&item.lease()).is_none());
    assert!(local.job_now(&item.lease()).await.is_ok());
    local.complete(&item.lease(), None).await.unwrap();
    assert_eq!(local.local_backlog(), 0);
    assert!(loom.health().degraded);
    assert_eq!(
        local.get_job(&j.id).await.unwrap().status,
        JobStatus::Completed
    );
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c24_stale_leader_after_disconnect() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let a = RedisBackend::connect(RedisConfig {
        url: link.url(),
        ..cfg.clone()
    })
    .await
    .unwrap();
    let b = RedisBackend::connect(cfg).await.unwrap();
    let mut def = ScheduleDef::every("s", 60);
    def.mode = ScheduleMode::Leader;
    let due = a.now().await.unwrap();
    let schedule = a.upsert_schedule(def, Some(due)).await.unwrap();
    let old = a.try_acquire("scheduler", "a", 500).await.unwrap().unwrap();
    assert!(
        b.try_acquire("scheduler", "b", 1000)
            .await
            .unwrap()
            .is_none()
    );
    link.online(false);
    connected(&a, false).await;
    unavailable(a.renew(&old, 500).await);
    let current = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(term) = b.try_acquire("scheduler", "b", 15000).await.unwrap() {
                break term;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(current.generation > old.generation);
    link.online(true);
    connected(&a, true).await;
    assert!(a.renew(&old, 1000).await.unwrap().is_none());
    assert!(!a.release(&old).await.unwrap());
    let next = due + Delta::minutes(1);
    let mut stale = ScheduleClaim::automatic(&schedule, "a", next);
    stale.generation = Some(old.generation);
    assert_eq!(
        a.claim_schedule_run(stale).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    let mut live = ScheduleClaim::automatic(&schedule, "b", next);
    live.generation = Some(current.generation);
    let active = b.claim_schedule_run(live).await.unwrap();
    assert_eq!(active.scheduled_for, Some(due));
    assert_eq!(active.instance_id, "b");
    assert_eq!(
        a.list_schedule_runs("s", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(b.release(&current).await.unwrap());
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn lost_guarded_registration_reply_stays_unknown_until_reconciled() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let db = Arc::new(
        RedisBackend::connect(RedisConfig {
            url: link.url(),
            ..cfg.clone()
        })
        .await
        .unwrap(),
    );
    let app = JobLoom::with_backend("owner", db.clone());
    app.register_schedule(ScheduleDef::every("future", 3600), || async { Ok(None) })
        .await
        .unwrap();
    link.drop_next_write_reply();
    let error = app
        .register_schedule_with_revision(ScheduleDef::every("future", 7200), 1, || async {
            panic!("unconfirmed handler was published")
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), "outcome_unknown");
    let peer = RedisBackend::connect(cfg).await.unwrap();
    assert_eq!(peer.get_schedule("future").await.unwrap().revision, 2);
    connected(&db, true).await;
    let stale = app.trigger_schedule_now("future").await.unwrap_err();
    assert_eq!(stale.code(), "invalid_state_transition");
    assert!(stale.to_string().contains("bound=1, observed=2"));
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c25_redis_lost_admission_reply() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let a = RedisBackend::connect(RedisConfig {
        url: link.url(),
        fallback: FallbackPolicy::FallbackMemory,
        ..cfg.clone()
    })
    .await
    .unwrap();
    let b = RedisBackend::connect(cfg).await.unwrap();
    let req = EnqueueRequest {
        submission_id: Some("stable-receipt".into()),
        ..job(Priority::URGENT)
    };
    link.drop_next_write_reply();
    let error = a.enqueue(req.clone()).await.unwrap_err();
    assert_eq!(error.code(), "outcome_unknown");
    assert_eq!(link.admission_count(), 1);
    assert_eq!(a.local_backlog(), 0);
    let first = claimed(&b).await;
    b.complete(&first.lease(), None).await.unwrap();
    connected(&a, true).await;
    // Recovery must not have silently replayed this command on either backend.
    assert_eq!(link.admission_count(), 1);
    assert_eq!(a.list_jobs(JobFilter::default()).await.unwrap().len(), 1);
    let receipt = a.enqueue(req).await.unwrap();
    assert!(receipt.deduplicated);
    assert_eq!(receipt.job.id, first.job.id);
    assert_eq!(
        (receipt.job.status, receipt.job.attempts),
        (JobStatus::Completed, 1)
    );
    assert_eq!(
        b.list_attempts(&receipt.job.id, Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(link.admission_count(), 2);
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn lost_chunk_and_cleanup_acknowledgements_do_not_replay_or_cross_authorities() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, false).await;
    let remote = RedisBackend::connect(cfg.clone()).await.unwrap();
    let backend = Arc::new(
        RedisBackend::connect(RedisConfig {
            url: link.url(),
            fallback: FallbackPolicy::FallbackMemory,
            ..cfg
        })
        .await
        .unwrap(),
    );
    let policy = RetentionPolicy {
        jobs_ms: 1,
        limit: 1,
        ..Default::default()
    };
    let local = backend.enqueue(job(Priority::NORMAL)).await.unwrap().job;
    backend.cancel_job(&local.id).await.unwrap();
    sleep(Duration::from_millis(10)).await;
    unavailable(backend.cleanup(policy).await);
    assert!(backend.get_job(&local.id).await.is_ok());
    link.online(true);
    connected(&backend, true).await;

    let loom = JobLoom::with_backend("m5", backend.clone());
    let mut source = (0..6).map(|_| job(Priority::NORMAL));
    let mut chunks = loom.enqueue_chunks(2, async || Ok(source.next())).unwrap();
    assert_eq!(chunks.next().await.unwrap().unwrap().len(), 2);
    link.drop_next_write_reply();
    assert_eq!(
        chunks.next().await.unwrap().unwrap_err().code(),
        "outcome_unknown"
    );
    assert!(chunks.next().await.is_none());
    assert_eq!(source.len(), 2);
    connected(&backend, true).await;
    let jobs = remote.list_jobs(JobFilter::default()).await.unwrap();
    assert_eq!(jobs.len(), 4);
    for j in jobs {
        remote.cancel_job(&j.id).await.unwrap();
    }
    sleep(Duration::from_millis(10)).await;
    link.drop_next_write_reply();
    assert_eq!(
        backend.cleanup(policy).await.unwrap_err().code(),
        "outcome_unknown"
    );
    connected(&backend, true).await;
    assert_eq!(
        remote.list_jobs(JobFilter::default()).await.unwrap().len(),
        3
    );
    assert_eq!(
        backend.get_job(&local.id).await.unwrap().status,
        JobStatus::Cancelled
    );
    assert_eq!(backend.local_backlog(), 0);
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c26_redis_cutback_drain() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, false).await;
    let a = RedisBackend::connect(RedisConfig {
        url: link.url(),
        fallback: FallbackPolicy::FallbackMemory,
        ..cfg.clone()
    })
    .await
    .unwrap();
    let b = RedisBackend::connect(cfg).await.unwrap();
    let retry = a.enqueue(job(Priority::URGENT)).await.unwrap().job;
    let live = a.enqueue(job(Priority::HIGH)).await.unwrap().job;
    let waiting = a.enqueue(job(Priority::NORMAL)).await.unwrap().job;
    let due = chrono::Utc::now() + Delta::milliseconds(2400);
    let delayed = a
        .enqueue(EnqueueRequest {
            run_at: Some(due),
            ..job(Priority::NORMAL)
        })
        .await
        .unwrap()
        .job;
    let one = claimed(&a).await;
    assert_eq!(one.job.id, retry.id);
    a.fail_or_retry(
        &one.lease(),
        None,
        "retry".into(),
        Some(due - Delta::milliseconds(400)),
    )
    .await
    .unwrap();
    let two = claimed(&a).await;
    assert_eq!(two.job.id, live.id);
    assert_eq!(a.local_backlog(), 4);

    link.online(true);
    connected(&a, true).await;
    assert_eq!(a.mode(), BackendMode::RedisMemoryFallback);
    assert_eq!(
        a.degraded_reason().as_deref(),
        Some("draining local fallback jobs")
    );
    let fresh = a.enqueue(job(Priority::URGENT)).await.unwrap().job;
    let remote = claimed(&b).await;
    assert_eq!(remote.job.id, fresh.id);
    assert!(
        b.claim(ClaimRequest::new("other"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(a.local_backlog(), 4);
    a.heartbeat(&two.lease(), 30000, Some("local".into()))
        .await
        .unwrap();
    a.complete(&two.lease(), None).await.unwrap();
    let queued = claimed(&a).await;
    assert_eq!(queued.job.id, waiting.id);
    a.complete(&queued.lease(), None).await.unwrap();

    // Lose and recover the link again while delayed and retry jobs remain.
    link.online(false);
    connected(&a, false).await;
    unavailable(a.complete(&remote.lease(), None).await);
    unavailable(a.get_job(&fresh.id).await);
    assert!(a.get_job(&delayed.id).await.is_ok());
    assert_eq!(a.local_backlog(), 2);
    link.online(true);
    connected(&a, true).await;
    assert_eq!(a.mode(), BackendMode::RedisMemoryFallback);
    assert_eq!(
        b.get_job(&fresh.id).await.unwrap().status,
        JobStatus::Running
    );
    b.complete(&remote.lease(), None).await.unwrap();
    for expected in [retry, delayed] {
        let next = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(j) = a.claim(ClaimRequest::new("worker")).await.unwrap().pop() {
                    break j;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("local work was stranded");
        assert_eq!(next.job.id, expected.id);
        a.complete(&next.lease(), None).await.unwrap();
    }
    assert_eq!(a.local_backlog(), 0);
    assert_eq!(a.mode(), BackendMode::Redis);
    assert_eq!(a.degraded_reason(), None);
    assert_eq!(a.queue_stats().await.unwrap()[0].completed, 5);
    assert_eq!(b.queue_stats().await.unwrap()[0].completed, 1);
    assert_eq!(
        a.list_attempts(&live.id, Page::default()).await.unwrap()[0]
            .phase
            .as_deref(),
        Some("local")
    );

    // Retained local history must still be pageable with remote rows.
    let mut filter = JobFilter {
        page: Page {
            limit: 2,
            before: None,
        },
        ..Default::default()
    };
    let mut seen = std::collections::HashSet::new();
    loop {
        let page = a.list_jobs(filter.clone()).await.unwrap();
        let Some(last) = page.last() else {
            break;
        };
        filter.page.before = Some(Cursor {
            before_ms: last.created_at.timestamp_millis(),
            before_id: last.id.clone(),
        });
        for job in page {
            assert!(seen.insert(job.id));
        }
    }
    assert_eq!(seen.len(), 5);
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn fallback_runtime_retry_cache_and_terminal_history_remain_local() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, false).await;
    let local = Arc::new(
        RedisBackend::connect(RedisConfig {
            url: link.url(),
            fallback: FallbackPolicy::FallbackMemory,
            ..cfg.clone()
        })
        .await
        .unwrap(),
    );
    let loom = JobLoom::with_backend("suite", local.clone());
    let options = JobOptions {
        coalesce_cache: true,
        cache: CachePolicy {
            enabled: true,
            ttl_seconds: Some(1),
        },
        ..Default::default()
    };
    loom.register_job_with_options("fetch", options, |_, j| async move {
        if j.attempts == 1 {
            ExecutionResult::retry("busy", Some(0))
        } else {
            ExecutionResult::failed("failed")
        }
    })
    .unwrap();
    let input = || {
        loom.enqueue("fetch", 1)
            .unwrap()
            .disposable(true)
            .dedup_key("one")
            .cache_key("v1:item")
    };
    let j = input().send().await.unwrap();
    assert_eq!(input().send().await.unwrap().job.id, j.job.id);
    assert_eq!(local.local_backlog(), 1);
    assert_eq!(loom.run_once("default", 2).await.unwrap(), 2);
    assert_eq!(local.local_backlog(), 0);
    assert_eq!(
        local.get_job(&j.job.id).await.unwrap().status,
        JobStatus::Dead
    );
    link.online(true);
    connected(&local, true).await;
    assert_eq!(local.mode(), BackendMode::Redis);
    local.retry_dead_job(&j.job.id).await.unwrap();
    assert_eq!(local.mode(), BackendMode::RedisMemoryFallback);
    let retried = local
        .claim(ClaimRequest {
            lease_duration_ms: 10,
            ..ClaimRequest::new("b")
        })
        .await
        .unwrap()
        .remove(0);
    assert_eq!(retried.job.id, j.job.id);
    sleep(Duration::from_millis(30)).await;
    let rescued = local.rescue_expired_leases().await.unwrap();
    assert_eq!(rescued, std::slice::from_ref(&j.job.id));
    assert_eq!(local.local_backlog(), 1);
    local.cancel_job(&j.job.id).await.unwrap();
    assert_eq!(local.local_backlog(), 0);
    assert_eq!(local.mode(), BackendMode::Redis);
    let independent = RedisBackend::connect(cfg).await.unwrap();
    assert!(
        independent
            .list_jobs(JobFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(independent.cache_get("v1:item").await.unwrap(), None);
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn unknown_redis_layout_rejects_even_opt_in_fallback() {
    let mut cfg = config();
    cfg.fallback = FallbackPolicy::FallbackMemory;
    let client = redis::Client::open(cfg.url.as_str()).expect("valid test URL");
    let mut connection = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "test Redis unavailable")
        .unwrap();
    // A single, test-owned namespace marker. No changes to global settings.
    let key = format!("{}:v1/version", cfg.key_prefix);
    redis::cmd("SET")
        .arg(key)
        .arg("future")
        .arg("NX")
        .arg("EX")
        .arg(30)
        .query_async::<()>(&mut connection)
        .await
        .map_err(|_| "test marker rejected")
        .unwrap();
    let err = RedisBackend::connect(cfg).await.err().unwrap();
    assert_eq!(err.code(), "invalid_state_transition");
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn schedule_history_cap_does_not_trim_an_active_execution() {
    let mut cfg = config();
    cfg.history_limit = 1;
    let redis = RedisBackend::connect(cfg).await.unwrap();
    let mut def = ScheduleDef::every("task", 60);
    def.allow_concurrent = true;
    redis.upsert_schedule(def, None).await.unwrap();
    let live = redis
        .claim_schedule_run(ScheduleClaim::manual("task", "a"))
        .await
        .unwrap();
    for _ in 0..3 {
        let run = redis
            .claim_schedule_run(ScheduleClaim::manual("task", "b"))
            .await
            .unwrap();
        redis
            .finish_schedule_run(&run.lease(), ScheduleRunStatus::Completed, None, None)
            .await
            .unwrap();
    }
    let runs = redis
        .list_schedule_runs("task", Page::default())
        .await
        .unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().any(|run| run.id == live.id));
    redis
        .heartbeat_schedule_run(&live.lease(), 30000)
        .await
        .unwrap();
    redis
        .finish_schedule_run(&live.lease(), ScheduleRunStatus::Completed, None, None)
        .await
        .unwrap();
    assert_eq!(
        redis
            .list_schedule_runs("task", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn bounded_promotion_does_not_skip_the_last_urgent_row() {
    let redis = RedisBackend::connect(config()).await.unwrap();
    let due = redis.now().await.unwrap() + Delta::milliseconds(500);
    let mut requests = vec![
        EnqueueRequest {
            run_at: Some(due),
            ..job(Priority::NORMAL)
        };
        512
    ];
    requests.push(EnqueueRequest {
        run_at: Some(due + Delta::milliseconds(1)),
        ..job(Priority::URGENT)
    });
    let admitted = redis.enqueue_batch(requests).await.unwrap();
    sleep(Duration::from_millis(510)).await;
    let urgent = claimed(&redis).await;
    assert_eq!(urgent.job.id, admitted.last().unwrap().id);
    assert_eq!(urgent.job.priority, Priority::URGENT);
    assert_eq!(redis.queue_stats().await.unwrap()[0].pending, 512);
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c26_remote_scheduling_resumes_before_a_delayed_local_job_drains() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let a = Arc::new(
        RedisBackend::connect(RedisConfig {
            url: link.url(),
            fallback: FallbackPolicy::FallbackMemory,
            ..cfg.clone()
        })
        .await
        .unwrap(),
    );
    let b = RedisBackend::connect(cfg).await.unwrap();
    let app = JobLoom::with_backend("drain", a.clone());
    let def = ScheduleDef::every("refresh", 3600);
    let due = b.now().await.unwrap();
    b.upsert_schedule(def.clone(), Some(due)).await.unwrap();
    app.register_schedule(def, || async { Ok(None) })
        .await
        .unwrap();
    link.online(false);
    connected(&a, false).await;
    assert!(!a.schedule_available());
    unavailable(app.trigger_schedule_now("refresh").await);
    let local = a
        .enqueue(EnqueueRequest {
            run_at: Some(due + Delta::hours(24)),
            ..job(Priority::NORMAL)
        })
        .await
        .unwrap()
        .job;
    let mut claim = ScheduleClaim::manual("refresh", "crashed");
    claim.lease_duration_ms = 100;
    let stale = b.claim_schedule_run(claim).await.unwrap();
    link.online(true);
    connected(&a, true).await;
    assert!(a.schedule_available() && app.health().degraded);
    let stop = CancellationToken::new();
    let token = stop.clone();
    let background = app.clone();
    let task = tokio::spawn(async move {
        background
            .start_with(
                RuntimeOptions {
                    concurrency: 0,
                    scheduler_interval: Duration::from_millis(25),
                    rescue_interval: Duration::from_millis(25),
                    ..Default::default()
                },
                token,
            )
            .await
    });
    timeout(Duration::from_secs(5), async {
        loop {
            let rows = b
                .list_schedule_runs("refresh", Page::default())
                .await
                .unwrap();
            if rows
                .iter()
                .any(|r| r.status == ScheduleRunStatus::Completed && r.scheduled_for == Some(due))
            {
                assert_eq!(rows.len(), 2);
                assert!(
                    rows.iter()
                        .any(|r| r.id == stale.id && r.status == ScheduleRunStatus::Failed)
                );
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Redis schedules waited for an unrelated delayed local job");
    stop.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(
        app.trigger_schedule_now("refresh").await.unwrap().status,
        ScheduleRunStatus::Completed
    );
    assert_eq!(
        b.list_schedule_runs("refresh", Page::default())
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(app.health().degraded && a.local_backlog() == 1);
    assert_eq!(b.get_job(&local.id).await.unwrap_err().code(), "not_found");
    a.cancel_job(&local.id).await.unwrap();
    assert!(!app.health().degraded);
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c55_redis_governance_disconnect() {
    let cfg = config();
    let proxy = Proxy::new(&cfg.url, true).await;
    let a = RedisBackend::connect(RedisConfig {
        url: proxy.url(),
        ..cfg.clone()
    })
    .await
    .unwrap();
    let b = RedisBackend::connect(cfg).await.unwrap();
    let pending = a
        .enqueue(EnqueueRequest {
            concurrency_key: Some("A".into()),
            ..job(Priority::HIGH)
        })
        .await
        .unwrap()
        .job;
    a.set_resource_limit(ResourceLimitRequest::new("A").max_concurrency(1))
        .await
        .unwrap();
    let earliest = b.now().await.unwrap() + Delta::seconds(5);
    proxy.drop_cooldown_reply(earliest.timestamp_millis());
    assert_eq!(
        a.cooldown_resource("A", 5000).await.unwrap_err().code(),
        "outcome_unknown"
    );
    proxy.online(false);
    connected(&a, false).await;
    let stored = b
        .get_resource_limit("A")
        .await
        .unwrap()
        .unwrap()
        .cooldown_until
        .unwrap();
    assert!(stored >= earliest);
    unavailable(a.pause_queue("default").await);
    unavailable(a.enqueue(job(Priority::LOW)).await);
    assert_eq!(a.local_backlog(), 0);
    assert!(b.claim(ClaimRequest::new("b")).await.unwrap().is_empty());
    proxy.online(true);
    connected(&a, true).await;
    assert_eq!(
        a.get_resource_limit("A")
            .await
            .unwrap()
            .unwrap()
            .cooldown_until,
        Some(stored)
    );
    assert_eq!(proxy.cooldown_replies(), 1);
    assert!(
        a.list_queue_pauses(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(a.list_jobs(Default::default()).await.unwrap().len(), 1);
    drop(a);
    drop(proxy);
    if let Ok(delay) = (stored - b.now().await.unwrap()).to_std() {
        sleep(delay).await;
    }
    let owner = claimed(&b).await;
    assert_eq!((owner.job.id, owner.job.attempts), (pending.id, 1));
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn disposable_fallback_cannot_admit_governed_work_even_before_send() {
    let cfg = config();
    let proxy = Proxy::new(&cfg.url, false).await;
    let local = RedisBackend::connect(RedisConfig {
        url: proxy.url(),
        fallback: FallbackPolicy::FallbackMemory,
        ..cfg
    })
    .await
    .unwrap();
    assert!(local.governance_store().is_none());
    for request in [
        EnqueueRequest {
            execution_timeout_ms: Some(10),
            ..job(Priority::NORMAL)
        },
        EnqueueRequest {
            expires_at: Some(
                chrono::DateTime::from_timestamp_millis(chrono::Utc::now().timestamp_millis())
                    .unwrap()
                    + Delta::minutes(1),
            ),
            ..job(Priority::NORMAL)
        },
    ] {
        assert_eq!(
            local.enqueue(request).await.unwrap_err().code(),
            "invalid_state_transition"
        );
    }
    assert_eq!(
        local.pause_queue("default").await.unwrap_err().code(),
        "invalid_state_transition"
    );
    assert_eq!(
        local.cooldown_resource("A", 100).await.unwrap_err().code(),
        "invalid_state_transition"
    );
    assert_eq!(local.local_backlog(), 0);
}

#[path = "support/lost_reply.rs"]
mod lost_reply;

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c87_step_lost_acknowledgement() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let writer = RedisBackend::connect(RedisConfig {
        url: link.url(),
        ..cfg.clone()
    })
    .await
    .unwrap();
    let peer = RedisBackend::connect(cfg.clone()).await.unwrap();
    lost_reply::check(
        lost_reply::Case::Step,
        &writer,
        Arc::new(peer),
        || link.drop_dispatch_reply(),
        || link.dispatch_counts(),
        async || connected(&writer, true).await,
    )
    .await;
    let fallback = RedisBackend::connect(RedisConfig {
        fallback: FallbackPolicy::FallbackMemory,
        ..cfg
    })
    .await
    .unwrap();
    let lease = JobLease {
        job_id: "j".into(),
        attempt_id: "a".into(),
        fencing_token: 1,
    };
    unavailable(fallback.list_job_steps("j").await);
    unavailable(
        fallback
            .step_store()
            .unwrap()
            .load_step(&lease, "x@v1")
            .await,
    );
    unavailable(
        fallback
            .step_store()
            .unwrap()
            .commit_step(&lease, "x@v1", "0", None)
            .await,
    );
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn managed_worker_reports_lost_completion_reply_during_drain() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let writer = Arc::new(
        RedisBackend::connect(RedisConfig {
            url: link.url(),
            ..cfg.clone()
        })
        .await
        .unwrap(),
    );
    let peer = RedisBackend::connect(cfg).await.unwrap();
    let app = JobLoom::with_backend("drain", writer.clone());
    let monitor = app.monitor();
    let mut events = app.observe();
    let stop = CancellationToken::new();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    let halt = stop.clone();
    app.register_job("fetch", move |_, _| {
        halt.cancel();
        let gate = gate.clone();
        async move {
            gate.notified().await;
            ExecutionResult::completed(Some(json!(42)))
        }
    })
    .unwrap();
    peer.submit_run(SubmitRunRequest::new(
        "fetch",
        vec![SubmitRunItem::new(json!({}))],
    ))
    .await
    .unwrap();
    let task = tokio::spawn(async move { app.start(stop).await });
    // Wait for the server's draining marker, not a delay or just the stop request.
    let draining = WorkerFilter {
        status: Some(WorkerStatus::Draining),
        ..Default::default()
    };
    timeout(Duration::from_secs(5), async {
        while peer
            .list_workers(draining.clone())
            .await
            .unwrap()
            .is_empty()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    link.drop_dispatch_reply();
    release.notify_one();
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        events.try_recv().unwrap(),
        Observation::Error {
            code: "outcome_unknown"
        }
    );
    assert!(events.is_empty());
    connected(&writer, true).await;
    assert_eq!(link.dispatch_counts(), (1, 1));
    let rows = peer.list_jobs(Default::default()).await.unwrap();
    assert_eq!(rows.len(), 1);
    let job = &rows[0];
    assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
    assert_eq!(job.result_json, Some(json!(42)));
    let metrics = monitor.metrics().await.unwrap();
    assert!(metrics.contains("jobloom_queue_wait_seconds_count 1\n"));
    assert!(metrics.contains("jobloom_job_duration_seconds_count 0\n"));
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c75_dispatch_and_finish_lost_reply() {
    let cfg = config();
    let link = Proxy::new(&cfg.url, true).await;
    let writer = RedisBackend::connect(RedisConfig {
        url: link.url(),
        ..cfg.clone()
    })
    .await
    .unwrap();
    let peer = RedisBackend::connect(cfg.clone()).await.unwrap();
    let peer = Arc::new(peer);
    lost_reply::check(
        lost_reply::Case::Dispatch,
        &writer,
        peer.clone(),
        || link.drop_dispatch_reply(),
        || link.dispatch_counts(),
        async || connected(&writer, true).await,
    )
    .await;
    assert_eq!(writer.local_backlog(), 0);
    link.online(false);
    connected(&writer, false).await;
    let fallback = Arc::new(
        RedisBackend::connect(RedisConfig {
            url: link.url(),
            fallback: FallbackPolicy::FallbackMemory,
            ..cfg.clone()
        })
        .await
        .unwrap(),
    );
    let app = JobLoom::with_backend("fallback", fallback.clone())
        .with_dispatch_policy("ns", |_| true)
        .unwrap();
    unavailable(
        app.declare_schedule(
            ScheduleDef::every("fallback", 2),
            EnqueueTarget::new("bulk", "fetch"),
            0,
        )
        .await,
    );
    unavailable(
        app.dispatch_schedule_now("s", 1, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .await,
    );
    unavailable(app.submit_run(lost_reply::configured()).await);
    assert_eq!(fallback.local_backlog(), 0);
    assert_eq!(peer.list_jobs(Default::default()).await.unwrap().len(), 3);
    redis_preflight(&cfg, &peer).await;
}

async fn redis_preflight(cfg: &RedisConfig, db: &RedisBackend) {
    use redis::AsyncCommands;
    let due = db.now().await.unwrap() + Delta::milliseconds(500);
    let keyed = EnqueueTarget {
        dedup_key: Some("binding".into()),
        ..EnqueueTarget::new("bulk", "fetch")
    };
    let definition = db
        .declare_schedule(ScheduleDef::every("conflict", 10), keyed, 0, due)
        .await
        .unwrap();
    db.enqueue(EnqueueRequest {
        queue: "bulk".into(),
        dedup_key: Some("binding".into()),
        ..EnqueueRequest::new("other", json!({}))
    })
    .await
    .unwrap();
    let mut parents = Vec::new();
    for offset in [0, 1] {
        let mut req = lost_reply::configured();
        req.items[0].expires_at = Some(due + Delta::milliseconds(offset));
        parents.push(db.submit_run(req).await.unwrap().id);
    }
    let before = db.list_jobs(Default::default()).await.unwrap().len();
    let mut conn = redis::Client::open(cfg.url.as_str())
        .expect("valid disposable Redis")
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "Redis test link unavailable")
        .unwrap();
    let jobs = format!("{}:v1/jobs", cfg.key_prefix);
    let conflict = format!("fin_{}_1", parents[1]);
    let _: () = conn.hset(&jobs, &conflict, "reserved").await.unwrap();
    while db.now().await.unwrap() <= due + Delta::milliseconds(1) {
        sleep(Duration::from_millis(10)).await;
    }
    let dispatch =
        DispatchRequest::automatic(&definition, "writer", due + Delta::seconds(10), None).unwrap();
    assert_eq!(
        db.dispatch_schedule(dispatch).await.unwrap_err().code(),
        "already_exists"
    );
    assert_eq!(
        db.get_schedule("conflict").await.unwrap().next_run_at,
        Some(due)
    );
    assert!(
        db.list_schedule_runs("conflict", Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.expire_jobs(2).await.unwrap_err().code(),
        "already_exists"
    );
    for id in &parents {
        let row = db.get_run(id).await.unwrap();
        assert_eq!(
            (row.status, row.terminal_generation, row.cancelled_items),
            (RunStatus::Pending, 0, 0)
        );
        assert!(db.list_run_finishes(id).await.unwrap().finishes.is_empty());
    }
    assert!(
        !conn
            .hexists::<_, _, bool>(&jobs, format!("fin_{}_1", parents[0]))
            .await
            .unwrap()
    );
    let _: () = conn.hdel(&jobs, &conflict).await.unwrap();
    assert_eq!(
        db.list_jobs(Default::default()).await.unwrap().len(),
        before
    );
    assert_eq!(db.expire_jobs(2).await.unwrap(), 2);
    assert_eq!(
        db.list_jobs(Default::default()).await.unwrap().len(),
        before + 2
    );
}
