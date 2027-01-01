//! Same eligibility and deletion units on every authority. All external
//! fixtures use their own random namespace on disposable test services.
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;

use chrono::DateTime;
use jobloom::*;
use serde_json::json;

fn job(queue: &str) -> EnqueueRequest {
    EnqueueRequest {
        queue: queue.into(),
        ..EnqueueRequest::new("fetch", json!(1))
    }
}

fn group(queue: &str, count: usize) -> SubmitRunRequest {
    let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!(2)); count]);
    req.queue = queue.to_owned();
    req
}

async fn take(store: &dyn Backend, queue: &str) -> ClaimedJob {
    let mut req = ClaimRequest::new("w");
    req.queue = queue.into();
    store.claim(req).await.unwrap().pop().unwrap()
}

async fn absent(store: &dyn Backend, id: &str) {
    assert_eq!(store.get_job(id).await.unwrap_err().code(), "not_found");
    assert_eq!(
        store
            .list_attempts(id, Page::default())
            .await
            .unwrap_err()
            .code(),
        "not_found"
    );
}

fn ordinary() -> RetentionPolicy {
    RetentionPolicy {
        jobs_ms: 1,
        ..Default::default()
    }
}

fn all() -> RetentionPolicy {
    RetentionPolicy {
        jobs_ms: 1,
        receipts_ms: 1,
        dead_ms: 1,
        schedule_runs_ms: 1,
        ..Default::default()
    }
}

async fn common(store: &dyn Backend) {
    let maintenance = store.retention_store().unwrap();
    let req = EnqueueRequest {
        dedup_key: Some("resource".into()),
        submission_id: Some("submission".into()),
        ..job("receipt")
    };
    let prior = store.enqueue(req.clone()).await.unwrap().job;
    store
        .complete(&take(store, "receipt").await.lease(), None)
        .await
        .unwrap();
    let mut newer = req.clone();
    newer.submission_id = None;
    let current = store.enqueue(newer.clone()).await.unwrap().job;

    let cancelled = store.enqueue(job("completed")).await.unwrap().job;
    store.cancel_job(&cancelled.id).await.unwrap();
    let completed = store.enqueue(job("completed")).await.unwrap().job;
    store
        .complete(&take(store, "completed").await.lease(), Some(json!("ok")))
        .await
        .unwrap();
    let mut receipts = vec![];
    for receipt in [None, Some("dead-receipt".into())] {
        let request = EnqueueRequest {
            submission_id: receipt,
            ..job("dlq")
        };
        store.enqueue(request).await.unwrap();
        let dead = store
            .fail_or_retry(
                &take(store, "dlq").await.lease(),
                None,
                "failed".into(),
                None,
            )
            .await
            .unwrap();
        receipts.push(dead.id);
    }
    let retry = store.enqueue(job("delayed")).await.unwrap().job;
    let future = store.now().await.unwrap() + chrono::Duration::hours(1);
    store
        .fail_or_retry(
            &take(store, "delayed").await.lease(),
            None,
            "retry".into(),
            Some(future),
        )
        .await
        .unwrap();
    store.enqueue(job("running")).await.unwrap();
    let running = take(store, "running").await;

    let parent = store.submit_run(group("group", 2)).await.unwrap();
    let failed = take(store, "group").await;
    store
        .fail_or_retry(&failed.lease(), None, "dead".into(), None)
        .await
        .unwrap();
    let done = take(store, "group").await;
    store.complete(&done.lease(), None).await.unwrap();
    let child = store.clone_run(&parent.id, None).await.unwrap();
    let cursor = store.now().await.unwrap() + chrono::Duration::minutes(1);
    store
        .upsert_schedule(ScheduleDef::every("tick", 60), Some(cursor))
        .await
        .unwrap();
    let past = store
        .claim_schedule_run(ScheduleClaim::manual("tick", "old"))
        .await
        .unwrap();
    store
        .finish_schedule_run(
            &past.lease(),
            ScheduleRunStatus::Failed,
            Some("summary".into()),
            Some("failed".into()),
        )
        .await
        .unwrap();
    let live = store
        .claim_schedule_run(ScheduleClaim::manual("tick", "live"))
        .await
        .unwrap();
    let leader = store
        .leader_lock()
        .unwrap()
        .try_acquire("scheduler", "a", 30_000)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;

    for invalid in [
        RetentionPolicy {
            jobs_ms: -1,
            ..all()
        },
        RetentionPolicy {
            dead_ms: 315_360_000_001,
            ..all()
        },
        RetentionPolicy {
            receipts_ms: -1,
            ..all()
        },
        RetentionPolicy {
            workers_ms: 315_360_000_001,
            ..all()
        },
        RetentionPolicy {
            workers_ms: -1,
            ..all()
        },
        RetentionPolicy {
            schedule_runs_ms: -1,
            ..all()
        },
        RetentionPolicy {
            limit: 0,
            ..Default::default()
        },
        RetentionPolicy { limit: 65, ..all() },
    ] {
        assert_eq!(
            maintenance.cleanup(invalid).await.unwrap_err().code(),
            "invalid_argument"
        );
    }
    for policy in [
        RetentionPolicy::default(),
        RetentionPolicy {
            receipts_ms: 1,
            ..Default::default()
        },
        RetentionPolicy {
            jobs_ms: 315_360_000_000,
            ..Default::default()
        },
    ] {
        assert_eq!(
            maintenance.cleanup(policy).await.unwrap(),
            CleanupReport::default()
        );
    }
    assert_eq!(
        maintenance.cleanup(ordinary()).await.unwrap(),
        CleanupReport {
            jobs: 2,
            ..Default::default()
        }
    );
    absent(store, &completed.id).await;
    absent(store, &cancelled.id).await;
    assert_eq!(store.enqueue(req.clone()).await.unwrap().job.id, prior.id);
    assert_eq!(store.get_run(&parent.id).await.unwrap().failed_items, 1);
    assert_eq!(
        store.get_job(&receipts[0]).await.unwrap().status,
        JobStatus::Dead
    );
    assert_eq!(
        store
            .list_schedule_runs("tick", Page::default())
            .await
            .unwrap()
            .len(),
        2
    );

    let history_only = RetentionPolicy {
        schedule_runs_ms: 1,
        ..Default::default()
    };
    assert_eq!(
        maintenance.cleanup(history_only).await.unwrap(),
        CleanupReport {
            schedule_runs: 1,
            ..Default::default()
        }
    );
    let retained = store
        .list_schedule_runs("tick", Page::default())
        .await
        .unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, live.id);
    let state = store.get_schedule("tick").await.unwrap();
    assert_eq!(state.running_run_id, Some(live.id.clone()));
    assert_eq!(state.next_run_at, Some(cursor));
    assert_eq!(state.last_summary.as_deref(), Some("summary"));
    assert_eq!(state.consecutive_failures, 1);
    assert!(
        store
            .leader_lock()
            .unwrap()
            .renew(&leader, 30_000)
            .await
            .unwrap()
            .is_some()
    );
    store
        .heartbeat_schedule_run(&live.lease(), 30_000)
        .await
        .unwrap();

    let dlq_only = RetentionPolicy {
        dead_ms: 1,
        ..Default::default()
    };
    assert_eq!(maintenance.cleanup(dlq_only).await.unwrap().jobs, 1);
    absent(store, &receipts[0]).await;
    assert_eq!(
        store.get_job(&receipts[1]).await.unwrap().status,
        JobStatus::Dead
    );
    assert_eq!(store.get_run(&parent.id).await.unwrap().total_items, 2);
    assert_eq!(
        store
            .list_attempts(&failed.job.id, Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
    let receipt_only = RetentionPolicy {
        receipts_ms: 1,
        ..ordinary()
    };
    assert_eq!(maintenance.cleanup(receipt_only).await.unwrap().jobs, 1);
    absent(store, &prior.id).await;
    assert_eq!(
        store.enqueue(req.clone()).await.unwrap_err().code(),
        "already_exists"
    );
    assert_eq!(store.enqueue(newer).await.unwrap().job.id, current.id);

    let removed = maintenance.cleanup(all()).await.unwrap();
    assert_eq!(
        removed,
        CleanupReport {
            jobs: 3,
            runs: 1,
            schedule_runs: 0,
            workers: 0
        }
    );
    for id in [&failed.job.id, &done.job.id, &receipts[1]] {
        absent(store, id).await;
    }
    assert_eq!(
        store.get_run(&parent.id).await.unwrap_err().code(),
        "not_found"
    );
    assert_eq!(
        store.get_run(&child.id).await.unwrap().parent_run_id,
        Some(parent.id)
    );
    assert_eq!(
        store.get_job(&retry.id).await.unwrap().status,
        JobStatus::RetryWait
    );
    store
        .heartbeat(&running.lease(), 30_000, None)
        .await
        .unwrap();
    assert_eq!(
        maintenance.cleanup(all()).await.unwrap(),
        CleanupReport::default()
    );
    store.cancel_job(&current.id).await.unwrap();
    let admitted = store.enqueue(req).await.unwrap();
    assert!(!admitted.deduplicated);
    assert_ne!(admitted.job.id, prior.id);
}

async fn paged(store: &dyn Backend) {
    let maintenance = store.retention_store().unwrap();
    let policy = RetentionPolicy { limit: 1, ..all() };
    store
        .upsert_schedule(ScheduleDef::every("tick", 60), None)
        .await
        .unwrap();
    for _ in 0..3 {
        let j = store.enqueue(job("q")).await.unwrap().job;
        store.cancel_job(&j.id).await.unwrap();
        let r = store.submit_run(group("q", 2)).await.unwrap();
        store.cancel_run(&r.id).await.unwrap();
        let e = store
            .claim_schedule_run(ScheduleClaim::manual("tick", "a"))
            .await
            .unwrap();
        store
            .finish_schedule_run(&e.lease(), ScheduleRunStatus::Completed, None, None)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    let mut total = CleanupReport::default();
    for _ in 0..8 {
        let page = maintenance.cleanup(policy).await.unwrap();
        assert!(page.runs <= 1 && page.schedule_runs <= 1);
        assert!((page.runs * 2..=page.runs * 2 + 1).contains(&page.jobs));
        total.jobs += page.jobs;
        total.runs += page.runs;
        total.schedule_runs += page.schedule_runs;
    }
    assert_eq!(
        total,
        CleanupReport {
            jobs: 9,
            runs: 3,
            schedule_runs: 3,
            workers: 0
        }
    );
    assert!(store.queue_stats().await.unwrap().is_empty());
    assert!(
        store
            .list_runs(RunFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_schedule_runs("tick", Page::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn memory_retention() {
    common(&MemoryBackend::new()).await;
    paged(&MemoryBackend::new()).await;
}

#[tokio::test]
async fn exact_deadline_uses_later_finish_and_replay_reopens_group() {
    let ms = Arc::new(AtomicI64::new(1000));
    let clock = ms.clone();
    let db = MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(clock.load(Ordering::Relaxed)).unwrap()
    });
    let parent = db.submit_run(group("q", 2)).await.unwrap();
    let dead = take(&db, "q").await;
    db.fail_or_retry(&dead.lease(), None, "failed".into(), None)
        .await
        .unwrap();
    ms.store(2000, Ordering::Relaxed);
    db.complete(&take(&db, "q").await.lease(), None)
        .await
        .unwrap();
    let policy = RetentionPolicy {
        dead_ms: 100,
        ..ordinary()
    };
    ms.store(2099, Ordering::Relaxed);
    assert_eq!(db.cleanup(policy).await.unwrap().jobs, 0);
    db.retry_dead_job(&dead.job.id).await.unwrap();
    ms.store(2100, Ordering::Relaxed);
    assert_eq!(db.cleanup(policy).await.unwrap().jobs, 0);
    db.fail_or_retry(&take(&db, "q").await.lease(), None, "failed".into(), None)
        .await
        .unwrap();
    ms.store(2199, Ordering::Relaxed);
    assert_eq!(db.cleanup(policy).await.unwrap().jobs, 0);
    ms.store(2200, Ordering::Relaxed);
    assert_eq!(
        db.cleanup(policy).await.unwrap(),
        CleanupReport {
            jobs: 2,
            runs: 1,
            schedule_runs: 0,
            workers: 0
        }
    );
    assert!(db.get_run(&parent.id).await.is_err());
    assert_eq!(
        serde_json::from_str::<RetentionPolicy>("{}").unwrap().limit,
        16
    );
    assert!(serde_json::from_str::<RetentionPolicy>(r#"{"jobs_ms":1.5}"#).is_err());
}

async fn budget(db: &dyn Backend) {
    let mut ids = vec![];
    for size in [513, 513, 1025] {
        let run = db.submit_run(group("q", size)).await.unwrap();
        db.cancel_run(&run.id).await.unwrap();
        ids.push(run.id);
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    for _ in 0..2 {
        let report = db
            .retention_store()
            .unwrap()
            .cleanup(ordinary())
            .await
            .unwrap();
        assert_eq!((report.jobs, report.runs), (513, 1));
    }
    assert_eq!(
        db.retention_store()
            .unwrap()
            .cleanup(ordinary())
            .await
            .unwrap()
            .jobs,
        0
    );
    assert_eq!(db.get_run(&ids[2]).await.unwrap().total_items, 1025);
    assert_eq!(db.queue_stats().await.unwrap()[0].cancelled, 1025);
}

#[tokio::test]
async fn memory_group_budget_is_never_split() {
    budget(&MemoryBackend::new()).await;
}

#[cfg(feature = "sqlite")]
async fn sqlite() -> SqliteBackend {
    SqliteBackend::connect(SqliteConfig {
        dsn: "sqlite::memory:".into(),
        naming: DatabaseNamingConfig {
            table_prefix: "m5_".into(),
            ..Default::default()
        },
        auto_migrate: true,
    })
    .await
    .unwrap()
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_retention_and_cascades() {
    let db = sqlite().await;
    common(&db).await;
    let orphans: i64 = sqlx::query_scalar("SELECT count(*) FROM m5_attempts a WHERE NOT EXISTS (SELECT 1 FROM m5_jobs j WHERE j.id=a.job_id)")
        .fetch_one(db.pool()).await.unwrap();
    assert_eq!(orphans, 0);
    paged(&sqlite().await).await;
    budget(&sqlite().await).await;
}

#[cfg(feature = "postgres")]
fn postgres() -> PostgresConfig {
    PostgresConfig {
        dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("disposable test store required"),
        naming: DatabaseNamingConfig {
            schema: Some(format!("m5_{}", uuid::Uuid::new_v4().simple())),
            table_prefix: "q_".into(),
        },
        auto_migrate: true,
        ..Default::default()
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn pg_retention_and_cascades() {
    common(&PostgresBackend::connect(postgres()).await.unwrap()).await;
    paged(&PostgresBackend::connect(postgres()).await.unwrap()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn pg_cleanup_skips_locked_parents_members_and_standalone_rows() {
    let cfg = postgres();
    let names = cfg.naming.postgres().unwrap();
    let db = PostgresBackend::connect(cfg).await.unwrap();
    let mut groups = vec![];
    for _ in 0..3 {
        let run = db.submit_run(group("q", 2)).await.unwrap();
        db.cancel_run(&run.id).await.unwrap();
        groups.push(run.id);
    }
    let j = db.enqueue(job("q")).await.unwrap().job;
    db.cancel_job(&j.id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let mut tx = db.pool().begin().await.unwrap();
    for (table, column, id) in [
        ("runs", "id", &groups[0]),
        ("jobs", "run_id", &groups[1]),
        ("jobs", "id", &j.id),
    ] {
        let sql = sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {column}=$1 LIMIT 1 FOR UPDATE",
            names.table(table).unwrap()
        ));
        sqlx::query(sql).bind(id).fetch_one(&mut *tx).await.unwrap();
    }
    let first = tokio::time::timeout(Duration::from_secs(2), db.cleanup(ordinary()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((first.jobs, first.runs), (2, 1));
    for id in &groups[..2] {
        assert_eq!(
            db.list_jobs(JobFilter {
                run_id: Some(id.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .len(),
            2
        );
    }
    assert!(db.get_job(&j.id).await.is_ok());
    tx.rollback().await.unwrap();
    let next = db.cleanup(ordinary()).await.unwrap();
    assert_eq!((next.jobs, next.runs), (5, 2));
}

#[cfg(feature = "redis")]
async fn redis_store() -> RedisBackend {
    RedisBackend::connect(RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("disposable test store required"),
        key_prefix: format!("m5-{}", uuid::Uuid::new_v4().simple()),
        ..Default::default()
    })
    .await
    .unwrap()
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires test Redis"]
async fn redis_script_cleanup_and_rolling_cursors() {
    common(&redis_store().await).await;
    paged(&redis_store().await).await;
    let db = redis_store().await;
    db.enqueue_batch((0..130).map(|_| job("q")).collect())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let last = db.enqueue(job("q")).await.unwrap().job;
    db.cancel_job(&last.id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut removed = 0;
    for _ in 0..4 {
        removed += db.cleanup(ordinary()).await.unwrap().jobs;
    }
    assert_eq!(removed, 1);
    assert_eq!(db.queue_stats().await.unwrap()[0].pending, 130);
}
