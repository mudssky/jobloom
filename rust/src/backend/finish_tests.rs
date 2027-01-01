//! Real authorities, isolated test-only seeds for otherwise unreachable
//! ordinal boundaries. All post-seed reads and writes use normal commands.
use crate::*;
use serde_json::json;
use std::{cell::Cell, sync::Arc};
use tokio::time::{Duration, sleep};

tokio::task_local! {
    static STATEMENTS: Cell<usize>;
}

#[cfg(any(feature = "postgres", feature = "sqlite", feature = "redis"))]
pub(super) fn statement() {
    let _ = STATEMENTS.try_with(|n| n.set(n.get() + 1));
}

// Companion to C63. Count actual driver calls for each scheduling page;
// exclude BEGIN/COMMIT, setup, renewal and detached callback settlement.
async fn blocked_page(b: Arc<dyn Backend>) {
    let app = JobLoom::with_backend("scheduler", b.clone())
        .with_dispatch_policy("ns", |request| {
            matches!(request,
            DispatchAuthorization::Schedule {schedule,..} if schedule.id=="s0065")
        })
        .unwrap();
    let due = b.now().await.unwrap() + chrono::Duration::seconds(1);
    for n in 0..66 {
        let id = format!("s{n:04}");
        let def = ScheduleDef::every(&id, 10);
        if (20..42).contains(&n) || n == 65 {
            b.dispatch_store()
                .unwrap()
                .declare_schedule(def, EnqueueTarget::new("bulk", "fetch"), 0, due)
                .await
                .unwrap();
        } else {
            b.upsert_schedule(def.clone(), Some(due)).await.unwrap();
            if n == 64 {
                app.register_schedule(def, || async { Ok(None) })
                    .await
                    .unwrap();
            } else if n >= 42 {
                app.register_schedule(def, || async { panic!("busy callback executed") })
                    .await
                    .unwrap();
                b.claim_schedule_run(ScheduleClaim::manual(id, "busy"))
                    .await
                    .unwrap();
            }
        }
    }
    while b.now().await.unwrap() < due {
        sleep(Duration::from_millis(10)).await;
    }
    let mut sweep = ScheduleSweep::default();
    for (rows, clock, writes) in [(64, 1, 0), (2, 2, 2), (64, 1, 0), (0, 0, 0)] {
        let (metrics, count) = STATEMENTS
            .scope(Cell::new(0), async {
                let pass = app
                    .scheduler_tick(&mut sweep, 64, None, &CancellationToken::new())
                    .await
                    .unwrap();
                (pass, STATEMENTS.with(Cell::get))
            })
            .await;
        eprintln!(
            "C63 {:?}: rows={rows} page={} clock={} write={} driver={count}",
            b.mode(),
            metrics.due_page_requests,
            metrics.clock_reads,
            metrics.claim_requests
        );
        assert_eq!(
            (
                metrics.due_page_requests,
                metrics.due_rows,
                metrics.clock_reads,
                metrics.claim_requests
            ),
            (1, rows, clock, writes)
        );
        assert_eq!(metrics.dispatched, writes);
        match b.mode() {
            BackendMode::Memory => assert_eq!(count, 0),
            BackendMode::Redis => assert_eq!(count, 1 + clock + writes),
            BackendMode::Sqlite | BackendMode::Postgres => {
                let reads = 1 + usize::from(b.mode() == BackendMode::Postgres) * clock;
                if writes == 0 {
                    assert_eq!(count, reads);
                } else {
                    assert!(count > reads);
                }
            }
            _ => unreachable!(),
        }
    }
}

async fn take(b: &dyn Backend, queue: &str) -> ClaimedJob {
    b.claim(ClaimRequest {
        queue: queue.into(),
        ..ClaimRequest::new("member")
    })
    .await
    .unwrap()
    .pop()
    .unwrap()
}

#[cfg(feature = "http-service")]
async fn wire(app: &JobLoom, id: &str, history: &RunFinishHistory) {
    use http_body_util::BodyExt;
    let req = http::Request::get(format!("/api/v1/runs/{id}/finishes"))
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = OpsService::new(app.clone()).handle(req).await;
    assert_eq!(response.status(), 200);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(data, json!(history));
    assert!(!data.to_string().contains("PRIVATE"));
}

async fn boundaries(b: Arc<dyn Backend>, mut seed: impl AsyncFnMut(&str, Vec<RunFinish>)) {
    let store = b.as_ref();
    let app = JobLoom::with_backend("owner", b.clone())
        .with_dispatch_policy("ns", |_| true)
        .unwrap();
    app.declare_schedule(
        ScheduleDef::every("ceiling", 60),
        EnqueueTarget::new("bulk", "fetch"),
        0,
    )
    .await
    .unwrap();
    let cleanup = RetentionPolicy {
        jobs_ms: 1,
        limit: 1,
        ..Default::default()
    };
    for base in [9_007_199_254_740_992, i64::MAX - 1] {
        let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!("PRIVATE"))]);
        req.on_finish = Some(RunFinishPolicy {
            payload_json: r#"{"format":"brief"}"#.into(),
            ..RunFinishPolicy::new("reports", "summarize")
        });
        let id = app.submit_run(req).await.unwrap().id;
        let x = take(store, "default").await;
        store
            .fail_or_retry(&x.lease(), None, "first".into(), None)
            .await
            .unwrap();
        store.retry_dead_job(&x.job.id).await.unwrap();
        let old = app.list_run_finishes(&id).await.unwrap().finishes.remove(0);
        store
            .cancel_job(old.job_id.as_deref().unwrap())
            .await
            .unwrap();
        sleep(Duration::from_millis(10)).await;
        store
            .retention_store()
            .unwrap()
            .cleanup(cleanup)
            .await
            .unwrap();
        assert_eq!(
            app.list_run_finishes(&id).await.unwrap().finishes[0].job_status,
            None
        );
        let previous = (0..16)
            .map(|i| RunFinish {
                terminal_generation: base - i,
                job_id: Some(format!("fin_{id}_{}", base - i)),
                job_status: None,
                ..old.clone()
            })
            .collect();
        seed(&id, previous).await;
        let parent = store.get_run(&id).await.unwrap();
        assert_eq!(
            (
                parent.status,
                parent.finished_at,
                parent.terminal_generation
            ),
            (RunStatus::Running, None, base)
        );
        let before = app.list_run_finishes(&id).await.unwrap();
        assert_eq!(before.finishes.len(), 16);
        assert!(before.finishes.iter().all(|row| row.job_status.is_none()));
        let member = take(store, "default").await;
        let next = base + 1;
        if next == i64::MAX {
            store
                .fail_or_retry(&member.lease(), None, "last".into(), None)
                .await
                .unwrap();
            assert_eq!(
                store
                    .retry_dead_job(&member.job.id)
                    .await
                    .unwrap_err()
                    .code(),
                "invalid_state_transition"
            );
            assert_eq!(
                store.get_job(&member.job.id).await.unwrap().status,
                JobStatus::Dead
            );
        } else {
            store
                .complete(&member.lease(), Some(json!("PRIVATE_RESULT")))
                .await
                .unwrap();
        }
        let history = app.list_run_finishes(&id).await.unwrap();
        assert!(history.truncated);
        assert_eq!(history.finishes.len(), 16);
        for (i, entry) in history.finishes.iter().enumerate() {
            let n = next - i as i64;
            assert_eq!(entry.terminal_generation, n);
            assert_eq!(
                entry.job_id.as_deref(),
                Some(format!("fin_{id}_{n}").as_str())
            );
            assert_eq!(entry.job_status, (i == 0).then_some(JobStatus::Pending));
        }
        #[cfg(feature = "http-service")]
        wire(&app, &id, &history).await;
        if next != i64::MAX {
            sleep(Duration::from_millis(10)).await;
            let removed = store
                .retention_store()
                .unwrap()
                .cleanup(cleanup)
                .await
                .unwrap();
            assert_eq!((removed.jobs, removed.runs), (1, 1));
            assert_eq!(
                app.list_run_finishes(&id).await.unwrap_err().code(),
                "not_found"
            );
            let report = take(store, "reports").await;
            assert_eq!(report.job.id, format!("fin_{id}_9007199254740993"));
            assert_eq!(
                report.job.payload_json["run"]["terminal_generation"],
                "9007199254740993"
            );
            store.complete(&report.lease(), None).await.unwrap();
            sleep(Duration::from_millis(10)).await;
            store
                .retention_store()
                .unwrap()
                .cleanup(cleanup)
                .await
                .unwrap();
        }
    }
    let max = i64::from(i32::MAX);
    let d = store.dispatch_store().unwrap();
    assert_eq!(
        app.unregister_schedule("ceiling", max)
            .await
            .unwrap_err()
            .code(),
        "invalid_state_transition"
    );
    assert_eq!(
        app.set_schedule_paused("ceiling", max, true)
            .await
            .unwrap_err()
            .code(),
        "invalid_state_transition"
    );
    let later = store.now().await.unwrap() + chrono::Duration::minutes(5);
    assert_eq!(
        d.declare_schedule(
            ScheduleDef::every("ceiling", 1),
            EnqueueTarget::new("other", "fetch"),
            max,
            later
        )
        .await
        .unwrap_err()
        .code(),
        "invalid_state_transition"
    );
    let stored = d.schedule_record("ceiling").await.unwrap().unwrap();
    assert!(!stored.paused && !stored.deleted);
    assert_eq!(stored.revision, max);
    assert_eq!(stored.target.unwrap().queue, "bulk");
    blocked_page(b).await;
}

#[tokio::test]
async fn memory_dispatch_boundaries() {
    let db = Arc::new(MemoryBackend::new());
    boundaries(db.clone(), async |id, history| {
        db.seed_finishes(id, history)
    })
    .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_dispatch_boundaries() {
    let db = Arc::new(
        SqliteBackend::connect(SqliteConfig {
            dsn: "sqlite::memory:".into(),
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    boundaries(db.clone(), async |id, history| {
        db.seed_finishes(id, history).await.unwrap()
    })
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn postgres_dispatch_boundaries() {
    let db = Arc::new(
        PostgresBackend::connect(PostgresConfig {
            dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("disposable PG"),
            naming: DatabaseNamingConfig {
                schema: Some(format!("dispatch_{}", uuid::Uuid::new_v4().simple())),
                ..Default::default()
            },
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    boundaries(db.clone(), async |id, history| {
        db.seed_finishes(id, history).await.unwrap()
    })
    .await;
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_REDIS_URL"]
async fn redis_dispatch_boundaries() {
    use ::redis::AsyncCommands;
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("disposable Redis"),
        key_prefix: format!("dispatch-{}", uuid::Uuid::new_v4().simple()),
        ..Default::default()
    };
    let mut conn = ::redis::Client::open(cfg.url.as_str())
        .expect("valid Redis URL")
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "test Redis unavailable")
        .unwrap();
    let prefix = format!("{}:v1/", cfg.key_prefix);
    let db = Arc::new(RedisBackend::connect(cfg).await.unwrap());
    boundaries(db, async |id, history| {
        for (hash, key, field, value) in [
            (
                "runs",
                id,
                "terminal_generation",
                json!(history[0].terminal_generation.to_string()),
            ),
            ("schedules", "ceiling", "revision", json!(i32::MAX)),
        ] {
            let k = format!("{prefix}{hash}");
            let raw: String = conn.hget(&k, key).await.unwrap();
            let mut doc: serde_json::Value = serde_json::from_str(&raw).unwrap();
            doc[field] = value;
            let _: () = conn.hset(&k, key, doc.to_string()).await.unwrap();
        }
        let index = format!("{prefix}run:finishes:{id}");
        let _: () = conn.del(&index).await.unwrap();
        for row in history {
            let mut wire = json!(row);
            wire["finished_at"] = json!(row.finished_at.timestamp_millis());
            wire.as_object_mut().unwrap().remove("job_status");
            let _: () = conn.rpush(&index, wire.to_string()).await.unwrap();
        }
    })
    .await;
}
