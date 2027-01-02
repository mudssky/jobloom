//! Seed legacy spellings directly. All discovery, authorization, receipts
//! and execution paths below are ordinary SDK operations.
use crate::*;
use std::sync::{Arc, Mutex};
use tokio::time::{Duration, sleep};

const CANONICAL: &str = "America/Los_Angeles";
const ALIAS: &str = "US/Pacific";
const UNKNOWN: &str = "CST";
const LEGACY_CRON: &str = "15/20 9 * * 1-5";
const VALID_CRON: &str = "15-59/20 9 * * 1-5";

async fn exercise(b: Arc<dyn Backend>, mut seed: impl AsyncFnMut(&str, &str, Option<&str>)) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let calls = seen.clone();
    let app = JobLoom::with_backend("clock", b.clone())
        .with_dispatch_policy("ns", move |request| {
            let DispatchAuthorization::Schedule {
                action, schedule, ..
            } = request
            else {
                return false;
            };
            calls
                .lock()
                .unwrap()
                .push((action, schedule.id.clone(), schedule.timezone.clone()));
            schedule.timezone == CANONICAL || schedule.timezone == UNKNOWN
        })
        .unwrap();
    let d = b.dispatch_store().unwrap();
    let due = b.now().await.unwrap() + chrono::Duration::milliseconds(500);
    for id in [
        "a-bad-cb",
        "b-bad-target",
        "b-cron-cb",
        "b-cron-target",
        "c-alias-cb",
        "d-alias-target",
    ] {
        let cron = id.contains("-cron-");
        let mut def = if cron {
            ScheduleDef::cron(id, VALID_CRON)
        } else {
            ScheduleDef::every(id, 60)
        };
        def.timezone = "us/pACIFIC".into();
        if id.ends_with("-cb") {
            let row = b.upsert_schedule(def.clone(), Some(due)).await.unwrap();
            assert_eq!(row.def.timezone, CANONICAL);
            app.register_schedule(def.clone(), || async { Ok(None) })
                .await
                .unwrap();
        } else {
            let row = d
                .declare_schedule(def.clone(), EnqueueTarget::new("bulk", "fetch"), 0, due)
                .await
                .unwrap();
            assert_eq!(row.def.timezone, CANONICAL);
        }
        seed(
            id,
            if id.contains("-bad-") { UNKNOWN } else { ALIAS },
            cron.then_some(LEGACY_CRON),
        )
        .await;
    }
    let listed = b.list_schedules().await.unwrap();
    assert_eq!(listed.len(), 6);
    let defs = app.list_schedule_definitions(None).await.unwrap();
    for (i, s) in listed.iter().enumerate() {
        let expected = if i < 2 { UNKNOWN } else { CANONICAL };
        assert_eq!(s.def.timezone, expected);
        assert_eq!(defs[i].schedule.as_ref().unwrap().timezone, expected);
        if s.def.id.contains("-cron-") {
            assert_eq!(
                defs[i].schedule.as_ref().unwrap().cron_expr.as_deref(),
                Some(LEGACY_CRON)
            );
        }
        assert_eq!(
            b.get_schedule(&s.def.id).await.unwrap().def.timezone,
            expected
        );
    }
    #[cfg(feature = "http-service")]
    for (path, key) in [
        ("schedules", "schedules"),
        ("schedules/definitions", "definitions"),
    ] {
        use http_body_util::BodyExt;
        let req = http::Request::get(format!("/api/v1/{path}"))
            .body(http_body_util::Empty::<bytes::Bytes>::new())
            .unwrap();
        let resp = OpsService::new(app.clone()).handle(req).await;
        assert_eq!(resp.status(), 200);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let page: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        for (i, row) in page[key].as_array().unwrap().iter().enumerate() {
            let state = if key == "definitions" {
                &row["schedule"]
            } else {
                row
            };
            assert_eq!(state["timezone"], if i < 2 { UNKNOWN } else { CANONICAL });
        }
    }
    let cb = app
        .register_schedule(listed[4].def.clone(), || async { Ok(None) })
        .await
        .unwrap();
    assert_eq!((cb.revision, cb.next_run_at), (1, Some(due)));
    for id in ["a-bad-cb", "b-cron-cb"] {
        assert_eq!(
            app.trigger_schedule_now(id).await.unwrap_err().code(),
            "invalid_state_transition"
        );
    }
    let request = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for id in ["b-bad-target", "b-cron-target"] {
        assert_eq!(
            app.dispatch_schedule_now(id, 1, request)
                .await
                .unwrap_err()
                .code(),
            "invalid_state_transition"
        );
    }
    assert!(seen.lock().unwrap().is_empty());
    while b.now().await.unwrap() < due {
        sleep(Duration::from_millis(10)).await;
    }
    let mut errors = app.observe();
    let mut sweep = ScheduleSweep::default();
    let stop = CancellationToken::new();
    let first = app
        .scheduler_tick(&mut sweep, 5, None, &stop)
        .await
        .unwrap();
    assert_eq!(
        (first.inspected, first.claim_requests, first.dispatched),
        (5, 1, 1)
    );
    let second = app
        .scheduler_tick(&mut sweep, 5, None, &stop)
        .await
        .unwrap();
    assert_eq!(
        (second.inspected, second.claim_requests, second.dispatched),
        (1, 1, 1)
    );
    assert_eq!(first.cutoff, second.cutoff);
    for _ in 0..4 {
        assert_eq!(
            errors.try_recv().unwrap(),
            Observation::Error {
                code: "invalid_state_transition"
            }
        );
    }
    for row in &listed[..4] {
        let after = b.get_schedule(&row.def.id).await.unwrap();
        assert_eq!((after.revision, after.next_run_at), (1, Some(due)));
        assert!(
            b.list_schedule_runs(&row.def.id, Page::default())
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        b.list_schedule_runs("c-alias-cb", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 1);
    assert_eq!(
        *seen.lock().unwrap(),
        [(
            DispatchAction::Automatic,
            "d-alias-target".to_owned(),
            CANONICAL.to_owned()
        )]
    );
    app.dispatch_schedule_now("d-alias-target", 1, request)
        .await
        .unwrap();
    let paused = app
        .set_schedule_paused("d-alias-target", 1, true)
        .await
        .unwrap();
    assert_eq!(paused.schedule.unwrap().timezone, CANONICAL);
    let mut def = ScheduleDef::cron("d-alias-target", "15 8 * * *");
    def.timezone = ALIAS.into();
    let replaced = app
        .declare_schedule(def, EnqueueTarget::new("bulk", "fetch"), 2)
        .await
        .unwrap();
    assert_eq!(replaced.schedule.unwrap().timezone, CANONICAL);
    {
        let calls = seen.lock().unwrap();
        assert_eq!(
            calls.iter().map(|c| c.0).collect::<Vec<_>>(),
            [
                DispatchAction::Automatic,
                DispatchAction::Manual,
                DispatchAction::Pause,
                DispatchAction::Replace,
                DispatchAction::Replace
            ]
        );
        assert!(calls.iter().all(|(_, _, zone)| zone == CANONICAL));
    }
    // An administrator can explicitly recover legacy rows, but the old
    // spelling must be authorized as-is, never replaced with UTC.
    seen.lock().unwrap().clear();
    let legacy = app
        .set_schedule_paused("b-bad-target", 1, true)
        .await
        .unwrap();
    assert_eq!(legacy.schedule.unwrap().timezone, UNKNOWN);
    let mut fixed = ScheduleDef::every("b-bad-target", 60);
    fixed.timezone = ALIAS.into();
    let repaired = app
        .declare_schedule(fixed, EnqueueTarget::new("bulk", "fetch"), 2)
        .await
        .unwrap();
    assert!(repaired.schedule.unwrap().paused);
    seed("b-bad-target", UNKNOWN, None).await;
    app.unregister_schedule("b-bad-target", 3).await.unwrap();
    let mut cb = ScheduleDef::every("a-bad-cb", 60);
    cb.timezone = ALIAS.into();
    assert_eq!(
        app.register_schedule_with_revision(cb, 1, || async { Ok(None) })
            .await
            .unwrap()
            .revision,
        2
    );
    let mut repaired = ScheduleDef::cron("b-cron-target", VALID_CRON);
    repaired.timezone = ALIAS.into();
    let denied = JobLoom::with_backend("repair", b.clone())
        .with_dispatch_policy("ns", |request| {
            matches!(
                request, DispatchAuthorization::Schedule { schedule, .. }
                    if schedule.cron_expr.as_deref() != Some(LEGACY_CRON)
            )
        })
        .unwrap();
    let target = EnqueueTarget::new("bulk", "fetch");
    assert_eq!(
        denied
            .declare_schedule(repaired.clone(), target.clone(), 1)
            .await
            .unwrap_err()
            .code(),
        "forbidden"
    );
    assert_eq!(
        app.declare_schedule(repaired, target, 1)
            .await
            .unwrap()
            .revision,
        2
    );
    let calls = seen.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|c| (c.0, c.2.as_str()))
            .collect::<Vec<_>>(),
        [
            (DispatchAction::Pause, UNKNOWN),
            (DispatchAction::Replace, UNKNOWN),
            (DispatchAction::Replace, CANONICAL),
            (DispatchAction::Unregister, UNKNOWN),
            (DispatchAction::Replace, CANONICAL),
            (DispatchAction::Replace, CANONICAL)
        ]
    );
}

#[tokio::test]
async fn memory_mixed_legacy_timezones() {
    let db = Arc::new(MemoryBackend::new());
    exercise(db.clone(), async |id, zone, cron| {
        db.seed_calendar(id, zone, cron)
    })
    .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_mixed_legacy_timezones() {
    let db = Arc::new(
        SqliteBackend::connect(SqliteConfig {
            dsn: "sqlite::memory:".into(),
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    exercise(db.clone(), async |id, zone, cron| {
        sqlx::query("UPDATE jobloom_schedules SET timezone=$1,cron_expr=$2 WHERE id=$3")
            .bind(zone)
            .bind(cron)
            .bind(id)
            .execute(db.pool())
            .await
            .unwrap();
    })
    .await;
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT timezone FROM jobloom_schedules WHERE id='c-alias-cb'"
        )
        .fetch_one(db.pool())
        .await
        .unwrap(),
        ALIAS
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn postgres_mixed_legacy_timezones() {
    let naming = DatabaseNamingConfig {
        schema: Some(format!("tz_{}", uuid::Uuid::new_v4().simple())),
        ..Default::default()
    };
    let table = naming.postgres().unwrap().table("schedules").unwrap();
    let db = Arc::new(
        PostgresBackend::connect(PostgresConfig {
            dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("disposable PG"),
            naming,
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    exercise(db.clone(), async |id, zone, cron| {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET timezone=$1,cron_expr=$2 WHERE id=$3"
        )))
        .bind(zone)
        .bind(cron)
        .bind(id)
        .execute(db.pool())
        .await
        .unwrap();
    })
    .await;
    assert_eq!(
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
            "SELECT timezone FROM {table} WHERE id='c-alias-cb'"
        )))
        .fetch_one(db.pool())
        .await
        .unwrap(),
        ALIAS
    );
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_REDIS_URL"]
async fn redis_mixed_legacy_timezones() {
    use ::redis::AsyncCommands;
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("disposable Redis"),
        key_prefix: format!("tz-{}", uuid::Uuid::new_v4().simple()),
        ..Default::default()
    };
    let key = format!("{}:v1/schedules", cfg.key_prefix);
    let mut conn = ::redis::Client::open(cfg.url.as_str())
        .expect("valid disposable Redis")
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "test Redis unavailable")
        .unwrap();
    let db = Arc::new(RedisBackend::connect(cfg).await.unwrap());
    exercise(db, async |id, zone, cron| {
        let raw: String = conn.hget(&key, id).await.unwrap();
        let mut doc: serde_json::Value = serde_json::from_str(&raw).unwrap();
        doc["timezone"] = serde_json::json!(zone);
        if let Some(expr) = cron {
            doc["cron_expr"] = serde_json::json!(expr);
        }
        let _: () = conn.hset(&key, id, doc.to_string()).await.unwrap();
    })
    .await;
}
