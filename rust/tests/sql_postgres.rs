#![cfg(feature = "postgres")]

mod support;
use jobloom::{backend::sql::PostgresBackend, *};
use std::sync::Arc;

fn config() -> PostgresConfig {
    PostgresConfig {
        dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("set a disposable test database"),
        auto_migrate: true,
        naming: DatabaseNamingConfig {
            schema: Some(format!("jt_{}", uuid::Uuid::new_v4().simple())),
            table_prefix: "q_".into(),
        },
        ..Default::default()
    }
}

async fn fixture(_: &str) -> support::Fixture {
    support::Fixture::new(
        Arc::new(PostgresBackend::connect(config()).await.unwrap()),
        None,
    )
}
support::conformance!(fixture, "requires a disposable JOBLOOM_TEST_PG_DSN");

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn migration_rolls_back_on_host_index_collision() {
    let cfg = config();
    let pool = sqlx::PgPool::connect(&cfg.dsn).await.unwrap();
    let schema = cfg.naming.schema.as_deref().unwrap();
    for sql in [
        format!("CREATE SCHEMA {schema}"),
        format!("CREATE TABLE {schema}.host_data(id TEXT)"),
        format!("CREATE UNIQUE INDEX uq_q_jobs_active_dedup ON {schema}.host_data(id)"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&pool)
            .await
            .unwrap();
    }
    assert!(
        PostgresBackend::from_pool(pool.clone(), cfg.naming.clone(), true, false)
            .await
            .is_err()
    );
    let objects = sqlx::query_scalar::<_, String>(
        "SELECT relname::text FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=$1 AND c.relkind IN ('r','i') ORDER BY relname",
    )
    .bind(schema)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(objects, ["host_data", "uq_q_jobs_active_dedup"]);
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn migration_rejects_incomplete_tables_only_in_the_affected_schema() {
    let cfg = config();
    let db = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let mut peer = config();
    PostgresBackend::connect(peer.clone()).await.unwrap();

    // Neither a different table with the same prefix nor a matching table
    // in the other schema can stand in for the missing cache.
    let cache = cfg.naming.postgres().unwrap().table("cache").unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {cache} RENAME TO q_old_cache"
    )))
    .execute(db.pool())
    .await
    .unwrap();
    assert!(matches!(
        PostgresBackend::connect(cfg).await,
        Err(JobLoomError::InvalidStateTransition(_))
    ));
    peer.auto_migrate = false;
    PostgresBackend::connect(peer).await.unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c24_leader_expiry_fences_previous_session_after_reconnect() {
    let cfg = config();
    let old = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let peer = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let mut def = ScheduleDef::every("s", 60);
    def.mode = ScheduleMode::Leader;
    let due = old.now().await.unwrap();
    let state = old.upsert_schedule(def, Some(due)).await.unwrap();
    let first = old
        .try_acquire("scheduler", "a", 150)
        .await
        .unwrap()
        .unwrap();
    old.pool().close().await;
    while peer.now().await.unwrap() < first.expires_at {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let second = peer
        .try_acquire("scheduler", "b", 5000)
        .await
        .unwrap()
        .unwrap();
    assert!(second.generation > first.generation);
    let reconnected = PostgresBackend::connect(cfg).await.unwrap();
    assert!(reconnected.renew(&first, 2000).await.unwrap().is_none());
    assert!(!reconnected.release(&first).await.unwrap());
    let mut dispatch = ScheduleClaim::automatic(&state, "a", due + chrono::Duration::seconds(60));
    dispatch.generation = Some(first.generation);
    assert_eq!(
        reconnected
            .claim_schedule_run(dispatch.clone())
            .await
            .unwrap_err()
            .code(),
        "fencing_mismatch"
    );
    dispatch.instance_id = "b".into();
    dispatch.generation = Some(second.generation);
    peer.claim_schedule_run(dispatch).await.unwrap();
    assert_eq!(
        peer.list_schedule_runs("s", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn polling_config_writer_wakes_listening_peer() {
    use std::time::Duration;

    let mut cfg = config();
    let writer = PostgresBackend::connect(cfg.clone()).await.unwrap();
    assert!(!writer.listen_notify_enabled());
    cfg.enable_listen_notify = true;
    let listener = Arc::new(PostgresBackend::connect(cfg).await.unwrap());
    let app = JobLoom::with_backend("worker", listener.clone());
    assert_eq!(
        app.default_runtime_options().poll_interval,
        Duration::from_secs(2)
    );
    let wait = || listener.wait_for_work("default", Duration::from_secs(60));
    let request = UpsertConfigRequest::new(
        ConfigScopeType::Global,
        "default",
        serde_json::json!({"draining":true}),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        let (_, entry) = tokio::join!(biased; wait(), writer.upsert_config(request));
        assert_eq!(entry.unwrap().revision, 1);
        let (_, deleted) = tokio::join!(biased; wait(), writer.delete_config(ConfigScopeType::Global, "default", "runtime"));
        assert!(deleted.unwrap());
    }).await.expect("each committed mutation must wake the listener");
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn pg_skip_locked_wakeup_and_transaction_admission() {
    use std::time::Duration;
    let mut cfg = config();
    cfg.enable_listen_notify = true;
    let db = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    let other = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let mut high = EnqueueRequest::new("fetch", serde_json::Value::Null);
    high.priority = Priority::URGENT;
    let first = db.enqueue(high).await.unwrap().job;
    let mut tx = db.pool().begin().await.unwrap();
    let qualified = cfg.naming.postgres().unwrap().table("jobs").unwrap();
    let lock = sqlx::AssertSqlSafe(format!("SELECT id FROM {qualified} WHERE id=$1 FOR UPDATE"));
    sqlx::query(lock)
        .bind(&first.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let next = other
        .enqueue(EnqueueRequest::new("fetch", serde_json::Value::Null))
        .await
        .unwrap()
        .job;
    let claimed = tokio::time::timeout(
        Duration::from_secs(2),
        other.claim(ClaimRequest::new("second")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(claimed[0].job.id, next.id);
    let input = EnqueueRequest::new("in_tx", serde_json::json!({"n":42}));
    db.enqueue_in_tx(&mut tx, input.clone()).await.unwrap();
    tx.rollback().await.unwrap();
    let q = JobFilter {
        job_type: Some("in_tx".into()),
        ..Default::default()
    };
    assert!(other.list_jobs(q.clone()).await.unwrap().is_empty());
    let mut tx = db.pool().begin().await.unwrap();
    db.enqueue_in_tx(&mut tx, input).await.unwrap();
    assert!(other.list_jobs(q.clone()).await.unwrap().is_empty());
    let wake = other.wait_for_work("default", Duration::from_secs(10));
    let submit = async {
        tokio::time::sleep(Duration::from_millis(40)).await;
        tx.commit().await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(wake, submit);
    })
    .await
    .expect("NOTIFY after commit");
    assert_eq!(other.list_jobs(q).await.unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn many_sessions_deduplicate_and_never_oversubscribe_a_run() {
    let cfg = config();
    let a = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    let b = Arc::new(PostgresBackend::connect(cfg).await.unwrap());
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..24 {
        let db = if n % 2 == 0 { a.clone() } else { b.clone() };
        tasks.spawn(async move {
            let mut request = EnqueueRequest::new("fetch", serde_json::json!([n]));
            request.dedup_key = Some("same".into());
            request.priority = Priority(n);
            db.enqueue(request).await.unwrap().job.id
        });
    }
    let ids = tasks.join_all().await;
    assert!(ids.iter().all(|id| id == &ids[0]));
    assert_eq!(b.get_job(&ids[0]).await.unwrap().priority.0, 23);
    let mut req = SubmitRunRequest::new("t", vec![SubmitRunItem::new(serde_json::Value::Null); 48]);
    req.run_concurrency = 3;
    req.queue = "batch".into();
    let r = a.submit_run(req).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..8 {
        let db = if n % 2 == 0 { a.clone() } else { b.clone() };
        tasks.spawn(async move {
            db.claim(ClaimRequest {
                queue: "batch".into(),
                limit: 12,
                ..ClaimRequest::new(format!("w{n}"))
            })
            .await
            .unwrap()
        });
    }
    let claims = tasks
        .join_all()
        .await
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    assert_eq!(claims.len(), 3);
    assert_eq!(b.get_run(&r.id).await.unwrap().running_items, 3);
    b.cancel_run(&r.id).await.unwrap();
    for claim in claims {
        assert_eq!(
            a.complete(&claim.lease(), None).await.unwrap_err().code(),
            "fencing_mismatch"
        );
    }
    assert_eq!(a.get_run(&r.id).await.unwrap().cancelled_items, 48);
}
