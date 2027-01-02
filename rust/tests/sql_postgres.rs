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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c53_postgres_reverse_key_order() {
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    let cfg = config();
    let a = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    let b = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    let table = cfg
        .naming
        .postgres()
        .unwrap()
        .table("resource_limits")
        .unwrap();
    for key in ["A", "B"] {
        a.set_resource_limit(ResourceLimitRequest::new(key).max_concurrency(1))
            .await
            .unwrap();
    }
    let mut jobs = Vec::new();
    for (queue, keys) in [("left", ["A", "B"]), ("right", ["B", "A"])] {
        for (key, priority) in keys.into_iter().zip([10, 0]) {
            jobs.push(EnqueueRequest {
                queue: queue.into(),
                concurrency_key: Some(key.into()),
                priority: Priority(priority),
                ..EnqueueRequest::new("fetch", serde_json::json!({}))
            });
        }
    }
    a.enqueue_batch(jobs).await.unwrap();
    assert!(a.list_configs(Default::default()).await.unwrap().is_empty());
    // Hold both gate rows until BOTH independent transactions have finished
    // discovery and are waiting on their first resource. No global cap.
    let mut barrier = a.pool().begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT * FROM {table} FOR UPDATE"
    )))
    .fetch_all(&mut *barrier)
    .await
    .unwrap();
    let request = |queue: &str| ClaimRequest {
        queue: queue.into(),
        limit: 2,
        lease_duration_ms: 60_000,
        ..ClaimRequest::new(queue)
    };
    let (left, right) = (a.clone(), b.clone());
    let l = tokio::spawn(async move { left.claim(request("left")).await });
    let r = tokio::spawn(async move { right.claim(request("right")).await });
    timeout(Duration::from_secs(5),async {
        loop {
            let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND position($1 in query)>0")
                .bind(&table).fetch_one(a.pool()).await.unwrap();
            if waiting == 2 { break; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("both transactions must reach the resource barrier");
    barrier.commit().await.unwrap();
    let (l, r) = timeout(Duration::from_secs(5), async { tokio::join!(l, r) })
        .await
        .expect("opposite queue priorities must not deadlock");
    let mut claims = l.unwrap().unwrap();
    claims.extend(r.unwrap().unwrap());
    claims.extend(a.claim(request("left")).await.unwrap());
    claims.extend(b.claim(request("right")).await.unwrap());
    let mut keys = claims
        .iter()
        .map(|c| c.job.concurrency_key.as_deref().unwrap())
        .collect::<Vec<_>>();
    keys.sort_unstable();
    assert_eq!(keys, ["A", "B"]);
    let all = a.list_jobs(Default::default()).await.unwrap();
    assert_eq!(all.iter().map(|j| j.attempts).sum::<u32>(), 2);
    assert_eq!(
        all.iter()
            .filter(|j| j.status == JobStatus::Running)
            .count(),
        2
    );
}

fn channel(cfg: &PostgresConfig) -> String {
    use sha2::{Digest, Sha256};
    let scope = format!(
        "{}:{}",
        cfg.naming.schema.as_deref().unwrap(),
        cfg.naming.table_prefix
    );
    let digest: String = Sha256::digest(scope.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("jlq_{}", &digest[..32])
}

async fn listener_sessions(pool: &sqlx::PgPool, cfg: &PostgresConfig, count: usize) -> Vec<i32> {
    use std::time::Duration;
    tokio::time::timeout(Duration::from_secs(5),async {
        loop {
            let rows: Vec<i32> = sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE application_name='jobloom-listener' AND position($1 in query)>0")
                .bind(channel(cfg)).fetch_all(pool).await.unwrap();
            if rows.len()==count { return rows; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("unexpected dedicated LISTEN session count")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c54_postgres_listener_reuse() {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::time::Duration;
    use tokio::time::timeout;
    let mut cfg = config();
    let writer = PostgresBackend::connect(cfg.clone()).await.unwrap();
    cfg.auto_migrate = false;
    cfg.enable_listen_notify = true;
    let (a, b) = tokio::join!(
        PostgresBackend::connect(cfg.clone()),
        PostgresBackend::connect(cfg.clone())
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let pool = writer.pool();
    let pid = listener_sessions(pool, &cfg, 1).await[0];

    // Startup role is part of the connection identity, not a pooled SET
    // that could leak into another session. Use a separate fresh schema too.
    let role = format!("reader_{}", uuid::Uuid::new_v4().simple());
    let schema = cfg.naming.schema.as_deref().unwrap();
    for sql in [
        format!("CREATE ROLE {role}"),
        format!("GRANT USAGE ON SCHEMA {schema} TO {role}"),
        format!("GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(pool)
            .await
            .unwrap();
    }
    let opts = cfg
        .dsn
        .parse::<PgConnectOptions>()
        .unwrap()
        .options([("role", role.as_str())]);
    let restricted = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();
    let other_user = PostgresBackend::from_pool(restricted, cfg.naming.clone(), false, true)
        .await
        .unwrap();
    listener_sessions(pool, &cfg, 2).await;
    let mut other_cfg = config();
    other_cfg.enable_listen_notify = true;
    let other_schema = PostgresBackend::connect(other_cfg.clone()).await.unwrap();
    listener_sessions(pool, &other_cfg, 1).await;
    drop((other_user, other_schema));
    listener_sessions(pool, &other_cfg, 0).await;
    assert_eq!(listener_sessions(pool, &cfg, 1).await, [pid]);

    let wait = |db: Arc<PostgresBackend>| async move {
        db.wait_for_work("default", Duration::from_secs(60)).await;
    };
    let (a, b) = (Arc::new(a), Arc::new(b));
    let mut tx = pool.begin().await.unwrap();
    writer
        .enqueue_in_tx(
            &mut tx,
            EnqueueRequest::new("rollback", serde_json::json!({})),
        )
        .await
        .unwrap();
    let (rollback, ()) = tokio::join!(biased;
        timeout(Duration::from_millis(120),wait(a.clone())),
        async {tx.rollback().await.unwrap();}
    );
    assert!(rollback.is_err());
    assert!(
        writer
            .list_jobs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );

    // Terminate only this test's dedicated connection. Polling remains
    // authoritative while the shared listener resubscribes.
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)")
            .bind(pid)
            .fetch_one(pool)
            .await
            .unwrap()
    );
    let job = writer
        .enqueue(EnqueueRequest::new("fetch", serde_json::json!({})))
        .await
        .unwrap()
        .job;
    writer
        .upsert_config(UpsertConfigRequest::new(
            ConfigScopeType::Global,
            "default",
            serde_json::json!({"local_limit":2}),
        ))
        .await
        .unwrap();
    assert_eq!(b.get_job(&job.id).await.unwrap().status, JobStatus::Pending);
    let value = b
        .get_config(ConfigScopeType::Global, "default", "runtime")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(value.config_json["local_limit"], 2);
    let next = timeout(Duration::from_secs(5), async {
        loop {
            let next = listener_sessions(pool, &cfg, 1).await[0];
            if next != pid {
                break next;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_ne!(next, pid);
    timeout(Duration::from_secs(3), async {
        let ((), (), cancelled) =
            tokio::join!(biased; wait(a.clone()),wait(b.clone()),writer.cancel_job(&job.id));
        assert_eq!(cancelled.unwrap().status, JobStatus::Cancelled);
    })
    .await
    .expect("cancellation must wake both subscribers");
    for reader in [&a, &b] {
        assert_eq!(
            reader.get_job(&job.id).await.unwrap().status,
            JobStatus::Cancelled
        );
    }
    drop(a);
    assert_eq!(listener_sessions(pool, &cfg, 1).await, [next]);
    drop(b);
    listener_sessions(pool, &cfg, 0).await;
}

#[path = "support/cutover.rs"]
mod cutover;

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c56_governance_cutover() {
    use sha2::{Digest, Sha256};
    let mut cfg = config();
    let schema = cfg.naming.schema.as_ref().unwrap();
    let pool = sqlx::PgPool::connect(&cfg.dsn).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET LOCAL search_path TO {schema}"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    for (version, source) in [
        ("0001", include_str!("../contracts/postgres.sql")),
        ("0002", include_str!("../contracts/postgres_0002.sql")),
        ("0003", include_str!("../contracts/postgres_0003.sql")),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(source.replace("jobloom_", "q_")))
            .execute(&mut *tx)
            .await
            .unwrap();
        let checksum: String = Sha256::digest(source.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        sqlx::query("INSERT INTO q_schema_migrations (version,checksum) VALUES ($1,$2)")
            .bind(version)
            .bind(checksum)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO q_jobs(id,job_type,submission_id,fencing_token) VALUES('legacy','fetch','kept',9007199254740993)").execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO q_resource_limits(resource_key,max_concurrency,next_allowed_at,updated_at) VALUES('A',2,clock_timestamp()+interval '1 hour',clock_timestamp())").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    cfg.auto_migrate = false;
    assert_eq!(
        PostgresBackend::connect(cfg.clone())
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    let ledger = || {
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
            "SELECT max(version) FROM {schema}.q_schema_migrations"
        )))
        .fetch_one(&pool)
    };
    assert_eq!(ledger().await.unwrap(), "0003");
    let upgraded = PostgresBackend::connect(PostgresConfig {
        auto_migrate: true,
        ..cfg.clone()
    })
    .await
    .unwrap();
    assert_eq!(ledger().await.unwrap(), "0006");
    assert!(
        upgraded
            .get_resource_limit("A")
            .await
            .unwrap()
            .unwrap()
            .next_allowed_at
            .is_none()
    );
    let fresh = PostgresBackend::connect(cfg).await.unwrap();
    cutover::check(&fresh).await;
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn pg_shutdown_interrupts_configuration_and_due_reads() {
    use tokio::time::{Duration, timeout};
    let cfg = config();
    let store = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    let app = JobLoom::with_backend("scheduler", store.clone())
        .with_dispatch_policy("ns", |_| true)
        .unwrap();
    let deadline = Duration::from_secs(5);
    for table in ["configs", "schedules"] {
        let name = cfg.naming.postgres().unwrap().table(table).unwrap();
        let mut lock = store.pool().begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *lock)
        .await
        .unwrap();
        let stop = CancellationToken::new();
        let (started, notification) = tokio::sync::oneshot::channel();
        let options = RuntimeOptions {
            concurrency: usize::from(table == "configs"),
            shutdown_grace: Duration::from_secs(1),
            ..Default::default()
        };
        let (node, halt) = (app.clone(), stop.clone());
        let task =
            tokio::spawn(async move { node.start_with_started(options, halt, started).await });
        // Wait for the actual query, not just a loop-start notification.
        timeout(deadline, async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT FROM pg_locks
                 WHERE relation = $1::text::regclass AND NOT granted)",
            )
            .bind(&name)
            .fetch_one(&mut *lock)
            .await
            .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        stop.cancel();
        timeout(deadline, task).await.unwrap().unwrap().unwrap();
        assert_eq!(notification.await.is_ok(), table == "schedules");
        // Dropping the read need not cancel a server-side lock wait.
        lock.rollback().await.unwrap();
        assert!(
            store
                .list_workers(Default::default())
                .await
                .unwrap()
                .is_empty()
        );
    }
    timeout(deadline, store.pool().close()).await.unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn pg_shutdown_grace_runs_while_draining_heartbeat_is_blocked() {
    use tokio::time::{Duration, timeout};
    let cfg = config();
    let store = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    let app = JobLoom::with_backend("worker", store.clone());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    app.register_job("pending", move |ctx, _| {
        let tx = tx.clone();
        async move {
            tx.send(ctx.cancellation).await.unwrap();
            std::future::pending::<ExecutionResult>().await
        }
    })
    .unwrap();
    let id = app
        .enqueue("pending", ())
        .unwrap()
        .send()
        .await
        .unwrap()
        .job
        .id;
    let stop = CancellationToken::new();
    let (node, halt) = (app.clone(), stop.clone());
    let options = RuntimeOptions {
        shutdown_grace: Duration::from_millis(100),
        ..Default::default()
    };
    let task = tokio::spawn(async move { node.start_with(options, halt).await });
    let deadline = Duration::from_secs(5);
    let cancellation = timeout(deadline, rx.recv()).await.unwrap().unwrap();
    let table = cfg.naming.postgres().unwrap().table("workers").unwrap();
    let mut lock = store.pool().begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT * FROM {table} FOR UPDATE"
    )))
    .fetch_one(&mut *lock)
    .await
    .unwrap();
    stop.cancel();
    timeout(deadline, cancellation.cancelled()).await.unwrap();
    assert!(!task.is_finished(), "must join the pending presence write");
    lock.rollback().await.unwrap();
    let error = timeout(deadline, task).await.unwrap().unwrap().unwrap_err();
    assert_eq!(error.code(), "backend_unavailable");
    assert_eq!(store.get_job(&id).await.unwrap().status, JobStatus::Running);
    assert_eq!(
        store.list_workers(Default::default()).await.unwrap()[0].status,
        WorkerStatus::Offline
    );
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn pg_cancellation_hint_revokes_a_running_handler_before_heartbeat() {
    use std::time::Duration;
    use tokio::time::timeout;
    let cfg = config();
    let writer = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let app = JobLoom::postgres(PostgresConfig {
        enable_listen_notify: true,
        ..cfg
    })
    .await
    .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    app.register_job("watch", move |ctx, _| {
        let tx = tx.clone();
        async move {
            tx.send(ctx.cancellation).await.unwrap();
            std::future::pending::<ExecutionResult>().await
        }
    })
    .unwrap();
    let job = writer
        .enqueue(EnqueueRequest::new("watch", serde_json::json!({})))
        .await
        .unwrap()
        .job;
    let task = tokio::spawn(async move { app.run_once("default", 1).await });
    let cancellation = timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let hint = writer
        .enqueue(EnqueueRequest::new("other", serde_json::json!({})))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert!(!cancellation.is_cancelled());
    assert_ne!(hint.job.id, job.id);
    writer.cancel_job(&job.id).await.unwrap();
    timeout(Duration::from_secs(2), cancellation.cancelled())
        .await
        .expect("revocation hint before 10s heartbeat");
    assert_eq!(task.await.unwrap().unwrap_err().code(), "fencing_mismatch");
    assert_eq!(
        writer
            .list_attempts(&job.id, Page::default())
            .await
            .unwrap()[0]
            .status,
        AttemptStatus::Lost
    );
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn dispatch_rejects_jsonb_incompatible_targets_before_publication() {
    let store = Arc::new(PostgresBackend::connect(config()).await.unwrap());
    let app = JobLoom::with_backend("host", store.clone())
        .with_dispatch_policy("ns", |_| true)
        .unwrap();
    let input = r#"{"key":"PRIVATE\u0000"}"#;
    let bad = EnqueueTarget {
        payload_json: input.into(),
        ..EnqueueTarget::new("bulk", "fetch")
    };
    let def = ScheduleDef::every("s", 60);
    for revision in 0..=1 {
        let err = app
            .declare_schedule(def.clone(), bad.clone(), revision)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "invalid_argument");
        assert!(!err.to_string().contains("PRIVATE"));
        if revision == 0 {
            assert!(store.list_schedules().await.unwrap().is_empty());
            app.declare_schedule(def.clone(), EnqueueTarget::new("safe", "fetch"), 0)
                .await
                .unwrap();
        }
    }
    let row = &app.list_schedule_definitions(None).await.unwrap()[0];
    assert_eq!((row.revision, row.queue.as_deref()), (1, Some("safe")));
    let mut req = SubmitRunRequest::new("work", vec![SubmitRunItem::new(serde_json::json!({}))]);
    req.on_finish = Some(RunFinishPolicy {
        payload_json: input.into(),
        ..RunFinishPolicy::new("results", "done")
    });
    let err = app.submit_run(req).await.unwrap_err();
    assert_eq!(err.code(), "invalid_argument");
    assert!(!err.to_string().contains("PRIVATE"));
    assert!(
        store
            .list_runs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_jobs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[path = "support/lost_reply.rs"]
mod lost_reply;
#[path = "sql/pg_commit.rs"]
mod pg_commit;
#[path = "sql/rollback.rs"]
mod rollback;

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c75_dispatch_and_finish_lost_reply() {
    pg_commit::check(config(), lost_reply::Case::Dispatch).await;
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c87_step_lost_acknowledgement() {
    pg_commit::check(config(), lost_reply::Case::Step).await;
}

#[path = "sql/exact_input.rs"]
mod exact_input;

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn dispatched_job_keeps_exact_business_numbers() {
    let cfg = config();
    let table = cfg.naming.postgres().unwrap().table("jobs").unwrap();
    let db = PostgresBackend::connect(cfg).await.unwrap();
    exact_input::write(&db).await;
    let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT payload_json::text FROM {table} WHERE job_type<>'member'"
    )))
    .fetch_all(db.pool())
    .await
    .unwrap();
    exact_input::check(rows, false);
}

#[path = "sql/legacy.rs"]
mod legacy;

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c76_dispatch_layout_barrier() {
    layout_barrier(4).await;
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c88_step_layout_barrier() {
    layout_barrier(5).await;
}

async fn layout_barrier(revision: usize) {
    let mut cfg = config();
    let schema = cfg.naming.schema.as_ref().unwrap();
    let pool = sqlx::PgPool::connect(&cfg.dsn).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET LOCAL search_path TO {schema};\n{}",
        legacy::previous(true, revision)
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    cfg.auto_migrate = false;
    assert_eq!(
        PostgresBackend::connect(cfg.clone())
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    let ledger = || {
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
            "SELECT version FROM {schema}.q_schema_migrations ORDER BY version"
        )))
        .fetch_all(&pool)
    };
    let previous = ledger().await.unwrap();
    let current = ["0001", "0002", "0003", "0004", "0005", "0006"];
    assert_eq!(previous, current[..revision]);
    let upgraded = PostgresBackend::connect(PostgresConfig {
        auto_migrate: true,
        ..cfg.clone()
    })
    .await
    .unwrap();
    cutover::declare(&upgraded).await;
    let versions = ledger().await.unwrap();
    assert_eq!(versions, current);
    let reader = PostgresBackend::connect(cfg).await.unwrap();
    cutover::verify_dispatch(&reader).await;
}

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn mixed_frontier_requires_every_excluded_gate_to_be_closed() {
    let cfg = config();
    let jobs = cfg.naming.postgres().unwrap().table("jobs").unwrap();
    let db = PostgresBackend::connect(cfg).await.unwrap();
    for key in ["A", "B"] {
        db.set_resource_limit(ResourceLimitRequest::new(key).max_concurrency(1))
            .await
            .unwrap();
    }
    db.cooldown_resource("A", 60_000).await.unwrap();
    let row = |key: &str, priority| EnqueueRequest {
        concurrency_key: Some(key.into()),
        priority: Priority(priority),
        ..EnqueueRequest::new("fetch", serde_json::json!({}))
    };
    let mut items = vec![row("B", 50)];
    items.extend(vec![row("A", 40); 127]);
    items.push(row("B", 30));
    items.push(row("C", 10));
    let head = db.enqueue_batch(items).await.unwrap().remove(0);
    let mut tx = db.pool().begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {jobs} WHERE id=$1 FOR UPDATE"
    )))
    .bind(&head.id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    // Head B is locked, not blocked by a gate. A lower-ranked B remains
    // outside discovery, so C must not be granted a lease merely because
    // the last inspected row (A) is blocked.
    let claims = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.claim(ClaimRequest::new("other")),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(claims.is_empty());
    tx.rollback().await.unwrap();
    assert_eq!(
        db.claim(ClaimRequest::new("other")).await.unwrap()[0]
            .job
            .id,
        head.id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c83_step_cleanup_and_replay() {
    let mut cfg = config();
    let table = cfg.naming.postgres().unwrap().table("job_steps").unwrap();
    let db = Arc::new(PostgresBackend::connect(cfg.clone()).await.unwrap());
    cfg.auto_migrate = false;
    let peer = Arc::new(PostgresBackend::connect(cfg).await.unwrap());
    support::cleanup_steps(db.clone(), peer).await;
    let rows: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(rows, 0);
}

#[path = "support/step_deadline.rs"]
mod step_deadline;

#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn c86_step_expiry_inside_mutation() {
    let cfg = config();
    let names = cfg.naming.postgres().unwrap();
    let db = PostgresBackend::connect(cfg).await.unwrap();
    step_deadline::check(&db, async {
        let schema = names.schema().unwrap();
        let table = names.table("job_steps").unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION {schema}.slow_step() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN PERFORM pg_sleep(0.4); RETURN NEW; END $$;
         CREATE TRIGGER slow_step AFTER INSERT OR UPDATE ON {table}
         FOR EACH ROW EXECUTE FUNCTION {schema}.slow_step()"
        )))
        .execute(db.pool())
        .await
        .unwrap();
    })
    .await;
}
