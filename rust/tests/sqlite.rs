#![cfg(feature = "sqlite")]

mod support;
use jobloom::{backend::sql::SqliteBackend, *};
use std::sync::Arc;

async fn fixture(_: &str) -> support::Fixture {
    let db = SqliteBackend::connect(SqliteConfig {
        dsn: "sqlite::memory:".into(),
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    support::Fixture::new(Arc::new(db), None)
}
support::conformance!(fixture);

async fn store(dir: &tempfile::TempDir, prefix: &str, migrate: bool) -> SqliteBackend {
    SqliteBackend::connect(SqliteConfig {
        dsn: dir.path().join("queue.db").to_str().unwrap().into(),
        auto_migrate: migrate,
        naming: DatabaseNamingConfig {
            schema: Some("ignored".into()),
            table_prefix: prefix.into(),
        },
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn managed_worker_rejected_writes_are_not_settlements() {
    use std::time::Duration;
    use tokio::time::timeout;

    for stage in ["claim", "renew", "complete"] {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(store(&dir, "fault_", true).await);
        // Reject the actual transition without breaking presence or metrics reads.
        sqlx::raw_sql(
            "CREATE TRIGGER reject_write BEFORE UPDATE ON fault_jobs
             WHEN (OLD.job_type='claim' AND OLD.status='pending' AND NEW.status='running')
               OR (OLD.job_type='renew' AND OLD.status='running' AND NEW.status='running')
               OR (OLD.job_type='complete' AND NEW.status='completed')
             BEGIN SELECT RAISE(ABORT,'PRIVATE'); END;",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let app = JobLoom::with_backend("fault", db.clone())
            .with_lease_duration(Duration::from_secs(3))
            .unwrap();
        let (entered, mut calls) = tokio::sync::mpsc::unbounded_channel();
        app.register_job(stage, move |ctx, _| {
            entered.send(ctx.cancellation).unwrap();
            async move {
                if stage == "renew" {
                    std::future::pending::<()>().await;
                }
                ExecutionResult::completed(None)
            }
        })
        .unwrap();
        let job = app.enqueue(stage, ()).unwrap().send().await.unwrap().job;
        let monitor = app.monitor();
        let mut events = app.observe();
        let stop = CancellationToken::new();
        let task = tokio::spawn({
            let stop = stop.clone();
            async move { app.start(stop).await }
        });
        assert_eq!(
            timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap()
                .unwrap(),
            Observation::Error {
                code: "backend_unavailable"
            },
            "{stage}"
        );
        stop.cancel();
        task.await.unwrap().unwrap();
        assert!(events.is_empty());
        let row = db.get_job(&job.id).await.unwrap();
        if stage == "claim" {
            assert_eq!((row.status, row.attempts), (JobStatus::Pending, 0));
        } else {
            assert_eq!((row.status, row.attempts), (JobStatus::Running, 1));
            assert!(calls.try_recv().unwrap().is_cancelled());
        }
        assert!(calls.try_recv().is_err());
        let metrics = monitor.metrics().await.unwrap();
        assert!(metrics.contains(&format!(
            "jobloom_queue_wait_seconds_count {}\n",
            row.attempts
        )));
        assert!(metrics.contains("jobloom_job_duration_seconds_count 0\n"));
        assert!(metrics.contains("jobloom_backend_degraded 0\n"));
    }
}

#[tokio::test]
async fn managed_commit_wakes_an_idle_local_worker() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir, "app_", true).await;
    let wake = db.wait_for_work("default", Duration::from_secs(60));
    let enqueue = db.enqueue(EnqueueRequest::new("wake", serde_json::json!({})));
    tokio::time::timeout(Duration::from_secs(2), async {
        let (_, saved) = tokio::join!(biased; wake, enqueue);
        assert!(db.get_job(&saved.unwrap().job.id).await.is_ok());
    })
    .await
    .expect("local enqueue should not wait for a fallback poll");
}

#[tokio::test]
async fn c27_obsolete_snapshot_is_returned_to_transaction_owner() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir, "app_", true).await;
    let peer = store(&dir, "app_", false).await;
    let side = store(&dir, "other_", true).await;
    let mut host = db.pool().begin().await.unwrap();
    let count = "SELECT count(*) FROM app_jobs";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(count)
            .fetch_one(&mut *host)
            .await
            .unwrap(),
        0
    );
    let mut j = EnqueueRequest::new("fetch", serde_json::json!({"nullable":null}));
    j.submission_id = Some("one".into());
    peer.enqueue(EnqueueRequest::new("peer", serde_json::json!({})))
        .await
        .unwrap();
    assert!(matches!(
        db.enqueue_in_tx(&mut host, j.clone()).await,
        Err(JobLoomError::SqliteBusy { code: 517 })
    ));
    // Still in the original reader's snapshot. Only the host restarts it.
    assert_eq!(
        sqlx::query_scalar::<_, i64>(count)
            .fetch_one(&mut *host)
            .await
            .unwrap(),
        0
    );
    host.rollback().await.unwrap();
    let mut host = db.pool().begin().await.unwrap();
    db.enqueue_in_tx(&mut host, j.clone()).await.unwrap();
    host.rollback().await.unwrap();
    assert_eq!(peer.list_jobs(JobFilter::default()).await.unwrap().len(), 1);
    let mut host = db.pool().begin().await.unwrap();
    let saved = db.enqueue_in_tx(&mut host, j.clone()).await.unwrap();
    host.commit().await.unwrap();
    assert_eq!(peer.enqueue(j).await.unwrap().job.id, saved.job.id);
    assert_eq!(peer.list_jobs(JobFilter::default()).await.unwrap().len(), 2);
    assert!(
        side.list_jobs(JobFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("PRAGMA journal_mode")
            .fetch_one(db.pool())
            .await
            .unwrap(),
        "wal"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
            .fetch_one(db.pool())
            .await
            .unwrap(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_share_one_receipt_and_claim_once() {
    let dir = tempfile::tempdir().unwrap();
    let a = Arc::new(store(&dir, "t_", true).await);
    let b = Arc::new(store(&dir, "t_", false).await);
    let mut writes = tokio::task::JoinSet::new();
    for i in 0..12 {
        let db = if i % 2 == 0 { a.clone() } else { b.clone() };
        writes.spawn(async move {
            let mut job = EnqueueRequest::new("x", serde_json::json!({}));
            job.submission_id = Some("shared".into());
            db.enqueue(job).await.unwrap().job.id
        });
    }
    let ids = writes.join_all().await;
    assert!(ids.iter().all(|id| id == &ids[0]));
    let (a, b) = tokio::join!(
        a.claim(ClaimRequest::new("a")),
        b.claim(ClaimRequest::new("b"))
    );
    assert_eq!(a.unwrap().len() + b.unwrap().len(), 1);
}

#[tokio::test]
async fn migration_rolls_back_on_host_index_collision() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::query("CREATE TABLE host_data(id TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE UNIQUE INDEX uq_q_jobs_active_dedup ON host_data(id)")
        .execute(&pool)
        .await
        .unwrap();
    let naming = DatabaseNamingConfig {
        schema: None,
        table_prefix: "q_".into(),
    };
    assert!(
        SqliteBackend::from_pool(pool.clone(), naming, true)
            .await
            .is_err()
    );
    let objects = sqlx::query_scalar::<_, String>("SELECT name FROM sqlite_schema ORDER BY name")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(objects, ["host_data", "uq_q_jobs_active_dedup"]);
}

#[tokio::test]
async fn migration_is_opt_in_and_rejects_drift_and_unversioned_tables() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    assert!(
        SqliteBackend::from_pool(pool.clone(), Default::default(), false)
            .await
            .is_err()
    );
    sqlx::query("CREATE TABLE jobloom_jobs(id TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        SqliteBackend::from_pool(pool.clone(), Default::default(), true)
            .await
            .is_err()
    );
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir, "x_", true).await;
    let other = store(&dir, "x_", true).await;
    let receipt = sqlx::query_scalar::<_, String>("SELECT checksum FROM x_schema_migrations")
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(receipt.len(), 64);
    sqlx::query("UPDATE x_schema_migrations SET checksum='changed'")
        .execute(other.pool())
        .await
        .unwrap();
    let naming = DatabaseNamingConfig {
        table_prefix: "x_".into(),
        ..Default::default()
    };
    assert!(
        SqliteBackend::from_pool(db.pool().clone(), naming, true)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn atomic_batch_rolls_back_earlier_chunks_and_keeps_exact_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir, "t_", true).await;
    let mut a = EnqueueRequest::new(
        "fetch",
        serde_json::json!({"label":"音楽","items":[null,true]}),
    );
    a.dedup_key = Some("shared".into());
    let mut items = vec![EnqueueRequest::new("fetch", serde_json::Value::Null); 67];
    items[0] = a.clone();
    items[66] = a.clone();
    assert_eq!(
        db.enqueue_batch(items).await.unwrap_err().code(),
        "already_exists"
    );
    assert!(db.queue_stats().await.unwrap().is_empty());
    let j = db.enqueue(a).await.unwrap().job;
    sqlx::query("UPDATE t_jobs SET fencing_token=9007199254740992")
        .execute(db.pool())
        .await
        .unwrap();
    let work = db
        .claim(ClaimRequest::new("consumer"))
        .await
        .unwrap()
        .remove(0);
    assert_eq!(work.job.payload_json, j.payload_json);
    assert_eq!(work.job.fencing_token, 9007199254740993);
    assert_eq!(
        serde_json::to_value(&work.attempt).unwrap()["attempt_no"],
        "9007199254740993"
    );
}

#[tokio::test]
async fn upgrades_existing_0001_database_and_validates_the_full_ledger() {
    use sha2::{Digest, Sha256};

    let dir = tempfile::tempdir().unwrap();
    let dsn = dir.path().join("upgrade.db");
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            dsn.to_str()
                .unwrap()
                .parse::<sqlx::sqlite::SqliteConnectOptions>()
                .unwrap()
                .create_if_missing(true)
                .foreign_keys(true),
        )
        .await
        .unwrap();
    let ddl1 = include_str!("../contracts/sqlite.sql");
    let ddl2 = include_str!("../contracts/sqlite_0002.sql");
    let ddl3 = include_str!("../contracts/sqlite_0003.sql");
    let hex = |bytes: &[u8]| -> String {
        use std::fmt::Write;
        let mut s = String::with_capacity(64);
        for b in Sha256::digest(bytes) {
            write!(&mut s, "{b:02x}").unwrap();
        }
        s
    };
    let sum1 = hex(ddl1.as_bytes());
    let sum2 = hex(ddl2.as_bytes());
    let sum3 = hex(ddl3.as_bytes());
    let legacy_ddl = ddl1.replace("jobloom_", "legacy_");
    for stmt in legacy_ddl
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        sqlx::query(sqlx::AssertSqlSafe(stmt.to_owned()))
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO legacy_schema_migrations (version,checksum,applied_at) VALUES ('0001',$1,1000)")
        .bind(&sum1)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO legacy_jobs (id,queue,job_type,priority,status,payload_json,attempts,max_attempts,fencing_token,run_at,created_at,updated_at) \
         VALUES ('legacy_j1','default','fetch',0,'pending','{\"v\":1}',0,3,0,1000,1000,1000)",
    )
    .execute(&pool)
    .await
    .unwrap();

    let naming = DatabaseNamingConfig {
        schema: None,
        table_prefix: "legacy_".into(),
    };
    // Non-migrating open refuses an unmigrated 0001 database.
    assert_eq!(
        SqliteBackend::from_pool(pool.clone(), naming.clone(), false)
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    // Explicit auto_migrate upgrades cleanly without losing existing jobs.
    let db = SqliteBackend::from_pool(pool.clone(), naming.clone(), true)
        .await
        .unwrap();
    let job = db.get_job("legacy_j1").await.unwrap();
    assert_eq!(job.id, "legacy_j1");
    assert_eq!(job.concurrency_key, None);
    assert_eq!(job.payload_json, serde_json::json!({"v": 1}));

    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT version,checksum FROM legacy_schema_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        vec![
            ("0001".into(), sum1),
            ("0002".into(), sum2),
            ("0003".into(), sum3),
            (
                "0004".into(),
                hex(include_bytes!("../contracts/sqlite_0004.sql"))
            ),
            (
                "0005".into(),
                hex(include_bytes!("../contracts/sqlite_0005.sql"))
            ),
            (
                "0006".into(),
                hex(include_bytes!("../contracts/sqlite_0006.sql"))
            )
        ]
    );

    // Unknown revision 0007 is rejected.
    sqlx::query("INSERT INTO legacy_schema_migrations (version,checksum,applied_at) VALUES ('0007','future',2000)")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        SqliteBackend::from_pool(pool.clone(), naming, true)
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
}

#[path = "support/cutover.rs"]
mod cutover;

#[tokio::test]
async fn c56_governance_cutover() {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    for (version, source) in [
        ("0001", include_str!("../contracts/sqlite.sql")),
        ("0002", include_str!("../contracts/sqlite_0002.sql")),
        ("0003", include_str!("../contracts/sqlite_0003.sql")),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(source.replace("jobloom_", "old_")))
            .execute(&pool)
            .await
            .unwrap();
        let checksum: String = Sha256::digest(source.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        sqlx::query("INSERT INTO old_schema_migrations VALUES ($1,$2,1)")
            .bind(version)
            .bind(checksum)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO old_jobs(id,queue,job_type,submission_id,payload_json,priority,status,attempts,max_attempts,fencing_token,run_at,created_at,updated_at)
        VALUES('legacy','default','fetch','kept','{}',0,'pending',0,3,9007199254740993,1,1,1)").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO old_resource_limits(resource_key,max_concurrency,next_allowed_at,updated_at) VALUES('A',2,99999999999999,1)").execute(&pool).await.unwrap();
    let cfg = SqliteConfig {
        dsn: path.to_str().unwrap().into(),
        naming: DatabaseNamingConfig {
            schema: None,
            table_prefix: "old_".into(),
        },
        auto_migrate: false,
    };
    assert_eq!(
        SqliteBackend::connect(cfg.clone())
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    let ledger = || {
        sqlx::query_scalar::<_, String>("SELECT max(version) FROM old_schema_migrations")
            .fetch_one(&pool)
    };
    assert_eq!(ledger().await.unwrap(), "0003");
    // A conflicting host object must roll back even the new columns and the
    // ordinary pacing repair, leaving the exact previous ledger usable.
    sqlx::raw_sql("CREATE TABLE host(id TEXT); CREATE INDEX idx_old_jobs_expiry ON host(id)")
        .execute(&pool)
        .await
        .unwrap();
    let upgrade = SqliteConfig {
        auto_migrate: true,
        ..cfg.clone()
    };
    assert!(SqliteBackend::connect(upgrade.clone()).await.is_err());
    assert_eq!(ledger().await.unwrap(), "0003");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT next_allowed_at FROM old_resource_limits")
            .fetch_one(&pool)
            .await
            .unwrap(),
        99_999_999_999_999
    );
    sqlx::query("DROP INDEX idx_old_jobs_expiry")
        .execute(&pool)
        .await
        .unwrap();
    let upgraded = SqliteBackend::connect(upgrade).await.unwrap();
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
    let fresh = SqliteBackend::connect(cfg).await.unwrap();
    cutover::check(&fresh).await;
}

#[path = "support/lost_reply.rs"]
mod lost_reply;
#[path = "sql/rollback.rs"]
mod rollback;
#[path = "sql/sqlite_commit.rs"]
mod sqlite_commit;

#[tokio::test]
async fn c75_dispatch_and_finish_lost_reply() {
    sqlite_commit::check(lost_reply::Case::Dispatch).await;
}

#[tokio::test]
async fn c87_step_lost_acknowledgement() {
    sqlite_commit::check(lost_reply::Case::Step).await;
}

#[path = "sql/exact_input.rs"]
mod exact_input;

#[tokio::test]
async fn dispatched_job_keeps_exact_business_numbers() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir, "raw_", true).await;
    exact_input::write(&db).await;
    let rows = sqlx::query_scalar("SELECT payload_json FROM raw_jobs WHERE job_type<>'member'")
        .fetch_all(db.pool())
        .await
        .unwrap();
    exact_input::check(rows, true);
}

#[path = "sql/legacy.rs"]
mod legacy;

#[tokio::test]
async fn c76_dispatch_layout_barrier() {
    layout_barrier(4).await;
}

#[tokio::test]
async fn c88_step_layout_barrier() {
    layout_barrier(5).await;
}

async fn layout_barrier(revision: usize) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("previous.db");
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(legacy::previous(false, revision)))
        .execute(&pool)
        .await
        .unwrap();
    let cfg = SqliteConfig {
        dsn: path.to_str().unwrap().into(),
        naming: DatabaseNamingConfig {
            schema: None,
            table_prefix: "q_".into(),
        },
        auto_migrate: false,
    };
    assert_eq!(
        SqliteBackend::connect(cfg.clone())
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    let ledger = || {
        sqlx::query_scalar::<_, String>("SELECT version FROM q_schema_migrations ORDER BY version")
            .fetch_all(&pool)
    };
    let previous = ledger().await.unwrap();
    let current = ["0001", "0002", "0003", "0004", "0005", "0006"];
    assert_eq!(previous, current[..revision]);
    let upgraded = SqliteBackend::connect(SqliteConfig {
        auto_migrate: true,
        ..cfg.clone()
    })
    .await
    .unwrap();
    cutover::declare(&upgraded).await;
    // The persisted ledger is longer than the exact prefix accepted by a
    // freshly opened pre-dispatch scheduler or Worker.
    let versions = ledger().await.unwrap();
    assert_eq!(versions, current);
    let reader = SqliteBackend::connect(cfg).await.unwrap();
    cutover::verify_dispatch(&reader).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c83_step_cleanup_and_replay() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(store(&dir, "step_", true).await);
    let peer = Arc::new(store(&dir, "step_", false).await);
    support::cleanup_steps(db.clone(), peer).await;
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM step_job_steps")
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

#[path = "support/step_deadline.rs"]
mod step_deadline;

#[tokio::test]
async fn step_proof_does_not_decode_the_job_payload() {
    let dir = tempfile::tempdir().unwrap();
    let db = store(&dir, "q_", true).await;
    db.enqueue(EnqueueRequest::new("fetch", serde_json::json!({})))
        .await
        .unwrap();
    let owner = db
        .claim(ClaimRequest::new("worker"))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease();
    // Valid JSON deeper than serde_json's default tree limit. A reader of
    // just the owner proof must not attempt to interpret these business bytes.
    let payload = format!("{}0{}", "[".repeat(130), "]".repeat(130));
    sqlx::query("UPDATE q_jobs SET payload_json=? WHERE id=?")
        .bind(payload)
        .bind(&owner.job_id)
        .execute(db.pool())
        .await
        .unwrap();
    let steps = db.step_store().unwrap();
    steps.commit_step(&owner, "x@v1", "1", None).await.unwrap();
    assert_eq!(
        steps.load_step(&owner, "x@v1").await.unwrap().as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn c86_step_expiry_inside_mutation() {
    let db = SqliteBackend::connect(SqliteConfig {
        dsn: "sqlite::memory:".into(),
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    step_deadline::check(&db, async {
        // SQLite runs this comparison on its dedicated driver thread.
        let mut conn = db.pool().acquire().await.unwrap();
        conn.lock_handle()
            .await
            .unwrap()
            .create_collation("delay_step", |a, b| {
                std::thread::sleep(std::time::Duration::from_millis(400));
                a.cmp(b)
            })
            .unwrap();
        sqlx::raw_sql(
            "CREATE TEMP TRIGGER slow_insert AFTER INSERT ON jobloom_job_steps
             BEGIN SELECT NEW.step_key COLLATE delay_step = 'sample'; END;
             CREATE TEMP TRIGGER slow_update AFTER UPDATE ON jobloom_job_steps
             BEGIN SELECT NEW.step_key COLLATE delay_step = 'sample'; END;",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn callback_preflight_cancellation_rebind_and_removal() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::{
        sync::{Notify, oneshot},
        time::{Duration, timeout},
    };

    // Block exactly the first connection checkout after arming. The other
    // pool slot remains available to publish a concurrent local change.
    let gate = Arc::new((AtomicBool::new(false), Notify::new(), Notify::new()));
    let hook = gate.clone();
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolOptions::new()
        .max_connections(2)
        .min_connections(1)
        .before_acquire(move |_, _| {
            let gate = hook.clone();
            Box::pin(async move {
                if gate.0.swap(false, Ordering::SeqCst) {
                    gate.1.notify_one();
                    gate.2.notified().await;
                }
                Ok(true)
            })
        })
        .connect_with(
            SqliteConnectOptions::new()
                .filename(dir.path().join("race.db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
    let db = Arc::new(
        SqliteBackend::from_pool(pool.clone(), Default::default(), true)
            .await
            .unwrap(),
    );
    let app = JobLoom::with_backend("owner", db.clone());
    app.register_schedule(ScheduleDef::every("future", 3600), || async { Ok(None) })
        .await
        .unwrap();
    let revised = ScheduleDef::every("future", 7200);
    db.upsert_schedule(revised.clone(), None).await.unwrap();
    let deadline = Duration::from_secs(5);

    sqlx::query("ALTER TABLE jobloom_schedules RENAME TO unavailable")
        .execute(&pool)
        .await
        .unwrap();
    let (started, notification) = oneshot::channel();
    let err = timeout(
        deadline,
        app.start_with_started(
            app.default_runtime_options(),
            CancellationToken::new(),
            started,
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(err.code(), "backend_unavailable");
    assert!(notification.await.is_err());
    sqlx::query("ALTER TABLE unavailable RENAME TO jobloom_schedules")
        .execute(&pool)
        .await
        .unwrap();

    for action in ["cancel", "rebind", "remove"] {
        timeout(deadline, async {
            while pool.num_idle() == 0 {
                tokio::task::yield_now().await;
            }
            gate.0.store(true, Ordering::SeqCst);
            let stop = CancellationToken::new();
            let node = app.clone();
            let halt = stop.clone();
            let (started, mut notification) = oneshot::channel();
            let task = tokio::spawn(async move {
                node.start_with_started(node.default_runtime_options(), halt, started)
                    .await
            });
            gate.1.notified().await;
            assert_eq!(
                notification.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            );
            if action == "cancel" {
                stop.cancel();
                task.await.unwrap().unwrap();
                assert!(notification.await.is_err());
                assert!(
                    db.list_workers(WorkerFilter::default())
                        .await
                        .unwrap()
                        .is_empty()
                );
                return;
            }
            if action == "rebind" {
                app.register_schedule_with_revision(revised.clone(), 2, || async { Ok(None) })
                    .await
                    .unwrap();
            } else {
                app.unregister_schedule("future", 2).await.unwrap();
            }
            gate.2.notify_one();
            notification.await.unwrap();
            let online = WorkerFilter {
                status: Some(WorkerStatus::Online),
                ..Default::default()
            };
            assert!(!task.is_finished(), "rejected a concurrent {action}");
            assert!(!db.list_workers(online).await.unwrap().is_empty());
            stop.cancel();
            task.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn preflight_rejects_missing_or_wrong_kind_at_same_revision() {
    use tokio::time::{Duration, timeout};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(store(&dir, "cb_", true).await);
    let app = JobLoom::with_backend("owner", db.clone());
    let def = ScheduleDef::every("future", 3600);
    let saved = app
        .register_schedule(def.clone(), || async { Ok(None) })
        .await
        .unwrap();
    // Simulate a lost row followed by an incompatible restore. The normal
    // API never allows the kind to change or reuses the old revision.
    sqlx::query("DELETE FROM cb_schedules WHERE id='future'")
        .execute(db.pool())
        .await
        .unwrap();
    for reason in ["missing", "incompatible definition"] {
        if reason != "missing" {
            let target = EnqueueTarget::new("bulk", "PRIVATE");
            let row = db
                .declare_schedule(def.clone(), target, 0, saved.next_run_at.unwrap())
                .await
                .unwrap();
            assert_eq!(row.revision, saved.revision);
        }
        let error = timeout(Duration::from_secs(2), app.start(CancellationToken::new()))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), "invalid_state_transition");
        assert!(error.to_string().contains(reason));
        assert!(!error.to_string().contains("PRIVATE"));
    }
}
