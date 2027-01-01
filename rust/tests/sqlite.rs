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
            ("0003".into(), sum3)
        ]
    );

    // Unknown revision 0004 is rejected.
    sqlx::query("INSERT INTO legacy_schema_migrations (version,checksum,applied_at) VALUES ('0004','future',2000)")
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
