//! Seed only test-owned, never-claimed rows to exercise the int64 boundary
//! without consuming billions of Attempts. All transitions use the real store.
use crate::*;
use serde_json::json;

async fn revoked(store: &dyn Backend, claim: &ClaimedJob) {
    let lease = claim.lease();
    assert_eq!(lease.fencing_token, i64::MAX);
    let job = store.get_job(&lease.job_id).await.unwrap();
    assert_eq!(job.fencing_token, i64::MAX);
    assert_eq!(job.status, JobStatus::Cancelled);
    assert!(
        job.locked_by.is_none() && job.locked_until.is_none() && job.active_attempt_id.is_none()
    );
    assert_eq!(
        store
            .heartbeat(&lease, 1000, None)
            .await
            .unwrap_err()
            .code(),
        "fencing_mismatch"
    );
    assert_eq!(
        store.complete(&lease, None).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    assert_eq!(
        store
            .fail_or_retry(&lease, None, "late".into(), None)
            .await
            .unwrap_err()
            .code(),
        "fencing_mismatch"
    );
    let rows = store.list_attempts(&job.id, Page::default()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AttemptStatus::Lost);
    assert_eq!(rows[0].fencing_token, i64::MAX);
    assert!(rows[0].finished_at.is_some());
}

async fn exercise(store: &dyn Backend, mut seed: impl AsyncFnMut(&str, i64)) {
    let job = store
        .enqueue(EnqueueRequest::new("job", json!({})))
        .await
        .unwrap()
        .job;
    seed(&job.id, i64::MAX - 1).await;
    let owner = store
        .claim(ClaimRequest::new("a"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.cancel_job(&job.id).await.unwrap();
    revoked(store, &owner).await;

    let mut high = SubmitRunItem::new(json!(1));
    high.priority = Some(Priority::HIGH);
    let mut req = SubmitRunRequest::new("job", vec![high, SubmitRunItem::new(json!(2))]);
    req.run_concurrency = 2;
    let parent = store.submit_run(req).await.unwrap();
    let members = store
        .list_jobs(JobFilter {
            run_id: Some(parent.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    for job in &members {
        let token = if job.priority == Priority::HIGH {
            i64::MAX - 1
        } else {
            i64::MAX
        };
        seed(&job.id, token).await;
    }
    let batch = ClaimRequest {
        limit: 2,
        ..ClaimRequest::new("b")
    };
    assert_eq!(
        store.claim(batch).await.unwrap_err().code(),
        "invalid_state_transition"
    );
    let unchanged = store.get_run(&parent.id).await.unwrap();
    assert_eq!(
        (unchanged.running_items, unchanged.status),
        (0, RunStatus::Pending)
    );
    for row in &members {
        let job = store.get_job(&row.id).await.unwrap();
        assert_eq!((job.attempts, job.status), (0, JobStatus::Pending));
        assert!(job.active_attempt_id.is_none());
        assert!(
            store
                .list_attempts(&job.id, Page::default())
                .await
                .unwrap()
                .is_empty()
        );
    }
    // The exhausted lower-priority row is not part of a one-slot selection.
    let active = store
        .claim(ClaimRequest::new("c"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(active.job.priority, Priority::HIGH);
    let cancelled = store.cancel_run(&parent.id).await.unwrap();
    assert_eq!((cancelled.running_items, cancelled.cancelled_items), (0, 2));
    for row in &members {
        let job = store.get_job(&row.id).await.unwrap();
        assert_eq!(
            (job.status, job.fencing_token),
            (JobStatus::Cancelled, i64::MAX)
        );
    }
    revoked(store, &active).await;
}

#[tokio::test]
async fn memory_fencing_boundaries() {
    let db = MemoryBackend::new();
    exercise(&db, async |id, token| db.set_test_token(id, token)).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_fencing_boundaries() {
    let db = SqliteBackend::connect(SqliteConfig {
        dsn: "sqlite::memory:".into(),
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    exercise(&db, async |id, token| {
        let result = sqlx::query("UPDATE jobloom_jobs SET fencing_token=$1 WHERE id=$2")
            .bind(token)
            .bind(id)
            .execute(db.pool())
            .await
            .unwrap();
        assert_eq!(result.rows_affected(), 1);
    })
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn postgres_fencing_boundaries() {
    let naming = DatabaseNamingConfig {
        schema: Some(format!("m5_{}", uuid::Uuid::new_v4().simple())),
        ..Default::default()
    };
    let table = naming.postgres().unwrap().table("jobs").unwrap();
    let db = PostgresBackend::connect(PostgresConfig {
        dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("disposable test store required"),
        naming,
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    exercise(&db, async |id, token| {
        let sql = sqlx::AssertSqlSafe(format!("UPDATE {table} SET fencing_token=$1 WHERE id=$2"));
        let result = sqlx::query(sql)
            .bind(token)
            .bind(id)
            .execute(db.pool())
            .await
            .unwrap();
        assert_eq!(result.rows_affected(), 1);
    })
    .await;
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires test Redis"]
async fn redis_fencing_boundaries() {
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("disposable test store required"),
        key_prefix: format!("m5-fence-{}", uuid::Uuid::new_v4().simple()),
        ..Default::default()
    };
    let key = format!("{}:v1/jobs", cfg.key_prefix);
    let mut conn = redis::Client::open(cfg.url.as_str())
        .expect("valid Redis test URL")
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "test Redis unavailable")
        .unwrap();
    let db = RedisBackend::connect(cfg).await.unwrap();
    exercise(&db, async |id, token| {
        let raw = redis::cmd("HGET")
            .arg(&key)
            .arg(id)
            .query_async::<String>(&mut conn)
            .await
            .unwrap();
        let mut row: serde_json::Value = serde_json::from_str(&raw).unwrap();
        row["fencing_token"] = json!(token.to_string());
        redis::cmd("HSET")
            .arg(&key)
            .arg(id)
            .arg(row.to_string())
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    })
    .await;
}
