//! Rust side of the executable C30 contract. Run via scripts/check-interop.py.
//! Each phase gets a new process so success cannot depend on SDK memory.
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use http::Request;
use http_body_util::{BodyExt, Empty};
use jobloom::{
    AttemptStatus, Backend, ClaimRequest, DatabaseNamingConfig, EnqueueRequest, Job, JobLoom,
    JobStatus, OpsService, Page, PostgresBackend, PostgresConfig, RedisBackend, RedisConfig,
    SqliteBackend, SqliteConfig,
};
use serde_json::{Value, json};
use std::{env, sync::Arc};

const TOKEN: i64 = 9_007_199_254_740_993;
const TRACE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

async fn open(migrate: bool) -> TestResult<Arc<dyn Backend>> {
    let ns = env::var("JOBLOOM_C30_NS")?;
    if ns.len() != 20 || !ns.starts_with("c30_") || !ns[4..].bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err("invalid test namespace".into());
    }
    let naming = DatabaseNamingConfig {
        schema: Some(ns.clone()),
        table_prefix: "wire_".into(),
    };
    let db: Arc<dyn Backend> = match env::var("JOBLOOM_C30_BACKEND")?.as_str() {
        "sqlite" => Arc::new(
            SqliteBackend::connect(SqliteConfig {
                dsn: env::var("JOBLOOM_C30_FILE")?,
                naming,
                auto_migrate: migrate,
            })
            .await?,
        ),
        "postgres" => Arc::new(
            PostgresBackend::connect(PostgresConfig {
                dsn: env::var("JOBLOOM_TEST_PG_DSN")?,
                naming,
                auto_migrate: migrate,
                enable_listen_notify: false,
            })
            .await?,
        ),
        "redis" => Arc::new(
            RedisBackend::connect(RedisConfig {
                url: env::var("JOBLOOM_TEST_REDIS_URL")?,
                key_prefix: ns,
                ..Default::default()
            })
            .await?,
        ),
        _ => return Err("unknown test backend".into()),
    };
    Ok(db)
}

fn input(at: DateTime<Utc>) -> EnqueueRequest {
    let payload = json!({"label":"音楽","key":"9007199254740993","tags":[null,true,2]});
    EnqueueRequest {
        dedup_key: Some(String::new()),
        submission_id: Some("wire-1".into()),
        trace_parent: Some(TRACE.into()),
        run_at: Some(at),
        ..EnqueueRequest::new("collect", payload)
    }
}

fn verify(j: &Job, id: &str, at: DateTime<Utc>, status: JobStatus) {
    assert_eq!(j.id, id);
    assert_eq!(j.status, status);
    assert_eq!(j.job_type, "collect");
    assert_eq!(j.queue, "default");
    assert_eq!(j.payload_json, input(at).payload_json);
    assert_eq!(j.trace_parent.as_deref(), Some(TRACE));
    assert_eq!(j.submission_id.as_deref(), Some("wire-1"));
    assert!(j.dedup_key.is_none() && j.run_id.is_none());
    assert_eq!(j.fencing_token, TOKEN);
    assert_eq!(j.run_at, at);
    assert_eq!(j.attempts, 1);
}

async fn execute() -> TestResult<Value> {
    if env::var("JOBLOOM_TEST_EPHEMERAL")? != "1" {
        return Err("requires an isolated store".into());
    }
    let stage = env::args().nth(1).ok_or("missing phase")?;
    let db = open(stage == "produce").await?;
    if stage == "produce" {
        let at = db.now().await? + Duration::seconds(2);
        let out = db.enqueue(input(at)).await?;
        assert!(!out.deduplicated);
        assert_eq!(out.job.run_at, at);
        return Ok(json!({"id":out.job.id,"at":at.timestamp_millis()}));
    }
    let id = env::var("JOBLOOM_C30_ID")?;
    let label = env::var("JOBLOOM_C30_LABEL")?;
    let at = DateTime::from_timestamp_millis(env::var("JOBLOOM_C30_AT")?.parse()?)
        .ok_or("invalid instant")?;
    match stage.as_str() {
        "consume" => {
            let req = ClaimRequest {
                accepted_job_types: Some(vec!["collect".into()]),
                ..ClaimRequest::new("interop-worker")
            };
            assert!(db.now().await? < at);
            assert!(db.claim(req.clone()).await?.is_empty());
            while db.now().await? < at {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let mut rows = db.claim(req).await?;
            assert_eq!(rows.len(), 1);
            let claim = rows.pop().unwrap();
            verify(&claim.job, &id, at, JobStatus::Running);
            assert_eq!(claim.attempt.attempt_no, TOKEN);
            assert_eq!(claim.attempt.fencing_token, TOKEN);
            db.heartbeat(&claim.lease(), 30_000, Some(label)).await?;
            let done = db
                .complete(&claim.lease(), Some(json!({"accepted":true})))
                .await?;
            verify(&done, &id, at, JobStatus::Completed);
        }
        "inspect" => {
            let job = db.get_job(&id).await?;
            verify(&job, &id, at, JobStatus::Completed);
            assert_eq!(job.result_json, Some(json!({"accepted":true})));
            let receipt = db.enqueue(input(at)).await?;
            assert!(receipt.deduplicated && receipt.job.id == id);
            let history = db.list_attempts(&id, Page::default()).await?;
            assert_eq!(history.len(), 1);
            assert_eq!(history[0].status, AttemptStatus::Completed);
            assert_eq!(history[0].attempt_no, TOKEN);
            assert_eq!(history[0].phase, Some(label));
            assert_eq!(job.phase, history[0].phase);
            assert_eq!(history[0].result_json, job.result_json);
            let ops = OpsService::new(JobLoom::with_backend("interop", db));
            let request = Request::get("/api/v1/jobs").body(Empty::<Bytes>::new())?;
            let response = ops.handle(request).await;
            assert_eq!(response.status(), 200);
            let raw = response.into_body().collect().await?.to_bytes();
            let page: Value = serde_json::from_slice(&raw)?;
            assert_eq!(page["jobs"].as_array().unwrap().len(), 1);
            let row = &page["jobs"][0];
            assert_eq!(row["id"], id);
            assert_eq!(row["fencing_token"], TOKEN.to_string());
            assert!(row["phase"].is_null());
            for key in [
                "trace_parent",
                "submission_id",
                "payload_json",
                "result_json",
            ] {
                assert!(row.get(key).is_none());
            }
        }
        _ => return Err("invalid phase".into()),
    }
    Ok(json!({"ok":true}))
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    match execute().await {
        Ok(v) => println!("{v}"),
        Err(_) => {
            eprintln!("C30 Rust phase failed");
            std::process::exit(1)
        }
    }
}
