//! Rust driver for C30 and M8–M10. Run via scripts/check-interop.py.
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

fn fetch(queue: &str) -> ClaimRequest {
    ClaimRequest {
        queue: queue.to_owned(),
        accepted_job_types: Some(vec!["fetch".into()]),
        ..ClaimRequest::new("rust")
    }
}

async fn governance(db: &dyn Backend, phase: &str) -> TestResult<Value> {
    use jobloom::{DeadJobFilter, ReplayTarget, ResourceLimitRequest as Gate};
    let q = env::var("JOBLOOM_M8_LANE")?;
    assert!(matches!(q.as_str(), "east" | "west"));
    let key = format!("{q}-A");
    let gates = ["omit", "zero", "drop"].map(|name| format!("{q}-{name}"));
    let control = db.governance_store().ok_or("no governance")?;
    match phase {
        "m8-race" => {
            let rows = db
                .claim(ClaimRequest {
                    queue: format!("{q}-race"),
                    limit: 2,
                    lease_duration_ms: 60_000,
                    ..ClaimRequest::new("rust")
                })
                .await?;
            let keys: Vec<_> = rows.into_iter().map(|r| r.job.concurrency_key).collect();
            return Ok(json!({"keys":keys}));
        }
        "m8-register" => {
            db.upsert_worker(jobloom::WorkerUpsertRequest {
                queues: vec![q.clone()],
                concurrency: 2,
                ttl_ms: 60_000,
                ..jobloom::WorkerUpsertRequest::new(q)
            })
            .await?;
            return Ok(json!({"ok":true}));
        }
        "m8-clean" => {
            let locks = db.leader_lock().ok_or("missing leadership")?;
            let guard = locks
                .try_acquire("maintenance", "rust", 30_000)
                .await?
                .ok_or("no maintenance")?;
            let policy = jobloom::RetentionPolicy {
                workers_ms: 1,
                ..Default::default()
            };
            let removed = db
                .retention_store()
                .ok_or("missing maintenance")?
                .cleanup_guarded(policy, &guard)
                .await?;
            assert!(locks.release(&guard).await?);
            return Ok(
                json!({"generation":guard.generation.to_string(),"removed":removed.workers}),
            );
        }
        "m8-set" => {
            control.pause_queue(&q).await?;
            control.pause_job_type(&q, "fetch").await?;
            control.pause_queue(&format!("{q}-idle")).await?;
            for gate in &gates {
                db.set_resource_limit(Gate::new(gate).min_interval_ms(60_000))
                    .await?;
            }
            db.set_resource_limit(Gate::new(&key).max_concurrency(1))
                .await?;
            let pressure = db
                .claim(fetch(&format!("{q}-429")))
                .await?
                .pop()
                .ok_or("no pressure")?;
            let until = control.cooldown_resource(&key, 60_000).await?;
            db.fail_or_retry(
                &pressure.lease(),
                Some("upstream_429".into()),
                "429".into(),
                Some(until + Duration::minutes(1)),
            )
            .await?;
            return Ok(json!({"until":until.timestamp_millis()}));
        }
        "m8-reset" => {
            assert_eq!(db.rescue_expired_leases().await?.len(), 1);
            assert_eq!(control.expire_jobs(2).await?, 2);
            db.set_resource_limit(Gate::new(&key).max_concurrency(2))
                .await?;
            db.set_resource_limit(Gate::new(&gates[0]).max_concurrency(2))
                .await?;
            db.set_resource_limit(Gate::new(&gates[1]).min_interval_ms(0))
                .await?;
            assert!(db.delete_resource_limit(&gates[2]).await?);
            db.set_resource_limit(Gate::new(&gates[2]).max_concurrency(2))
                .await?;
            let targets: Vec<ReplayTarget> =
                serde_json::from_str(&env::var("JOBLOOM_M8_TARGETS")?)?;
            let results = control.replay_dead_jobs(targets.clone(), 100).await?;
            assert_eq!(results.len(), 3);
            for (row, target) in results.iter().zip(targets) {
                assert_eq!(row.id, target.id);
            }
            assert_eq!(
                results[0].result.as_ref().unwrap_err().code(),
                "invalid_state_transition"
            );
            assert!(results[1].result.is_ok());
            assert_eq!(
                results[2].result.as_ref().unwrap_err().code(),
                "already_exists"
            );
            return Ok(json!({"ok":true}));
        }
        "m8-claim" | "m8-finish" => (),
        _ => return Err("invalid phase".into()),
    }

    let finish = phase == "m8-finish";
    let until = env::var("JOBLOOM_M8_UNTIL")?.parse::<i64>()?;
    assert_eq!(
        control.cooldown_resource(&key, 1).await?.timestamp_millis(),
        until
    );
    for gate in gates {
        let first = db
            .claim(fetch(&gate))
            .await?
            .pop()
            .ok_or("pace did not clear")?;
        db.complete(&first.lease(), None).await?;
        assert!(db.claim(fetch(&gate)).await?.is_empty());
    }
    let mut queues = vec![q.clone()];
    if !finish {
        assert!(db.claim(fetch(&q)).await?.is_empty());
        control.resume_queue(&q).await?;
        assert!(db.claim(fetch(&q)).await?.is_empty());
        control.resume_job_type(&q, "fetch").await?;
        queues.push(format!("{q}-run"));
    }
    let mut calls = Vec::new();
    let bound = env::var("JOBLOOM_M8_BOUND")?.parse::<usize>()?;
    for queue in queues {
        let mut step = 0;
        let winner = loop {
            step += 1;
            assert!(step <= bound);
            let mut rows = db.claim(fetch(&queue)).await?;
            if let Some(row) = rows.pop() {
                assert!(rows.is_empty());
                calls.push(step);
                break row;
            }
        };
        assert_eq!(winner.job.concurrency_key.as_deref(), Some("B"));
        assert_eq!(winner.job.attempts, 1);
        if finish || queue != q {
            db.complete(&winner.lease(), None).await?;
        } else {
            db.fail_or_retry(&winner.lease(), Some("busy".into()), "busy".into(), None)
                .await?;
        }
    }
    if finish {
        return Ok(json!({"calls":calls}));
    }
    assert_eq!(db.claim(fetch(&format!("{q}-timeout"))).await?.len(), 1);
    let mut dead = json!({});
    for j in db
        .preview_dead_jobs(DeadJobFilter {
            queue: Some(q),
            ..Default::default()
        })
        .await?
    {
        dead[j.job_type] = json!(ReplayTarget {
            id: j.id,
            fencing_token: j.fencing_token
        });
    }
    Ok(json!({"calls":calls,"dead":dead}))
}

// Only this process's disposable, fixed fixtures are candidates for
// admission. Other phases intentionally have no dispatch policy.
async fn dispatch(db: Arc<dyn Backend>, stage: &str) -> TestResult<Value> {
    use jobloom::{
        CancellationToken, EnqueueTarget, ExecutionResult, RunFinishPolicy, RunStatus, ScheduleDef,
        ScheduleSweep, SubmitRunItem, SubmitRunRequest,
    };
    let app = JobLoom::with_backend("interop", db.clone());
    if stage == "m9-produce" {
        let app = app.with_dispatch_policy("interop", |_| true)?;
        let target = EnqueueTarget {
            payload_json: r#"{"page":1}"#.into(),
            ..EnqueueTarget::new("bulk", "fetch")
        };
        let def = app
            .declare_schedule(ScheduleDef::every("digest", 1), target, 0)
            .await?;
        let due = def.schedule.unwrap().next_run_at.unwrap();
        let run = app
            .submit_run(SubmitRunRequest {
                on_finish: Some(RunFinishPolicy {
                    payload_json: r#"{"format":"brief"}"#.into(),
                    ..RunFinishPolicy::new("reports", "summarize")
                }),
                ..SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!({}))])
            })
            .await?;
        while db.now().await? < due {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let tick = app
            .scheduler_tick(
                &mut ScheduleSweep::default(),
                64,
                None,
                &CancellationToken::new(),
            )
            .await?;
        assert_eq!(
            (tick.due_page_requests, tick.due_rows, tick.dispatched),
            (1, 1, 1)
        );
        return Ok(json!({"run":run.id, "due":due.timestamp_millis()}));
    }
    let id = env::var("JOBLOOM_M9_RUN")?;
    let receipts = app
        .list_schedule_deliveries("digest", Page::default())
        .await?;
    assert_eq!(receipts.len(), 1);
    let receipt = &receipts[0];
    if stage == "m9-consume" {
        assert_eq!(receipt.job_status, Some(JobStatus::Pending));
        let mut job = db.get_job(&receipt.job_id).await?;
        assert_eq!(job.payload_json, json!({"page":1}));
        assert!(job.run_id.is_none() && job.max_attempts == 3);
        app.register_job("fetch", |_, _| async {
            ExecutionResult::retry("busy", Some(1))
        })?;
        for status in [JobStatus::RetryWait, JobStatus::RetryWait, JobStatus::Dead] {
            while db.now().await? < job.run_at {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert_eq!(app.run_once("bulk", 1).await?, 1);
            job = db.get_job(&job.id).await?;
            assert_eq!(job.status, status);
        }
        let member = db.claim(fetch("default")).await?.pop().ok_or("no member")?;
        assert_eq!(member.job.run_id.as_ref(), Some(&id));
        db.fail_or_retry(&member.lease(), None, "busy".into(), None)
            .await?;
        assert_eq!(db.get_run(&id).await?.status, RunStatus::Failed);
        return Ok(json!({"member":member.job.id}));
    }
    if stage == "m9-reopen" {
        let member = env::var("JOBLOOM_M9_MEMBER")?;
        db.retry_dead_job(&member).await?;
        assert_eq!(db.get_run(&id).await?.status, RunStatus::Running);
        let retry = db.claim(fetch("default")).await?.pop().ok_or("no retry")?;
        assert_eq!(retry.job.id, member);
        assert_eq!(retry.job.fencing_token, 2);
        db.complete(&retry.lease(), None).await?;
    } else {
        assert_eq!(stage, "m9-observe");
    }
    assert_eq!(receipt.job_status, Some(JobStatus::Dead));
    let rows = app.list_run_finishes(&id).await?.finishes;
    assert_eq!(rows.len(), 2);
    let mut ids = vec![];
    for (i, row) in rows.iter().enumerate() {
        let job = db
            .get_job(row.job_id.as_deref().ok_or("missing finish")?)
            .await?;
        assert!(job.run_id.is_none());
        assert_eq!(job.payload_json["input"], json!({"format":"brief"}));
        assert_eq!(row.terminal_generation, 2 - i as i64);
        assert_eq!(
            job.payload_json["run"]["terminal_generation"],
            row.terminal_generation.to_string()
        );
        ids.push(job.id);
    }
    Ok(json!({"delivery":receipt.id, "job":receipt.job_id, "finishes":ids}))
}

async fn checkpoints(db: Arc<dyn Backend>, phase: &str) -> TestResult<Value> {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // The fixture must not normalize the very object name tested on a hit.
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Payload {
        literal: BTreeMap<String, String>,
        #[serde(flatten)]
        fields: BTreeMap<String, Value>,
    }
    #[derive(serde::Deserialize)]
    struct Handoff {
        first_key: String,
        second_key: String,
        value: Payload,
    }
    let saving = phase == "m10-save";
    let fixture: Handoff = serde_json::from_str(&env::var("JOBLOOM_M10")?)?;
    let expected = serde_json::to_value(fixture.value)?;
    let app = JobLoom::with_backend("rust", db.clone())
        .with_lease_duration(std::time::Duration::from_secs(1))?;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    app.register_job("checkpoint", move |ctx, job| {
        let count = counter.clone();
        let expected = expected.clone();
        let first = fixture.first_key.clone();
        let second = fixture.second_key.clone();
        async move {
            let saved = ctx
                .step_with_label(&first, "parse", || async {
                    assert!(saving);
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(expected.clone())
                })
                .await?;
            assert_eq!(saved, expected);
            if saving {
                // Leave a running Job and a confirmed, visible step in this test process.
                assert_eq!(count.load(Ordering::SeqCst), 1);
                println!("{}", json!({"id":job.id, "calls":[1]}));
                std::process::exit(0);
            }
            assert!(
                ctx.step_with_label(&second, "save", || async {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                })
                .await?
            );
            Ok(jobloom::ExecutionResult::completed(None))
        }
    })?;
    if saving {
        db.enqueue(EnqueueRequest::new("checkpoint", Value::Null))
            .await?;
        app.run_once("default", 1).await?;
        return Err("expected process exit after commit".into());
    }
    assert_eq!(phase, "m10-resume");
    let id = env::var("JOBLOOM_M10_ID")?;
    let old = db.get_job(&id).await?;
    assert_eq!(old.status, JobStatus::Running);
    let expiry = old.locked_until.ok_or("missing lease")?;
    while db.now().await? < expiry {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(db.rescue_expired_leases().await?, [id.as_str()]);
    assert_eq!(app.run_once("default", 1).await?, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(db.get_job(&id).await?.status, JobStatus::Completed);
    Ok(json!({"id":id, "calls":[2]}))
}

async fn execute() -> TestResult<Value> {
    if env::var("JOBLOOM_TEST_EPHEMERAL")? != "1" {
        return Err("requires an isolated store".into());
    }
    let stage = env::args().nth(1).ok_or("missing phase")?;
    let db = open(matches!(
        stage.as_str(),
        "produce" | "m9-produce" | "m10-save"
    ))
    .await?;
    if stage.starts_with("m10-") {
        return checkpoints(db, &stage).await;
    }
    if stage.starts_with("m9-") {
        return dispatch(db, &stage).await;
    }
    if stage.starts_with("m8-") {
        return governance(db.as_ref(), &stage).await;
    }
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
            eprintln!("Rust interop phase failed");
            std::process::exit(1)
        }
    }
}
