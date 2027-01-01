//! Shared step cases use the normal worker path and real store proofs.
use super::*;
use serde_json::Value;
use std::sync::atomic::AtomicUsize;

fn steps(store: &Store) -> &dyn StepStore {
    store.step_store().unwrap()
}

async fn fresh(store: &Store) -> JobLease {
    store.enqueue(job()).await.unwrap();
    first(store).await.lease()
}

async fn timeline(store: &Store, id: &str) -> Vec<JobStep> {
    let rows = store.list_job_steps(id).await.unwrap();
    assert_eq!(rows.job_id, id);
    assert!(rows.present);
    for (index, row) in rows.steps.iter().enumerate() {
        assert_eq!(row.ordinal, index + 1);
    }
    rows.steps
}

pub async fn c77_step_lazy_retry_and_version(f: Fixture) {
    let calls = Arc::new(AtomicUsize::new(0));
    let app = JobLoom::with_backend("worker", f.store.clone());
    let count = calls.clone();
    app.register_job("fetch", move |mut ctx, mut job| {
        let count = count.clone();
        async move {
            let first = job.attempts == 1;
            // Neither the mutable Job nor context projections are proofs.
            ctx.job_id.clear();
            ctx.attempt_id.clear();
            ctx.fencing_token = 0;
            job.id.clear();
            ctx.report_phase("start").await.unwrap();
            ctx.set_phase("read").await.unwrap();
            let value = ctx
                .step_with_label("parse@v1", "parse", || {
                    assert!(first);
                    count.fetch_add(1, Ordering::SeqCst);
                    async { Ok(Value::Null) }
                })
                .await
                .unwrap();
            assert_eq!(value, Value::Null);
            let hit = ctx.step("parse@v1", never::<Value>).await.unwrap();
            assert!(hit.is_null());
            if first {
                return ExecutionResult::retry("retry", Some(0));
            }
            assert!(
                ctx.step("parse@v2", || {
                    count.fetch_add(1, Ordering::SeqCst);
                    async { Ok(true) }
                })
                .await
                .unwrap()
            );
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    let id = f.store.enqueue(job()).await.unwrap().job.id;
    assert_eq!(app.run_once("default", 2).await.unwrap(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        f.store.get_job(&id).await.unwrap().status,
        JobStatus::Completed
    );
    let rows = timeline(&f.store, &id).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0].size_bytes,
            rows[0].committed_attempt,
            rows[0].reused_attempt
        ),
        (4, 1, Some(2))
    );
    assert_eq!(rows[0].label.as_deref(), Some("parse"));
    assert_eq!(
        (rows[1].committed_attempt, rows[1].reused_attempt),
        (2, None)
    );
}

pub(super) fn never<T>() -> std::future::Ready<Result<T>> {
    panic!("callback constructed without an authoritative miss")
}

pub async fn c78_step_portable_codec(f: Fixture) {
    let db = &f.store;
    let fixtures: Value =
        serde_json::from_slice(&std::fs::read("../spec/v1/conformance/steps.json").unwrap())
            .unwrap();
    let lease = fresh(db).await;
    for key in fixtures["valid_keys"].as_array().unwrap() {
        assert!(
            steps(db)
                .load_step(&lease, key.as_str().unwrap())
                .await
                .unwrap()
                .is_none()
        );
    }
    for key in fixtures["invalid_keys"].as_array().unwrap() {
        error(
            steps(db).load_step(&lease, key.as_str().unwrap()).await,
            "invalid_argument",
        );
    }
    for raw in fixtures["invalid_json"].as_array().unwrap() {
        error(
            steps(db)
                .commit_step(&lease, "x@v1", raw.as_str().unwrap(), None)
                .await,
            "invalid_argument",
        );
    }
    for label in ["x@v1", " label", "line\nbreak", &"界".repeat(65)] {
        error(
            steps(db)
                .commit_step(&lease, "x@v1", "0", Some(label))
                .await,
            "invalid_argument",
        );
    }
    assert!(timeline(db, &lease.job_id).await.is_empty());
    for (i, raw) in fixtures["valid_json"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let key = format!("a{i}@v1");
        let raw = raw.as_str().unwrap();
        steps(db)
            .commit_step(&lease, &key, raw, None)
            .await
            .unwrap();
        assert_eq!(
            steps(db).load_step(&lease, &key).await.unwrap().as_deref(),
            Some(raw)
        );
    }
    let depth = |n| format!("{}0{}", "[".repeat(n), "]".repeat(n));
    steps(db)
        .commit_step(&lease, "depth@v1", &depth(16), None)
        .await
        .unwrap();
    error(
        steps(db)
            .commit_step(&lease, "depth@v2", &depth(17), None)
            .await,
        "invalid_argument",
    );
    // Exact-byte storage keeps lexical -0 distinct from 0, even though
    // the portable decoder returns the integer zero.
    steps(db)
        .commit_step(&lease, "zero@v1", "-0", None)
        .await
        .unwrap();
    assert_eq!(
        steps(db)
            .load_step(&lease, "zero@v1")
            .await
            .unwrap()
            .as_deref(),
        Some("-0")
    );
    error(
        steps(db).commit_step(&lease, "zero@v1", "0", None).await,
        "invalid_state_transition",
    );
    db.complete(&lease, None).await.unwrap();

    let app = JobLoom::with_backend("worker", db.clone());
    app.register_job("fetch", |ctx, _| async move {
        error(ctx.step("bad", never::<i64>).await, "invalid_argument");
        error(
            ctx.step("float@v1", || async { Ok(vec![Some(f64::NAN)]) })
                .await,
            "invalid_argument",
        );
        error(
            ctx.step("unsafe@v1", || async { Ok(9_007_199_254_740_992u64) })
                .await,
            "invalid_argument",
        );
        let value = format!("{}ab", "界".repeat(1364));
        ctx.step("wide@v1", || async { Ok(value.clone()) })
            .await
            .unwrap();
        error(
            ctx.step("wide@v2", || async { Ok(format!("{value}c")) })
                .await,
            "invalid_argument",
        );
        error(
            ctx.step("wide@v1", never::<i64>).await,
            "invalid_state_transition",
        );
        assert_eq!(ctx.step("wide@v1", never::<String>).await.unwrap(), value);
        let literal = json!({"nested": [{"$serde_json::private::RawValue": "42"}]});
        ctx.step("literal@v1", || async { Ok(literal.clone()) })
            .await
            .unwrap();
        assert_eq!(
            ctx.step("literal@v1", never::<Value>).await.unwrap(),
            literal
        );
        ExecutionResult::completed(None)
    })
    .unwrap();
    let id = db.enqueue(job()).await.unwrap().job.id;
    app.run_once("default", 1).await.unwrap();
    let rows = timeline(db, &id).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].size_bytes, 4096);
}

pub async fn c79_step_takeover_fences_old_owner(f: Fixture) {
    let db = &f.store;
    db.enqueue(job()).await.unwrap();
    let old = db
        .claim(ClaimRequest {
            lease_duration_ms: 150,
            ..claim("old", 1)
        })
        .await
        .unwrap()
        .pop()
        .unwrap();
    let lease = old.lease();
    steps(db)
        .commit_step(&lease, "read@v1", "1", None)
        .await
        .unwrap();
    f.reach(old.job.locked_until.unwrap()).await;
    error(
        steps(db).load_step(&lease, "read@v1").await,
        "fencing_mismatch",
    );
    error(
        steps(db).commit_step(&lease, "read@v1", "1", None).await,
        "fencing_mismatch",
    );
    assert_eq!(
        db.rescue_expired_leases().await.unwrap(),
        std::slice::from_ref(&lease.job_id)
    );
    let fresh = first(db).await.lease();
    for stale in [
        lease.clone(),
        JobLease {
            fencing_token: lease.fencing_token,
            ..fresh.clone()
        },
        JobLease {
            attempt_id: lease.attempt_id.clone(),
            ..fresh.clone()
        },
    ] {
        error(
            steps(db).commit_step(&stale, "late@v1", "2", None).await,
            "fencing_mismatch",
        );
        error(
            steps(db).load_step(&stale, "read@v1").await,
            "fencing_mismatch",
        );
    }
    assert_eq!(
        steps(db)
            .load_step(&fresh, "read@v1")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
    let rows = timeline(db, &fresh.job_id).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].reused_attempt, Some(2));
    f.advance(3).await;
    steps(db).load_step(&fresh, "read@v1").await.unwrap();
    assert_eq!(
        timeline(db, &fresh.job_id).await[0].reused_at,
        rows[0].reused_at
    );
    db.complete(&fresh, None).await.unwrap();
    error(
        steps(db).load_step(&fresh, "read@v1").await,
        "fencing_mismatch",
    );
    error(
        steps(db)
            .load_step(
                &JobLease {
                    job_id: "missing".into(),
                    ..fresh
                },
                "read@v1",
            )
            .await,
        "not_found",
    );
}

async fn contest(db: &Store, lease: &JobLease, second: &'static str) {
    let run = |key: &'static str, raw: &'static str| {
        let db = db.clone();
        let lease = lease.clone();
        async move { steps(&db).commit_step(&lease, key, raw, None).await }
    };
    let (a, b) = race(run("x@v1", "1"), run(second, "2")).await;
    assert_ne!(a.is_ok(), b.is_ok());
    error(a.and(b), "invalid_state_transition");
}

pub async fn c80_step_capacity_race(f: Fixture) {
    let db = &f.store;
    for sizes in [vec![4; 31], vec![4096, 4096, 4096, 4095]] {
        let lease = fresh(db).await;
        for (n, size) in sizes.iter().enumerate() {
            let raw = format!("\"{}\"", "a".repeat(size - 2));
            steps(db)
                .commit_step(&lease, &format!("k{n}@v1"), &raw, None)
                .await
                .unwrap();
        }
        let before = db.get_job(&lease.job_id).await.unwrap();
        contest(db, &lease, "y@v1").await;
        assert_eq!(
            json!(before),
            json!(db.get_job(&lease.job_id).await.unwrap())
        );
        let rows = timeline(db, &lease.job_id).await;
        assert_eq!(rows.len(), sizes.len() + 1);
        let mut expected = sizes;
        expected.push(1);
        assert_eq!(
            rows.iter().map(|s| s.size_bytes).collect::<Vec<_>>(),
            expected
        );
        let total: usize = expected.iter().sum();
        assert!(rows.len() == 32 || total == 16384);
        error(
            steps(db).commit_step(&lease, "more@v1", "3", None).await,
            "invalid_state_transition",
        );
        db.complete(&lease, None).await.unwrap();
    }

    let app = JobLoom::with_backend("worker", db.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    app.register_job("fetch", move |ctx, job| {
        let counter = counter.clone();
        async move {
            let count = job.payload_json.as_u64().unwrap();
            for i in 0..=count {
                ctx.step(&format!("save{i}@v1"), || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    match count {
                        0 => Err(JobLoomError::InvalidStateTransition("business".into())),
                        4 => Ok("x".repeat(4094)),
                        _ => Ok("x".to_owned()),
                    }
                })
                .await?;
            }
            Ok(ExecutionResult::completed(None))
        }
    })
    .unwrap();
    for count in [32, 4, 0] {
        let id = db
            .enqueue(EnqueueRequest {
                max_attempts: 3,
                ..EnqueueRequest::new("fetch", json!(count))
            })
            .await
            .unwrap()
            .job
            .id;
        assert_eq!(app.run_once("default", 1).await.unwrap(), 1);
        let settled = db.get_job(&id).await.unwrap();
        assert_eq!(calls.swap(0, Ordering::SeqCst), count + 1);
        assert_eq!(timeline(db, &id).await.len(), count);
        assert_eq!(settled.attempts, 1);
        if count == 0 {
            assert_eq!(settled.status, JobStatus::RetryWait);
            assert_eq!(settled.last_error_code.as_deref(), Some("handler_error"));
        } else {
            assert_eq!(settled.status, JobStatus::Dead);
            assert_eq!(
                settled.last_error_code.as_deref(),
                Some("invalid_state_transition")
            );
        }
    }
}

pub async fn c81_step_same_key_and_recursion(f: Fixture) {
    let db = &f.store;
    let lease = fresh(db).await;
    contest(db, &lease, "x@v1").await;
    let raw = steps(db).load_step(&lease, "x@v1").await.unwrap().unwrap();
    steps(db)
        .commit_step(&lease, "x@v1", &raw, None)
        .await
        .unwrap();
    error(
        steps(db)
            .commit_step(&lease, "x@v1", &raw, Some("new"))
            .await,
        "invalid_state_transition",
    );
    error(
        steps(db)
            .commit_step(&lease, "x@v1", &format!(" {raw}"), None)
            .await,
        "invalid_state_transition",
    );
    assert_eq!(timeline(db, &lease.job_id).await.len(), 1);
    db.complete(&lease, None).await.unwrap();

    let app = JobLoom::with_backend("worker", db.clone());
    app.register_job("fetch", |ctx, _| async move {
        let nested = ctx.clone();
        ctx.step("nest@v1", || async {
            error(
                nested.step("nest@v1", never::<()>).await,
                "invalid_state_transition",
            );
            Ok(())
        })
        .await
        .unwrap();
        error(
            ctx.step("cancel@v1", || async {
                Err::<(), _>(JobLoomError::Forbidden)
            })
            .await,
            "forbidden",
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            nested
                .step("cancel@v1", || async {
                    tx.send(()).unwrap();
                    std::future::pending::<Result<()>>().await
                })
                .await
        });
        rx.await.unwrap();
        error(
            ctx.step("cancel@v1", never::<()>).await,
            "invalid_state_transition",
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(ctx.step("cancel@v1", || async { Ok(true) }).await.unwrap());
        ExecutionResult::completed(None)
    })
    .unwrap();
    let id = db.enqueue(job()).await.unwrap().job.id;
    timeout(
        std::time::Duration::from_secs(8),
        app.run_once("default", 1),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(timeline(db, &id).await.len(), 2);
}

pub async fn c82_step_replay_and_new_job_isolation(f: Fixture) {
    let db = &f.store;
    let run = db
        .submit_run(SubmitRunRequest::new("fetch", vec![item("x", 0)]))
        .await
        .unwrap();
    let lease = first(db).await.lease();
    steps(db)
        .commit_step(&lease, "x@v1", "true", None)
        .await
        .unwrap();
    db.fail_or_retry(&lease, None, "dead".into(), None)
        .await
        .unwrap();
    let clone = db.clone_run(&run.id, None).await.unwrap();
    let rerun = db.rerun_failed(&run.id, None).await.unwrap();
    assert_ne!(clone.id, rerun.id);
    for child in [clone, rerun] {
        let jobs = members(db, &child.id).await;
        assert_eq!(jobs.len(), 1);
        assert_ne!(jobs[0].id, lease.job_id);
        assert!(timeline(db, &jobs[0].id).await.is_empty());
        db.pause_run(&child.id).await.unwrap();
    }
    db.retry_dead_job(&lease.job_id).await.unwrap();
    let app = JobLoom::with_backend("retry", db.clone());
    app.register_job("fetch", |ctx, _| async move {
        assert!(ctx.step("x@v1", never::<bool>).await.unwrap());
        ExecutionResult::completed(None)
    })
    .unwrap();
    assert_eq!(app.run_once("default", 1).await.unwrap(), 1);
    assert_eq!(timeline(db, &lease.job_id).await[0].reused_attempt, Some(2));
}

/// Return cleaned identities so each live backend can inspect dependents.
pub async fn cleanup_steps(db: Store, peer: Store) -> Vec<String> {
    let lease = fresh(&db).await;
    let mut ids = vec![lease.job_id.clone()];
    steps(&db)
        .commit_step(&lease, "x@v1", "0", None)
        .await
        .unwrap();
    db.fail_or_retry(&lease, None, "dead".into(), None)
        .await
        .unwrap();
    let policy = RetentionPolicy {
        jobs_ms: 1,
        dead_ms: 1,
        ..Default::default()
    };
    sleep(std::time::Duration::from_millis(10)).await;
    let collector = db.clone();
    let id = lease.job_id.clone();
    let (report, replay) = race(
        async move {
            collector
                .retention_store()
                .unwrap()
                .cleanup(policy)
                .await
                .unwrap()
        },
        async move { peer.retry_dead_job(&id).await },
    )
    .await;
    if replay.is_ok() {
        assert_eq!(report.jobs, 0);
        assert_eq!(timeline(&db, &lease.job_id).await.len(), 1);
        db.cancel_job(&lease.job_id).await.unwrap();
    } else {
        error(replay, "not_found");
        assert_eq!(report.jobs, 1);
        assert!(!db.list_job_steps(&lease.job_id).await.unwrap().present);
    }
    db.submit_run(pair()).await.unwrap();
    for _ in 0..2 {
        let lease = first(&db).await.lease();
        steps(&db)
            .commit_step(&lease, "run@v1", "null", None)
            .await
            .unwrap();
        db.complete(&lease, None).await.unwrap();
        assert_eq!(timeline(&db, &lease.job_id).await.len(), 1);
        ids.push(lease.job_id);
    }
    sleep(std::time::Duration::from_millis(10)).await;
    let report = db.retention_store().unwrap().cleanup(policy).await.unwrap();
    assert_eq!(report.runs, 1);
    for id in &ids {
        let result = db.list_job_steps(id).await.unwrap();
        assert!(!result.present && result.steps.is_empty());
    }
    ids
}

pub async fn c86_step_execution_cutoff_and_cancel(f: Fixture) {
    let db = &f.store;
    db.enqueue(EnqueueRequest {
        execution_timeout_ms: Some(150),
        ..job()
    })
    .await
    .unwrap();
    let claim = first(db).await;
    let lease = claim.lease();
    db.heartbeat(&lease, 10_000, None).await.unwrap();
    f.reach(claim.attempt.execution_deadline.unwrap()).await;
    error(
        steps(db).commit_step(&lease, "late@v1", "0", None).await,
        "fencing_mismatch",
    );
    assert!(timeline(db, &lease.job_id).await.is_empty());
    let cancel = fresh(db).await;
    db.cancel_job(&cancel.job_id).await.unwrap();
    error(
        steps(db).commit_step(&cancel, "late@v1", "0", None).await,
        "fencing_mismatch",
    );

    let retained = Arc::new(std::sync::Mutex::new(None));
    let handler = retained.clone();
    let app = JobLoom::with_backend("worker", db.clone());
    app.register_job("fetch", move |ctx, _| {
        let handler = handler.clone();
        async move {
            *handler.lock().unwrap() = Some(ctx.clone());
            error(
                ctx.step("cancel@v1", || async {
                    ctx.cancellation.cancel();
                    Ok(1)
                })
                .await,
                "fencing_mismatch",
            );
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    let id = db.enqueue(job()).await.unwrap().job.id;
    app.run_once("default", 1).await.unwrap();
    let mut expired = retained.lock().unwrap().take().unwrap();
    expired.cancellation = CancellationToken::new();
    expired.job_id.clear();
    error(expired.report_phase("late").await, "fencing_mismatch");
    error(expired.set_phase("late").await, "fencing_mismatch");
    error(
        expired.step("cancel@v1", never::<()>).await,
        "fencing_mismatch",
    );
    assert!(timeline(db, &id).await.is_empty());
}
