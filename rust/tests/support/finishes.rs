//! Real settlement paths, not a synthetic wrapper around complete().
use super::*;

fn finish() -> RunFinishPolicy {
    RunFinishPolicy {
        payload_json: r#"{"format":"brief"}"#.into(),
        ..RunFinishPolicy::new("reports", "summarize")
    }
}

fn request(items: Vec<SubmitRunItem>) -> SubmitRunRequest {
    SubmitRunRequest {
        on_finish: Some(finish()),
        ..SubmitRunRequest::new("fetch", items)
    }
}

fn single() -> SubmitRunRequest {
    request(vec![item("x", 1)])
}

async fn summaries(b: &Store, id: &str) -> Vec<RunFinish> {
    b.run_finish_store()
        .unwrap()
        .list_run_finishes(id)
        .await
        .unwrap()
        .finishes
}

async fn report(b: &Store) -> ClaimedJob {
    let mut jobs = b
        .claim(ClaimRequest {
            queue: "reports".into(),
            ..claim("observer", 1)
        })
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    jobs.pop().unwrap()
}

async fn sealed(b: &Store, id: &str, status: RunStatus, generation: i64) -> Job {
    let parent = b.get_run(id).await.unwrap();
    assert_eq!(
        (
            parent.status,
            parent.terminal_generation,
            parent.running_items
        ),
        (status, generation, 0)
    );
    let all = summaries(b, id).await;
    assert_eq!(all.len() as i64, generation.min(16));
    let row = &all[0];
    assert_eq!(
        (
            &*row.run_id,
            row.status,
            row.terminal_generation,
            row.outcome,
            row.job_status
        ),
        (
            id,
            status,
            generation,
            FinishOutcome::Enqueued,
            Some(JobStatus::Pending)
        )
    );
    assert_eq!(
        (
            row.total_items,
            row.completed_items,
            row.failed_items,
            row.cancelled_items,
            Some(row.finished_at)
        ),
        (
            parent.total_items,
            parent.completed_items,
            parent.failed_items,
            parent.cancelled_items,
            parent.finished_at
        )
    );
    let job = b.get_job(row.job_id.as_deref().unwrap()).await.unwrap();
    assert_eq!(job.id, format!("fin_{id}_{generation}"));
    assert_eq!(
        (
            &*job.queue,
            &*job.job_type,
            job.status,
            job.priority,
            job.max_attempts
        ),
        (
            "reports",
            "summarize",
            JobStatus::Pending,
            Priority::NORMAL,
            3
        )
    );
    assert_eq!(
        (job.created_at, job.run_at),
        (row.finished_at, row.finished_at)
    );
    assert!(
        job.run_id.is_none()
            && job.dedup_key.is_none()
            && job.submission_id.is_none()
            && job.trace_parent.is_none()
    );
    assert_eq!(
        job.payload_json,
        json!({"input":{"format":"brief"},"run":{
            "run_id":id,"terminal_generation":generation.to_string(),"status":status,"total_items":parent.total_items,
            "completed_items":parent.completed_items,"failed_items":parent.failed_items,"cancelled_items":parent.cancelled_items,
            "finished_at_ms":row.finished_at.timestamp_millis()
        }})
    );
    job
}

pub async fn c65_two_last_members_one_finish(f: Fixture) {
    let b = &f.store;
    let app = JobLoom::with_backend("owner", b.clone());
    let mut req = request(vec![item("x", 1), item("y", 0)]);
    req.run_concurrency = 2;
    error(app.submit_run(req.clone()).await, "forbidden");
    assert!(b.list_jobs(Default::default()).await.unwrap().is_empty());
    let producer = app
        .with_dispatch_policy("ns", |auth| {
            matches!(auth,DispatchAuthorization::Finish {
        namespace:"ns",task_type:"fetch",queue:"default",policy
    } if policy.queue=="reports" && policy.payload_json==finish().payload_json)
        })
        .unwrap();
    let run = producer.submit_run(req).await.unwrap();
    let x = first(b).await;
    let y = b.claim(claim("b", 1)).await.unwrap().remove(0);
    assert_eq!(
        (x.job.item_key.as_deref(), y.job.item_key.as_deref()),
        (Some("x"), Some("y"))
    );
    assert!(summaries(b, &run.id).await.is_empty());
    let (a, c, old) = (b.clone(), b.clone(), x.lease());
    let (l, r) = race(
        async move { a.complete(&x.lease(), None).await },
        async move { c.complete(&y.lease(), None).await },
    )
    .await;
    l.unwrap();
    r.unwrap();
    error(b.complete(&old, None).await, "fencing_mismatch");
    let job = sealed(b, &run.id, RunStatus::Completed, 1).await;
    let target = report(b).await;
    assert_eq!(target.job.id, job.id);
    b.fail_or_retry(&target.lease(), None, "report failed".into(), None)
        .await
        .unwrap();
    let row = &producer.list_run_finishes(&run.id).await.unwrap().finishes[0];
    assert_eq!(
        (row.status, row.completed_items, row.job_status),
        (RunStatus::Completed, 2, Some(JobStatus::Dead))
    );
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 3);
    assert_eq!(members(b, &run.id).await.len(), 2);
}

pub async fn c66_reopened_run_new_generation(f: Fixture) {
    let b = &f.store;
    let id = b.submit_run(single()).await.unwrap().id;
    let x = first(b).await;
    b.fail_or_retry(&x.lease(), None, "dead".into(), None)
        .await
        .unwrap();
    let before = sealed(b, &id, RunStatus::Failed, 1).await;
    let frozen = json!(summaries(b, &id).await[0]);
    for child in [
        b.rerun_failed(&id, None).await.unwrap(),
        b.clone_run(&id, None).await.unwrap(),
    ] {
        let done = b.cancel_run(&child.id).await.unwrap();
        assert_eq!(done.terminal_generation, 0);
        assert!(summaries(b, &child.id).await.is_empty());
    }
    f.advance(5).await;
    b.retry_dead_job(&x.job.id).await.unwrap();
    let reopened = b.get_run(&id).await.unwrap();
    assert_eq!(
        (
            reopened.status,
            reopened.finished_at,
            reopened.terminal_generation
        ),
        (RunStatus::Running, None, 1)
    );
    let again = first(b).await;
    assert_eq!(
        (again.job.id.as_str(), again.job.fencing_token),
        (x.job.id.as_str(), 2)
    );
    b.complete(&again.lease(), None).await.unwrap();
    let after = sealed(b, &id, RunStatus::Completed, 2).await;
    let rows = summaries(b, &id).await;
    assert_ne!(before.id, after.id);
    assert_eq!(json!(rows[1]), frozen);
    assert!(rows[0].finished_at > rows[1].finished_at);
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 5);
}

pub async fn c67_cancel_versus_last_completion(f: Fixture) {
    let b = &f.store;
    let mut count = 0;
    for order in ["complete", "cancel", "race"] {
        let mut req = single();
        req.on_finish.as_mut().unwrap().when = Some(vec![RunStatus::Cancelled]);
        let id = b.submit_run(req).await.unwrap().id;
        let live = first(b).await.lease();
        let (a, c, parent) = (b.clone(), b.clone(), id.clone());
        let complete = async move { a.complete(&live, None).await };
        let cancel = async move { c.cancel_run(&parent).await };
        let (done, stopped) = match order {
            "complete" => (complete.await, cancel.await),
            "cancel" => {
                let first = cancel.await;
                (complete.await, first)
            }
            _ => race(complete, cancel).await,
        };
        assert_ne!(done.is_ok(), stopped.is_ok());
        count += 1;
        if done.is_ok() {
            error(stopped, "invalid_state_transition");
            let all = summaries(b, &id).await;
            assert_eq!(all.len(), 1);
            let row = &all[0];
            assert_eq!(
                (
                    row.status,
                    row.outcome,
                    row.completed_items,
                    row.terminal_generation
                ),
                (RunStatus::Completed, FinishOutcome::Skipped, 1, 1)
            );
            assert!(row.job_id.is_none() && row.job_status.is_none());
            assert!(json!(row).get("job_id").is_none());
        } else {
            error(done, "fencing_mismatch");
            sealed(b, &id, RunStatus::Cancelled, 1).await;
            count += 1;
        }
        assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), count);
    }
    let mut multi = request(vec![item("x", 4), item("y", 2), item("z", 1), item("w", 0)]);
    multi.run_concurrency = 2;
    let parent = b.submit_run(multi).await.unwrap();
    b.complete(&first(b).await.lease(), None).await.unwrap();
    let active = b.claim(claim("actor", 2)).await.unwrap();
    assert_eq!(active.len(), 2);
    let final_run = b.cancel_run(&parent.id).await.unwrap();
    assert_eq!(
        (final_run.completed_items, final_run.cancelled_items),
        (1, 3)
    );
    sealed(b, &parent.id, RunStatus::Cancelled, 1).await;
    for claim in active {
        error(b.complete(&claim.lease(), None).await, "fencing_mismatch");
    }
}

pub async fn c68_expiry_rescue_and_member_cancel(f: Fixture) {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    let expiry = f.now().await + Duration::milliseconds(600);
    let y = SubmitRunItem {
        expires_at: Some(expiry),
        ..item("y", 1)
    };
    let mixed = b.submit_run(request(vec![item("x", 2), y])).await.unwrap();
    b.complete(&first(b).await.lease(), None).await.unwrap();
    b.pause_run(&mixed.id).await.unwrap();
    let mut req = request(vec![SubmitRunItem {
        execution_timeout_ms: Some(200),
        ..item("z", 1)
    }]);
    req.max_attempts = Some(1);
    let lost = b.submit_run(req).await.unwrap();
    let live = first(b).await;
    let cancelled = b.submit_run(single()).await.unwrap();
    let one = members(b, &cancelled.id).await.pop().unwrap();
    b.cancel_job(&one.id).await.unwrap();
    f.reach(expiry.max(live.attempt.execution_deadline.unwrap()))
        .await;
    assert_eq!(g.expire_jobs(1).await.unwrap(), 1);
    assert_eq!(b.rescue_expired_leases().await.unwrap().len(), 1);
    error(b.complete(&live.lease(), None).await, "fencing_mismatch");
    assert_eq!(g.expire_jobs(1).await.unwrap(), 0);
    assert!(b.rescue_expired_leases().await.unwrap().is_empty());
    for (run, status, failed, cancelled) in [
        (mixed, RunStatus::PartialFailed, 0, 1),
        (lost, RunStatus::Failed, 1, 0),
        (cancelled, RunStatus::Failed, 0, 1),
    ] {
        sealed(b, &run.id, status, 1).await;
        let row = &summaries(b, &run.id).await[0];
        assert_eq!((row.failed_items, row.cancelled_items), (failed, cancelled));
    }
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 7);
    let mut req = single();
    req.items[0].dedup_key = Some("owner".into());
    let by_key = b.submit_run(req).await.unwrap();
    let owner = g
        .get_job_by_dedup_key("default", "owner")
        .await
        .unwrap()
        .unwrap();
    g.cancel_by_dedup_key("default", "owner", &owner.id, 0)
        .await
        .unwrap();
    sealed(b, &by_key.id, RunStatus::Failed, 1).await;

    let mut budget = single();
    budget.max_attempts = Some(2);
    let exhausted = b.submit_run(budget).await.unwrap();
    for attempt in 1..=2 {
        let owner = first(b).await;
        let retry = f.now().await + Duration::milliseconds(20);
        let row = b
            .fail_or_retry(&owner.lease(), None, "retry".into(), Some(retry))
            .await
            .unwrap();
        if attempt == 1 {
            assert_eq!(row.status, JobStatus::RetryWait);
            assert!(summaries(b, &exhausted.id).await.is_empty());
            f.reach(retry).await;
        } else {
            assert_eq!(row.status, JobStatus::Dead);
        }
    }
    sealed(b, &exhausted.id, RunStatus::Failed, 1).await;

    async fn unexpected(_: JobContext, _: Job) -> ExecutionResult {
        panic!("cache hit must skip the handler")
    }
    let loom = JobLoom::with_backend("cache", b.clone());
    loom.register_job_with_options(
        "fetch",
        JobOptions {
            cache: CachePolicy {
                enabled: true,
                ttl_seconds: Some(60),
            },
            ..Default::default()
        },
        unexpected,
    )
    .unwrap();
    let mut cached = single();
    cached.items[0].cache_key = Some("hot".into());
    b.cache_store()
        .unwrap()
        .cache_set("hot", json!({"cached":1}), None)
        .await
        .unwrap();
    let hit = b.submit_run(cached).await.unwrap();
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    assert_eq!(
        members(b, &hit.id).await[0].result_json,
        Some(json!({"cached":1}))
    );
    sealed(b, &hit.id, RunStatus::Completed, 1).await;
    validate_targets(b).await;
}

async fn validate_targets(b: &Store) {
    let before = b.list_jobs(Default::default()).await.unwrap().len();
    for when in [
        vec![],
        vec![RunStatus::Pending],
        vec![RunStatus::Completed, RunStatus::Completed],
    ] {
        let mut req = single();
        req.on_finish.as_mut().unwrap().when = Some(when);
        error(b.submit_run(req).await, "invalid_argument");
    }
    for field in [
        "dedup_key",
        "submission_id",
        "on_finish",
        "expires_at",
        "cache_key",
    ] {
        let mut bad = json!(finish());
        bad[field] = json!("invalid");
        assert!(serde_json::from_value::<RunFinishPolicy>(bad).is_err());
    }
    let exact = format!(r#""{}aa""#, "雪".repeat(5460));
    assert_eq!(exact.len(), 16_384);
    let app = JobLoom::with_backend("target", b.clone())
        .with_dispatch_policy("ns", |_| true)
        .unwrap();
    for text in [format!("{exact} "), "{".into()] {
        let mut req = single();
        req.on_finish.as_mut().unwrap().payload_json = text.clone();
        error(b.submit_run(req).await, "invalid_argument");
        let target = EnqueueTarget {
            payload_json: text,
            ..EnqueueTarget::new("bulk", "fetch")
        };
        error(
            app.declare_schedule(ScheduleDef::every("invalid", 60), target, 0)
                .await,
            "invalid_argument",
        );
    }
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), before);
    assert!(b.list_schedules().await.unwrap().is_empty());
    let mut req = single();
    req.on_finish.as_mut().unwrap().payload_json = exact.clone();
    let id = app.submit_run(req).await.unwrap().id;
    b.cancel_run(&id).await.unwrap();
    let target = EnqueueTarget {
        payload_json: exact,
        ..EnqueueTarget::new("bulk", "fetch")
    };
    app.declare_schedule(ScheduleDef::every("exact", 60), target, 0)
        .await
        .unwrap();
    let receipt = app
        .dispatch_schedule_now("exact", 1, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .await
        .unwrap();
    let report_id = summaries(b, &id).await.remove(0).job_id.unwrap();
    let input = b.get_job(&report_id).await.unwrap().payload_json;
    assert_eq!(
        input["input"],
        b.get_job(&receipt.job_id).await.unwrap().payload_json
    );
    assert_eq!(input["input"].as_str().unwrap().len(), 16_382);
}

pub async fn c69_finish_retention_and_large_generation(f: Fixture) {
    // Exercise real state changes including the first trim. The test-only
    // authority seeds in backend::finish_tests cover 2^53 and i64::MAX.
    let b = &f.store;
    let id = b.submit_run(single()).await.unwrap().id;
    let mut ids = std::collections::HashSet::new();
    for generation in 1..=17 {
        let work = first(b).await;
        if generation < 17 {
            b.fail_or_retry(&work.lease(), None, "retry".into(), None)
                .await
                .unwrap();
            let job = sealed(b, &id, RunStatus::Failed, generation).await;
            assert!(ids.insert(job.id));
            b.retry_dead_job(&work.job.id).await.unwrap();
        } else {
            b.complete(&work.lease(), None).await.unwrap();
            assert!(ids.insert(sealed(b, &id, RunStatus::Completed, generation).await.id));
        }
        if generation == 2 {
            // Cleaning a standalone Job cannot alter a reopened source.
            let old = report(b).await;
            b.complete(&old.lease(), None).await.unwrap();
            f.advance(5).await;
            let deleted = b
                .retention_store()
                .unwrap()
                .cleanup(RetentionPolicy {
                    jobs_ms: 1,
                    limit: 1,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!((deleted.runs, deleted.jobs), (0, 1));
            let rows = summaries(b, &id).await;
            let tomb = rows
                .iter()
                .find(|r| r.job_id.as_ref() == Some(&old.job.id))
                .unwrap();
            assert_eq!(tomb.job_status, None);
            assert!(json!(tomb)["job_status"].is_null());
            ids.remove(&old.job.id);
        }
    }
    let history = b
        .run_finish_store()
        .unwrap()
        .list_run_finishes(&id)
        .await
        .unwrap();
    assert!(history.truncated);
    assert_eq!(history.finishes.last().unwrap().terminal_generation, 2);
    f.advance(5).await;
    let deleted = b
        .retention_store()
        .unwrap()
        .cleanup(RetentionPolicy {
            jobs_ms: 1,
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!((deleted.runs, deleted.jobs), (1, 1));
    error(b.get_run(&id).await, "not_found");
    error(
        b.run_finish_store().unwrap().list_run_finishes(&id).await,
        "not_found",
    );
    for _ in 0..16 {
        let target = report(b).await;
        assert!(ids.remove(&target.job.id));
        assert_eq!(target.job.payload_json["run"]["run_id"], id);
        b.complete(&target.lease(), None).await.unwrap();
    }
    assert!(ids.is_empty());
    assert!(
        b.claim(ClaimRequest {
            queue: "reports".into(),
            ..claim("reader", 1)
        })
        .await
        .unwrap()
        .is_empty()
    );
}
