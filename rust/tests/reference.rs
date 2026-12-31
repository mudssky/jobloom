//! SDK-specific regressions outside the common storage vectors.
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::{DateTime, Duration};
use jobloom::*;
use serde_json::json;

fn clocked() -> (Arc<MemoryBackend>, Arc<AtomicI64>) {
    let clock = Arc::new(AtomicI64::new(1_767_225_600_000));
    let observed = clock.clone();
    let backend = MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(observed.load(Ordering::SeqCst)).unwrap()
    });
    (Arc::new(backend), clock)
}

#[test]
fn identifiers_are_allowlisted_and_qualified_per_dialect() {
    let config = DatabaseNamingConfig {
        schema: Some("select".into()),
        table_prefix: "host_".into(),
    };
    let pg = config.postgres().unwrap();
    assert_eq!(pg.table("jobs").unwrap(), r#""select"."host_jobs""#);
    assert_eq!(
        pg.index("idx_jobs_claim").unwrap(),
        r#""idx_host_jobs_claim""#
    );
    assert_eq!(
        config.sqlite().unwrap().table("jobs").unwrap(),
        r#""host_jobs""#
    );
    assert!(pg.table("catalog").is_err());
    assert!(pg.index("without_kind").is_err());
    for bad in ["other.jobs", "9prefix", "quote'", "Host", &"x".repeat(41)] {
        let bad_prefix = DatabaseNamingConfig {
            table_prefix: bad.into(),
            ..Default::default()
        };
        assert!(bad_prefix.postgres().is_err());
        assert!(bad_prefix.sqlite().is_err());
    }
    let ignored = DatabaseNamingConfig {
        schema: Some("not a schema".into()),
        table_prefix: String::new(),
    };
    assert!(ignored.postgres().is_err());
    assert_eq!(
        ignored.sqlite().unwrap().table("jobs").unwrap(),
        r#""jobloom_jobs""#
    );
}

#[test]
fn retry_is_bounded_even_for_extreme_attempt_numbers() {
    let policy = RetryPolicy {
        base_delay_ms: 20,
        max_delay_ms: 100,
        jitter_ms: 4,
        ..Default::default()
    };
    assert!((40..=44).contains(&policy.compute_delay_ms(2)));
    assert_eq!(policy.compute_delay_ms(u32::MAX), 100);
    assert!(
        RetryPolicy {
            max_attempts: 0,
            ..policy
        }
        .validate()
        .is_err()
    );
}

#[tokio::test]
async fn serial_run_once_never_preclaims_and_propagates_rejected_completion() {
    let loom = JobLoom::memory();
    let backend = loom.backend().clone();
    loom.register_job("fetch", move |ctx, _| {
        let b = backend.clone();
        async move {
            let stats = b.queue_stats().await.unwrap();
            assert_eq!((stats[0].running, stats[0].pending), (1, 1));
            b.cancel_job(&ctx.job_id).await.unwrap();
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    for n in 0..2 {
        loom.enqueue("fetch", n).unwrap().send().await.unwrap();
    }
    assert_eq!(
        loom.run_once("default", 2).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    let stats = loom.backend().queue_stats().await.unwrap();
    assert_eq!(
        (stats[0].running, stats[0].pending, stats[0].cancelled),
        (0, 1, 1)
    );
}

#[tokio::test]
async fn registration_budget_override_and_phase_roundtrip() {
    let loom = JobLoom::memory();
    let handler = |ctx: JobContext, j: Job| async move {
        ctx.report_phase("reading").await.unwrap();
        let n = j.payload::<u64>().unwrap();
        ExecutionResult::completed(Some(json!(n + 1)))
    };
    loom.register_job_with_policy(
        "fetch",
        RetryPolicy {
            max_attempts: 1,
            ..Default::default()
        },
        handler,
    )
    .unwrap();
    assert_eq!(
        loom.register_job("fetch", handler).unwrap_err().code(),
        "already_exists"
    );
    let single = loom
        .enqueue("fetch", 40)
        .unwrap()
        .max_attempts(4)
        .send()
        .await
        .unwrap()
        .job;
    assert_eq!(single.max_attempts, 4);
    let run = loom
        .submit_run(SubmitRunRequest::new(
            "fetch",
            vec![SubmitRunItem::new(json!(41))],
        ))
        .await
        .unwrap();
    let batch = loom
        .backend()
        .list_jobs(JobFilter {
            run_id: Some(run.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(batch[0].max_attempts, 1);
    assert_eq!(loom.run_once("default", 4).await.unwrap(), 2);
    let result = loom.backend().get_job(&batch[0].id).await.unwrap();
    assert_eq!(result.result_json, Some(json!(42)));
    assert_eq!(result.phase.as_deref(), Some("reading"));
    assert_eq!(
        loom.rerun_failed(&run.id).await.unwrap_err().code(),
        "invalid_argument"
    );
}

#[tokio::test]
async fn receipt_survives_finalization_dedup_does_not() {
    let loom = JobLoom::memory();
    let request = || {
        loom.enqueue("fetch", json!({"tag":"音楽"}))
            .unwrap()
            .dedup_key("one")
            .submission_id("receipt1")
    };
    let first = request().send().await.unwrap();
    let conflicting = loom
        .enqueue("fetch", json!(42))
        .unwrap()
        .dedup_key("one")
        .submission_id("receipt2")
        .send()
        .await
        .unwrap_err();
    assert_eq!(conflicting.code(), "already_exists");
    let b = loom.backend();
    let c = b.claim(ClaimRequest::new("a")).await.unwrap().remove(0);
    b.complete(&c.lease(), None).await.unwrap();
    let fresh = loom
        .enqueue("fetch", 2)
        .unwrap()
        .dedup_key("one")
        .send()
        .await
        .unwrap();
    assert_ne!(first.job.id, fresh.job.id);
    let replay = request().send().await.unwrap();
    assert_eq!(replay.job.id, first.job.id);
    assert!(replay.deduplicated);
    assert_eq!(replay.job.status, JobStatus::Completed);
    let duplicate = EnqueueRequest {
        submission_id: Some("receipt1".into()),
        ..EnqueueRequest::new("fetch", json!(1))
    };
    let items = vec![EnqueueRequest::new("other", json!(1)), duplicate];
    assert_eq!(
        loom.enqueue_batch(items).await.unwrap_err().code(),
        "already_exists"
    );
    assert_eq!(b.list_jobs(JobFilter::default()).await.unwrap().len(), 2);
}

#[tokio::test]
async fn pagination_filters_before_limit_and_breaks_millisecond_ties() {
    let (b, _) = clocked();
    for kind in ["fetch", "fetch", "other", "fetch", "fetch"] {
        let j = b
            .enqueue(EnqueueRequest {
                dedup_key: Some(String::new()),
                ..EnqueueRequest::new(kind, json!({}))
            })
            .await
            .unwrap();
        assert!(!j.deduplicated);
        assert_eq!(j.job.dedup_key, None);
    }
    let mut filter = JobFilter {
        job_type: Some("fetch".into()),
        page: Page {
            limit: 2,
            before: None,
        },
        ..Default::default()
    };
    let first = b.list_jobs(filter.clone()).await.unwrap();
    assert_eq!(first.len(), 2);
    filter.page.before = Some(Cursor {
        before_ms: first[1].created_at.timestamp_millis(),
        before_id: first[1].id.clone(),
    });
    let second = b.list_jobs(filter.clone()).await.unwrap();
    assert_eq!(second.len(), 2);
    let combined = [first, second].concat();
    assert!(combined.windows(2).all(|pair| pair[0].id > pair[1].id));
    assert!(combined.iter().all(|j| j.job_type == "fetch"));
    filter.page.limit = 202;
    assert_eq!(
        b.list_jobs(filter).await.unwrap_err().code(),
        "invalid_argument"
    );
    assert_eq!(
        b.list_attempts("unknown", Page::default())
            .await
            .unwrap_err()
            .code(),
        "not_found"
    );
    assert!(
        b.list_attempts(&combined[0].id, Page::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        b.list_schedule_runs("missing", Page::default())
            .await
            .unwrap_err()
            .code(),
        "not_found"
    );
}

#[tokio::test]
async fn rejecting_invalid_input_never_mutates_storage() {
    let b = MemoryBackend::new();
    assert!(
        b.submit_run(SubmitRunRequest::new("fetch", vec![]))
            .await
            .is_err()
    );
    assert!(b.enqueue_batch(vec![]).await.is_err());
    assert!(
        b.upsert_schedule(ScheduleDef::every("s", 0), None)
            .await
            .is_err()
    );
    assert!(
        b.upsert_schedule(ScheduleDef::cron("s", "bad"), None)
            .await
            .is_err()
    );
    b.enqueue(EnqueueRequest::new("fetch", json!({})))
        .await
        .unwrap();
    for req in [
        ClaimRequest {
            limit: 0,
            ..ClaimRequest::new("w")
        },
        ClaimRequest {
            lease_duration_ms: 0,
            ..ClaimRequest::new("w")
        },
        ClaimRequest {
            lease_duration_ms: i64::MAX,
            ..ClaimRequest::new("w")
        },
    ] {
        assert_eq!(b.claim(req).await.unwrap_err().code(), "invalid_argument");
    }
    let none = ClaimRequest {
        accepted_job_types: Some(vec![]),
        ..ClaimRequest::new("w")
    };
    assert!(b.claim(none).await.unwrap().is_empty());
    assert_eq!(b.queue_stats().await.unwrap()[0].pending, 1);
    assert!(b.list_runs(RunFilter::default()).await.unwrap().is_empty());
    assert!(b.list_schedules().await.unwrap().is_empty());
}

#[tokio::test]
async fn replay_preserves_the_existing_run_slot_reservation() {
    let b = MemoryBackend::new();
    let req = SubmitRunRequest::new(
        "fetch",
        (0..3).map(|i| SubmitRunItem::new(json!(i))).collect(),
    );
    let run = b.submit_run(req).await.unwrap();
    let c = b.claim(ClaimRequest::new("w")).await.unwrap().remove(0);
    b.fail_or_retry(&c.lease(), None, "permanent".into(), None)
        .await
        .unwrap();
    let another = b.claim(ClaimRequest::new("w")).await.unwrap().remove(0);
    b.retry_dead_job(&c.job.id).await.unwrap();
    assert!(b.claim(ClaimRequest::new("w")).await.unwrap().is_empty());
    b.cancel_job(&another.job.id).await.unwrap();
    let next = b.claim(ClaimRequest::new("w")).await.unwrap().remove(0);
    assert_eq!(next.job.run_id.as_ref(), Some(&run.id));
    let after = b.cancel_run(&run.id).await.unwrap();
    assert_eq!(
        (
            after.cancelled_items,
            after.running_items,
            after.failed_items
        ),
        (3, 0, 0)
    );
}

#[tokio::test]
async fn schedule_replacement_is_a_revision_cas_and_manual_dispatch_is_independent() {
    let (b, clock) = clocked();
    let due = b.now().await.unwrap();
    let def = ScheduleDef::every("s", 60);
    let first = b.upsert_schedule(def.clone(), Some(due)).await.unwrap();
    let identical = b
        .upsert_schedule(def, Some(due + Duration::minutes(2)))
        .await
        .unwrap();
    assert_eq!(identical.next_run_at, Some(due));
    assert_eq!(first.revision, identical.revision);
    let replacement = b
        .upsert_schedule(ScheduleDef::every("s", 120), Some(due))
        .await
        .unwrap();
    assert!(replacement.revision > first.revision);
    let stale = ScheduleClaim::automatic(&first, "a", due + Duration::minutes(1));
    assert_eq!(
        b.claim_schedule_run(stale).await.unwrap_err().code(),
        "invalid_state_transition"
    );
    b.pause_schedule("s").await.unwrap();
    let tick = ScheduleClaim::automatic(&replacement, "a", due + Duration::minutes(2));
    assert!(b.claim_schedule_run(tick).await.is_err());
    let manual = b
        .claim_schedule_run(ScheduleClaim::manual("s", "a"))
        .await
        .unwrap();
    let mut other = manual.lease();
    other.instance_id = "b".into();
    assert_eq!(
        b.heartbeat_schedule_run(&other, 1000)
            .await
            .unwrap_err()
            .code(),
        "fencing_mismatch"
    );
    clock.fetch_add(30000, Ordering::SeqCst);
    assert!(
        b.heartbeat_schedule_run(&manual.lease(), 1000)
            .await
            .is_err()
    );
    b.rescue_schedule_leases().await.unwrap();
    let state = b.get_schedule("s").await.unwrap();
    assert_eq!(state.next_run_at, Some(due));
    let uninitialized = b
        .upsert_schedule(ScheduleDef::every("other", 60), None)
        .await
        .unwrap();
    assert!(
        b.claim_schedule_run(ScheduleClaim::automatic(
            &uninitialized,
            "a",
            due + Duration::minutes(1)
        ))
        .await
        .is_err()
    );
}

#[tokio::test]
async fn same_holder_reacquisition_does_not_validate_old_leader_proof() {
    let (b, clock) = clocked();
    let mut def = ScheduleDef::every("s", 60);
    def.mode = ScheduleMode::Leader;
    let due = b.now().await.unwrap();
    let schedule = b.upsert_schedule(def, Some(due)).await.unwrap();
    let old = b.try_acquire("scheduler", "a", 100).await.unwrap().unwrap();
    assert!(
        b.try_acquire("scheduler", "b", 500)
            .await
            .unwrap()
            .is_none()
    );
    clock.fetch_add(100, Ordering::SeqCst);
    let current = b.try_acquire("scheduler", "a", 500).await.unwrap().unwrap();
    assert!(current.generation > old.generation);
    assert!(b.renew(&old, 500).await.unwrap().is_none());
    assert!(!b.release(&old).await.unwrap());
    let mut req = ScheduleClaim::automatic(&schedule, "a", due + Duration::minutes(1));
    req.generation = Some(old.generation);
    assert_eq!(
        b.claim_schedule_run(req.clone()).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    req.generation = Some(current.generation);
    b.claim_schedule_run(req).await.unwrap();
    assert!(b.release(&current).await.unwrap());
    let new = b.try_acquire("scheduler", "a", 100).await.unwrap().unwrap();
    assert!(new.generation > current.generation);
}

#[tokio::test]
async fn standalone_cache_expires_at_exact_deadline() {
    let (b, clock) = clocked();
    let until = b.now().await.unwrap() + Duration::seconds(1);
    b.cache_set("v1:j", json!({"a":[1]}), Some(until))
        .await
        .unwrap();
    clock.fetch_add(999, Ordering::SeqCst);
    assert_eq!(b.cache_get("v1:j").await.unwrap(), Some(json!({"a":[1]})));
    clock.fetch_add(1, Ordering::SeqCst);
    assert_eq!(b.cache_get("v1:j").await.unwrap(), None);
}

#[tokio::test]
async fn schedule_facade_and_degraded_health() {
    let loom = JobLoom::memory();
    loom.register_schedule(ScheduleDef::every("s", 1800), || async {
        Ok(Some("done".into()))
    })
    .await
    .unwrap();
    let run = loom.trigger_schedule_now("s").await.unwrap();
    assert_eq!(run.trigger_source, TriggerSource::Manual);
    assert_eq!(run.status, ScheduleRunStatus::Completed);
    assert_eq!(run.summary.as_deref(), Some("done"));
    let local = JobLoom::with_backend("suite", Arc::new(MemoryBackend::as_redis_fallback("")));
    assert!(local.health().degraded);
    assert_eq!(
        local.health().backend_mode,
        BackendMode::RedisMemoryFallback
    );
}

#[test]
fn fencing_json_is_an_exact_canonical_decimal_string() {
    let lease = JobLease {
        job_id: "j".into(),
        attempt_id: "a".into(),
        fencing_token: 9_007_199_254_740_993,
    };
    let mut bytes = serde_json::to_value(&lease).unwrap();
    assert_eq!(bytes["fencing_token"], "9007199254740993");
    assert_eq!(
        serde_json::from_value::<JobLease>(bytes.clone()).unwrap(),
        lease
    );
    for invalid in [json!(9007199254740993_i64), json!("001"), json!("-1")] {
        bytes["fencing_token"] = invalid;
        assert!(serde_json::from_value::<JobLease>(bytes.clone()).is_err());
    }
}

#[tokio::test]
async fn storage_normalizes_submillisecond_inputs_and_preserves_trace_context() {
    let (b, _) = clocked();
    let t = b.now().await.unwrap();
    let trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let j = b
        .enqueue(EnqueueRequest {
            trace_parent: Some(trace.into()),
            run_at: Some(t + Duration::microseconds(900)),
            ..EnqueueRequest::new("fetch", json!({"label":"音楽","tags":[null,true]}))
        })
        .await
        .unwrap()
        .job;
    assert_eq!(j.run_at, t);
    let wire = serde_json::to_value(&j).unwrap();
    assert_eq!(wire["run_at"], "2026-01-01T00:00:00.000Z");
    let parsed: Job = serde_json::from_value(wire).unwrap();
    assert_eq!(parsed.trace_parent.as_deref(), Some(trace));
    assert_eq!(parsed.payload_json, j.payload_json);
    assert_eq!(parsed.fencing_token, 0);
    let config = RedisConfig {
        url: "REDACTED_SENTINEL".into(),
        ..Default::default()
    };
    assert!(!format!("{config:?}").contains("REDACTED_SENTINEL"));
}
