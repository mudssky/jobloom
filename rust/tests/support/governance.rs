//! Exercise the same commands against each real authority. Only Memory
//! advances a deterministic clock; live stores use their own timestamps.
use super::*;

fn queue_claim(queue: &str, limit: usize) -> ClaimRequest {
    ClaimRequest {
        queue: queue.into(),
        limit,
        ..ClaimRequest::new("a")
    }
}

fn resource(queue: &str, key: &str, priority: i32) -> EnqueueRequest {
    EnqueueRequest {
        queue: queue.into(),
        concurrency_key: Some(key.into()),
        priority: Priority(priority),
        ..job()
    }
}

pub async fn c40_queue_and_type_intersection(f: Fixture) {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    error(g.pause_queue("").await, "invalid_argument");
    error(g.pause_job_type("bulk", "").await, "invalid_argument");
    assert!(g.pause_queue("bulk").await.unwrap().paused);
    g.pause_job_type("bulk", "fetch").await.unwrap();
    let before = b.list_queue_pauses(Default::default()).await.unwrap();
    assert_eq!(before.len(), 2);
    f.advance(2).await;
    g.pause_queue("bulk").await.unwrap();
    let filter = QueuePauseFilter {
        queue: Some("bulk".into()),
        ..Default::default()
    };
    assert_eq!(b.list_queue_pauses(filter).await.unwrap(), before);
    let j = b
        .enqueue(EnqueueRequest {
            queue: "bulk".into(),
            ..job()
        })
        .await
        .unwrap()
        .job;
    let k = b
        .enqueue(EnqueueRequest {
            queue: "bulk".into(),
            job_type: "index".into(),
            ..job()
        })
        .await
        .unwrap()
        .job;
    let live = b
        .enqueue(EnqueueRequest {
            queue: "live".into(),
            ..job()
        })
        .await
        .unwrap()
        .job;
    let mut run = SubmitRunRequest::new("fetch", vec![item("m", 30)]);
    run.queue = "bulk".into();
    let parent = b.submit_run(run).await.unwrap();
    b.pause_run(&parent.id).await.unwrap();
    assert!(b.claim(queue_claim("bulk", 1)).await.unwrap().is_empty());
    assert_eq!(
        b.claim(queue_claim("live", 1)).await.unwrap()[0].job.id,
        live.id
    );
    for _ in 0..2 {
        assert!(!g.resume_queue("bulk").await.unwrap().paused);
    }
    let other = b.claim(queue_claim("bulk", 3)).await.unwrap();
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].job.id, k.id);
    g.resume_job_type("bulk", "fetch").await.unwrap();
    let mut selected = b.claim(queue_claim("bulk", 2)).await.unwrap();
    assert_eq!(selected.len(), 1);
    let owner = selected.pop().unwrap();
    assert_eq!(owner.job.id, j.id);
    g.pause_queue("bulk").await.unwrap();
    let after = b.list_queue_pauses(Default::default()).await.unwrap();
    assert!(!before.iter().any(|p| p.id == after[0].id));
    b.heartbeat(&owner.lease(), 1000, None).await.unwrap();
    assert_eq!(b.complete(&owner.lease(), None).await.unwrap().attempts, 1);
    g.resume_queue("bulk").await.unwrap();
    assert!(
        b.list_queue_pauses(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(members(b, &parent.id).await[0].attempts, 0);
    let run = b.get_run(&parent.id).await.unwrap();
    assert_eq!(
        (run.control_status, run.running_items),
        (RunControlStatus::Paused, 0)
    );
}

pub async fn c41_pause_claim_serialization(f: Fixture) {
    let b = &f.store;
    let j = b
        .enqueue(EnqueueRequest {
            priority: Priority::HIGH,
            ..job()
        })
        .await
        .unwrap()
        .job;
    let k = b.enqueue(job()).await.unwrap().job;
    let (a, c) = (b.clone(), b.clone());
    let (claims, pause) = race(async move { a.claim(claim("a", 1)).await }, async move {
        c.governance_store().unwrap().pause_queue("default").await
    })
    .await;
    assert!(pause.unwrap().paused);
    assert!(b.claim(claim("b", 2)).await.unwrap().is_empty());
    let claims = claims.unwrap();
    let row = b.get_job(&j.id).await.unwrap();
    if claims.is_empty() {
        assert_eq!((row.status, row.attempts), (JobStatus::Pending, 0));
    } else {
        assert_eq!(claims[0].job.id, j.id);
        assert_eq!(
            (row.status, row.attempts, row.locked_by.as_deref()),
            (JobStatus::Running, 1, Some("a"))
        );
    }
    let lower = b.get_job(&k.id).await.unwrap();
    assert_eq!((lower.status, lower.attempts), (JobStatus::Pending, 0));
}

#[path = "claim_windows.rs"]
mod claim_windows;

async fn seed_window(b: &Store, queue: &str, jobs: Vec<EnqueueRequest>, run: bool) {
    if run {
        let mut req = SubmitRunRequest::new(
            "fetch",
            jobs.into_iter()
                .map(|job| SubmitRunItem {
                    concurrency_key: job.concurrency_key,
                    priority: Some(job.priority),
                    ..SubmitRunItem::new(json!({}))
                })
                .collect(),
        );
        req.queue = queue.to_owned();
        b.submit_run(req).await.unwrap();
    } else {
        b.enqueue_batch(jobs).await.unwrap();
    }
}

async fn window(f: &Fixture, n: usize, calls: usize, run: bool, cooldown: bool) {
    let b = &f.store;
    let queue = format!("q_{n}_{run}_{cooldown}");
    let mut jobs = vec![resource(&queue, "A", 10); n];
    jobs.push(resource(&queue, "B", 0));
    if n == 513 {
        // More distinct streams than the bounded SQL key-discovery budget.
        // A partial list of heads must not outrank the first eligible B.
        jobs.extend((0..200).map(|i| resource(&queue, &format!("tail_{i}"), -10)));
    }
    seed_window(b, &queue, jobs, run).await;
    let mut holder = None;
    let mut until = None;
    if cooldown {
        until = Some(
            b.governance_store()
                .unwrap()
                .cooldown_resource("A", 500)
                .await
                .unwrap(),
        );
    } else {
        b.enqueue(resource("other", "A", 0)).await.unwrap();
        holder = b.claim(queue_claim("other", 1)).await.unwrap().pop();
        assert!(holder.is_some());
    }
    let req = queue_claim(&queue, 1);
    let mut winner = None;
    for _ in 0..calls {
        let mut rows = b.claim(req.clone()).await.unwrap();
        assert!(rows.len() <= 1);
        if !rows.is_empty() {
            winner = rows.pop();
            break;
        }
    }
    let winner = winner.unwrap_or_else(|| panic!("blocked prefix of {n} in {queue} hid B"));
    assert_eq!(winner.job.concurrency_key.as_deref(), Some("B"));
    b.complete(&winner.lease(), None).await.unwrap();
    // Leave a lower-priority B waiting: a continuation must not bypass A
    // when the gate reopens on the very next claim.
    b.enqueue(resource(&queue, "B", -1)).await.unwrap();
    if let Some(owner) = holder {
        b.complete(&owner.lease(), None).await.unwrap();
    }
    if let Some(at) = until {
        f.reach(at).await;
    }
    let head = b.claim(req).await.unwrap().pop().unwrap();
    assert_eq!(head.job.concurrency_key.as_deref(), Some("A"));
    assert_eq!(head.job.attempts, 1);
    b.complete(&head.lease(), None).await.unwrap();
}

pub async fn c42_bounded_key_progress(f: Fixture) {
    let raw = std::fs::read("../spec/v1/conformance/claim-windows.json").unwrap();
    let windows: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    f.store
        .set_resource_limit(ResourceLimitRequest::new("A").max_concurrency(1))
        .await
        .unwrap();
    for run in [false, true] {
        for bound in windows["windows"].as_array().unwrap() {
            window(
                &f,
                bound["blocked_count"].as_u64().unwrap() as usize,
                bound["max_calls"].as_u64().unwrap() as usize,
                run,
                false,
            )
            .await;
        }
        // More than one entire candidate budget, independent of the shared vectors.
        window(&f, 513, 9, run, false).await;
        window(&f, 513, 9, run, true).await;
    }

    // Reopen *during* continuation, not just after B was reached. The
    // next call must return the exact highest-priority A.
    let b = &f.store;
    b.enqueue(resource("other", "A", 0)).await.unwrap();
    let held = b
        .claim(queue_claim("other", 1))
        .await
        .unwrap()
        .pop()
        .unwrap();
    let mut batch = vec![resource("mid_scan", "A", 10); 513];
    batch[0].priority = Priority::URGENT;
    batch.push(resource("mid_scan", "B", 0));
    batch.extend((0..200).map(|n| resource("mid_scan", &format!("cold_{n}"), -10)));
    let expected = b.enqueue_batch(batch).await.unwrap()[0].id.clone();
    let req = ClaimRequest {
        accepted_job_types: Some(vec!["fetch".into()]),
        ..queue_claim("mid_scan", 1)
    };
    if let Some(winner) = b.claim(req.clone()).await.unwrap().pop() {
        // An indexed exclusion may have reached B on the first pass.
        assert_eq!(winner.job.concurrency_key.as_deref(), Some("B"));
        b.complete(&winner.lease(), None).await.unwrap();
    }
    b.complete(&held.lease(), None).await.unwrap();
    let top = b.claim(req).await.unwrap().remove(0);
    assert_eq!(top.job.id, expected);
    b.complete(&top.lease(), None).await.unwrap();
    claim_windows::mixed_and_reopened(&f, windows).await;
}

pub async fn c43_resource_limit_replacement(f: Fixture) {
    let b = &f.store;
    let jobs = b
        .enqueue_batch((1..=4).rev().map(|p| resource("default", "A", p)).collect())
        .await
        .unwrap();
    for round in 0..2 {
        b.set_resource_limit(ResourceLimitRequest::new("A").min_interval_ms(60_000))
            .await
            .unwrap();
        let owner = first(b).await;
        assert_eq!(owner.job.id, jobs[2 * round].id);
        b.complete(&owner.lease(), None).await.unwrap();
        let row = b
            .set_resource_limit(ResourceLimitRequest::new("A").min_interval_ms(1))
            .await
            .unwrap();
        assert_eq!(
            row.next_allowed_at,
            Some(owner.attempt.started_at + Duration::seconds(60))
        );
        assert!(b.claim(claim("a", 1)).await.unwrap().is_empty());
        let limit = ResourceLimitRequest::new("A");
        let replacement = if round == 0 {
            limit.max_concurrency(2)
        } else {
            limit.min_interval_ms(0)
        };
        assert!(
            b.set_resource_limit(replacement)
                .await
                .unwrap()
                .next_allowed_at
                .is_none()
        );
        let next = first(b).await;
        assert_eq!(next.job.id, jobs[2 * round + 1].id);
        b.complete(&next.lease(), None).await.unwrap();
        assert!(
            b.get_resource_limit("A")
                .await
                .unwrap()
                .unwrap()
                .next_allowed_at
                .is_none()
        );
    }
}

pub async fn c44_explicit_cooldown(f: Fixture) {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    let jobs = b
        .enqueue_batch(vec![
            resource("default", "A", 10),
            resource("default", "A", 9),
            resource("default", "B", 0),
        ])
        .await
        .unwrap();
    error(g.cooldown_resource("A", 500).await, "not_found");
    error(g.cooldown_resource("", 500).await, "invalid_argument");
    b.set_resource_limit(ResourceLimitRequest::new("A").max_concurrency(2))
        .await
        .unwrap();
    for delay in [-1, 0, 86_400_001] {
        error(g.cooldown_resource("A", delay).await, "invalid_argument");
    }
    let start = f.now().await;
    let initial = g.cooldown_resource("A", 500).await.unwrap();
    assert!(initial >= start + Duration::milliseconds(500));
    assert_eq!(g.cooldown_resource("A", 20).await.unwrap(), initial);
    let until = g.cooldown_resource("A", 998).await.unwrap();
    assert!(until > initial);
    let row = b
        .set_resource_limit(ResourceLimitRequest::new("A").min_interval_ms(0))
        .await
        .unwrap();
    assert_eq!(row.cooldown_until, Some(until));
    error(
        b.delete_resource_limit("A").await,
        "invalid_state_transition",
    );
    assert_eq!(first(b).await.job.id, jobs[2].id);
    if f.clock.is_some() {
        f.reach(until - Duration::milliseconds(1)).await;
    }
    assert!(b.claim(claim("a", 1)).await.unwrap().is_empty());
    f.reach(until).await;
    b.set_resource_limit(ResourceLimitRequest::new("A").min_interval_ms(60_000))
        .await
        .unwrap();
    let owner = first(b).await;
    assert_eq!(owner.job.id, jobs[0].id);
    let retry = f.now().await + Duration::seconds(60);
    b.fail_or_retry(&owner.lease(), None, "busy".into(), Some(retry))
        .await
        .unwrap();
    let short = g.cooldown_resource("A", 10).await.unwrap();
    f.reach(short).await;
    assert!(b.claim(claim("a", 1)).await.unwrap().is_empty());
    assert!(b.delete_resource_limit("A").await.unwrap());
    let fresh = b
        .set_resource_limit(ResourceLimitRequest::new("A").max_concurrency(1))
        .await
        .unwrap();
    assert_eq!((fresh.next_allowed_at, fresh.cooldown_until), (None, None));
    assert_eq!(first(b).await.job.id, jobs[1].id);
    assert_eq!(b.get_job(&owner.job.id).await.unwrap().run_at, retry);
}

pub async fn c45_attempt_deadline(f: Fixture) {
    let b = &f.store;
    let span = if f.clock.is_some() { 50 } else { 600 };
    let jobs = b
        .enqueue_batch(vec![
            EnqueueRequest {
                priority: Priority(3),
                max_attempts: 2,
                execution_timeout_ms: Some(span),
                cache_key: Some("result_v1".into()),
                ..job()
            },
            EnqueueRequest {
                priority: Priority(2),
                max_attempts: 1,
                execution_timeout_ms: Some(span),
                ..job()
            },
            EnqueueRequest {
                priority: Priority(1),
                max_attempts: 1,
                execution_timeout_ms: Some(span * 3 / 5),
                ..job()
            },
        ])
        .await
        .unwrap();
    let mut owners = Vec::new();
    for ms in [span / 2, span, span * 2 / 5] {
        let req = ClaimRequest {
            lease_duration_ms: ms,
            ..claim("a", 1)
        };
        owners.push(b.claim(req).await.unwrap().pop().unwrap());
    }
    let lease = owners[0].lease();
    let bound = owners[0].attempt.started_at + Duration::milliseconds(span);
    assert_eq!(owners[0].attempt.execution_deadline, Some(bound));
    f.advance(10).await;
    b.heartbeat(&lease, 30_000, Some("working".into()))
        .await
        .unwrap();
    assert_eq!(
        b.get_job(&lease.job_id).await.unwrap().locked_until,
        Some(bound)
    );
    let at = owners
        .iter()
        .filter_map(|c| c.attempt.execution_deadline)
        .max()
        .unwrap();
    f.reach(at).await;
    let gate = Arc::new(Barrier::new(5));
    let mut tasks = tokio::task::JoinSet::new();
    for op in 0..5 {
        let (b, gate, lease) = (b.clone(), gate.clone(), lease.clone());
        tasks.spawn(async move {
            gate.wait().await;
            match op {
                0 => error(b.heartbeat(&lease, 1000, None).await, "fencing_mismatch"),
                1 => error(
                    b.complete(&lease, Some(json!({"late":true}))).await,
                    "fencing_mismatch",
                ),
                2 => error(
                    b.fail_or_retry(&lease, None, "late".into(), None).await,
                    "fencing_mismatch",
                ),
                3 => error(
                    b.fail_or_retry(&lease, None, "late".into(), Some(at)).await,
                    "fencing_mismatch",
                ),
                _ => return b.rescue_expired_leases().await.unwrap().len(),
            }
            0
        });
    }
    let mut rescued = tasks.join_all().await.into_iter().sum::<usize>();
    rescued += b.rescue_expired_leases().await.unwrap().len();
    assert_eq!(rescued, 3);
    assert!(b.rescue_expired_leases().await.unwrap().is_empty());
    for (i, job) in jobs.iter().enumerate() {
        let attempts = history(b, &job.id).await;
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].status, AttemptStatus::Lost);
        assert_eq!(
            attempts[0].error_code.as_deref(),
            Some(if i == 2 {
                "lease_expired"
            } else {
                "execution_timeout"
            })
        );
        let lost = b.get_job(&job.id).await.unwrap();
        assert_eq!(
            lost.status,
            if i == 0 {
                JobStatus::RetryWait
            } else {
                JobStatus::Dead
            }
        );
        assert!(lost.result_json.is_none());
    }
    assert!(
        b.cache_store()
            .unwrap()
            .cache_get("result_v1")
            .await
            .unwrap()
            .is_none()
    );
    f.advance(1).await;
    let next = first(b).await;
    assert_eq!((next.job.attempts, next.job.fencing_token), (2, 2));
    assert_eq!(
        next.job.locked_until,
        Some(next.attempt.started_at + Duration::milliseconds(span))
    );
    assert_ne!(next.attempt.execution_deadline, Some(bound));
}

pub async fn c46_expiry_without_consumers(f: Fixture) {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    g.pause_queue("default").await.unwrap();
    let now = f.now().await;
    for timeout in [0, 86_400_001] {
        error(
            b.enqueue(EnqueueRequest {
                execution_timeout_ms: Some(timeout),
                ..job()
            })
            .await,
            "invalid_argument",
        );
    }
    let future = now + Duration::seconds(5);
    let invalid = EnqueueRequest {
        run_at: Some(future),
        expires_at: Some(future),
        ..job()
    };
    error(
        b.enqueue_batch(vec![job(), invalid]).await,
        "invalid_argument",
    );
    let elapsed = SubmitRunItem {
        expires_at: Some(now),
        ..item("bad", 1)
    };
    error(
        b.submit_run(SubmitRunRequest::new("fetch", vec![item("ok", 2), elapsed]))
            .await,
        "invalid_argument",
    );
    assert!(b.list_jobs(Default::default()).await.unwrap().is_empty());
    assert!(b.list_runs(Default::default()).await.unwrap().is_empty());
    let now = f.now().await;
    let expiry = now + Duration::milliseconds(if f.clock.is_some() { 100 } else { 500 });
    let req = EnqueueRequest {
        run_at: Some(now + Duration::milliseconds(50)),
        expires_at: Some(expiry),
        submission_id: Some("rec".into()),
        ..keyed("shared")
    };
    let j = b.enqueue(req.clone()).await.unwrap().job;
    let end = expiry + Duration::milliseconds(10);
    let member = SubmitRunItem {
        expires_at: Some(end),
        execution_timeout_ms: Some(25),
        ..item("m", 1)
    };
    let parent = b
        .submit_run(SubmitRunRequest::new("fetch", vec![member]))
        .await
        .unwrap();
    b.pause_run(&parent.id).await.unwrap();
    let child = b.clone_run(&parent.id, None).await.unwrap();
    let clone = &members(b, &child.id).await[0];
    assert_eq!(
        (clone.expires_at, clone.execution_timeout_ms),
        (Some(end), Some(25))
    );
    b.cancel_run(&child.id).await.unwrap();
    if f.clock.is_some() {
        f.reach(expiry - Duration::milliseconds(1)).await;
    }
    assert_eq!(g.expire_jobs(1).await.unwrap(), 0);
    f.reach(end).await;
    let duplicate = b
        .enqueue(EnqueueRequest {
            priority: Priority::HIGH,
            ..keyed("shared")
        })
        .await
        .unwrap();
    assert!(duplicate.deduplicated && !duplicate.priority_bumped);
    assert_eq!(duplicate.job.id, j.id);
    error(g.expire_jobs(0).await, "invalid_argument");
    error(g.expire_jobs(65).await, "invalid_argument");
    assert_eq!(g.expire_jobs(1).await.unwrap(), 1);
    let row = b.get_job(&j.id).await.unwrap();
    assert_eq!(
        (row.status, row.attempts, row.last_error_code.as_deref()),
        (JobStatus::Cancelled, 0, Some("job_expired"))
    );
    assert!(row.finished_at.is_some());
    assert!(history(b, &j.id).await.is_empty());
    assert_eq!(g.expire_jobs(1).await.unwrap(), 1);
    assert_eq!(g.expire_jobs(1).await.unwrap(), 0);
    let member = &members(b, &parent.id).await[0];
    assert_eq!(
        (
            member.status,
            member.attempts,
            member.last_error_code.as_deref()
        ),
        (JobStatus::Cancelled, 0, Some("job_expired"))
    );
    let run = b.get_run(&parent.id).await.unwrap();
    assert_eq!(
        (
            run.status,
            run.cancelled_items,
            run.failed_items,
            run.running_items
        ),
        (RunStatus::Failed, 1, 0, 0)
    );
    error(b.clone_run(&run.id, None).await, "invalid_state_transition");
    assert!(
        b.preview_dead_jobs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    let receipt = b.enqueue(req).await.unwrap();
    assert!(receipt.deduplicated);
    assert_eq!(receipt.job.id, j.id);
    assert!(!b.enqueue(keyed("shared")).await.unwrap().deduplicated);
}

pub async fn c47_running_expiry(f: Fixture) {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    let span = if f.clock.is_some() { 50 } else { 500 };
    let at = f.now().await + Duration::milliseconds(span);
    let jobs = b
        .enqueue_batch(
            (0..=3)
                .rev()
                .map(|priority| EnqueueRequest {
                    priority: Priority(priority),
                    expires_at: Some(at),
                    execution_timeout_ms: (priority == 1).then_some(span),
                    ..job()
                })
                .collect(),
        )
        .await
        .unwrap();
    let finish = first(b).await;
    let retry = first(b).await;
    let lost = first(b).await;
    f.reach(lost.attempt.execution_deadline.unwrap()).await;
    assert!(b.claim(claim("b", 1)).await.unwrap().is_empty());
    b.heartbeat(&finish.lease(), 1000, None).await.unwrap();
    b.fail_or_retry(
        &retry.lease(),
        Some("remote_busy".into()),
        "busy".into(),
        Some(at + Duration::seconds(1)),
    )
    .await
    .unwrap();
    assert_eq!(
        b.rescue_expired_leases().await.unwrap(),
        std::slice::from_ref(&lost.job.id)
    );
    assert_eq!(
        b.complete(&finish.lease(), None).await.unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(g.expire_jobs(16).await.unwrap(), 1);
    for (idx, j) in jobs.iter().enumerate().skip(1) {
        let row = b.get_job(&j.id).await.unwrap();
        assert_eq!(
            (row.status, row.last_error_code.as_deref()),
            (JobStatus::Cancelled, Some("job_expired"))
        );
        assert_eq!(row.attempts, u32::from(idx != 3));
    }
    let failed = &history(b, &retry.job.id).await[0];
    assert_eq!(
        (failed.status, failed.error_code.as_deref()),
        (AttemptStatus::Failed, Some("remote_busy"))
    );
    let timed_out = &history(b, &lost.job.id).await[0];
    assert_eq!(
        (timed_out.status, timed_out.error_code.as_deref()),
        (AttemptStatus::Lost, Some("execution_timeout"))
    );
    assert!(
        b.preview_dead_jobs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );

    // A retry scheduled beyond expiry waits for settlement; it never
    // starts early just because its requested time lies outside the window.
    let end = f.now().await + Duration::milliseconds(300);
    b.enqueue(EnqueueRequest {
        expires_at: Some(end),
        ..job()
    })
    .await
    .unwrap();
    let late = first(b).await;
    let retry_at = end + Duration::hours(1);
    let delayed = b
        .fail_or_retry(&late.lease(), None, "later".into(), Some(retry_at))
        .await
        .unwrap();
    assert_eq!(
        (delayed.status, delayed.run_at),
        (JobStatus::RetryWait, retry_at)
    );
    assert_eq!(g.expire_jobs(1).await.unwrap(), 0);
    f.reach(end).await;
    assert_eq!(g.expire_jobs(1).await.unwrap(), 1);
    let expired = b.get_job(&delayed.id).await.unwrap();
    assert_eq!(
        (expired.status, expired.attempts),
        (JobStatus::Cancelled, 1)
    );
    assert_eq!(
        history(b, &delayed.id).await[0].status,
        AttemptStatus::Retry
    );

    // Exhaustion takes precedence over expiry. Neither the legacy retry nor
    // confirmed replay is allowed to implicitly extend the expired input.
    let at = f.now().await + Duration::milliseconds(300);
    b.enqueue(EnqueueRequest {
        max_attempts: 1,
        expires_at: Some(at),
        ..job()
    })
    .await
    .unwrap();
    let owner = first(b).await;
    f.reach(at).await;
    let dead = b
        .fail_or_retry(&owner.lease(), None, "exhausted".into(), Some(at))
        .await
        .unwrap();
    assert_eq!(dead.status, JobStatus::Dead);
    error(b.retry_dead_job(&dead.id).await, "invalid_state_transition");
    error(
        g.retry_confirmed(&ReplayTarget {
            id: dead.id,
            fencing_token: dead.fencing_token,
        })
        .await,
        "invalid_state_transition",
    );
}

pub async fn c48_conditional_key_cancel(f: Fixture) {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    b.enqueue(keyed("shared")).await.unwrap();
    let old = g
        .get_job_by_dedup_key("default", "shared")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.fencing_token, 0);
    error(
        g.get_job_by_dedup_key("", "shared").await,
        "invalid_argument",
    );
    error(
        g.get_job_by_dedup_key("default", "").await,
        "invalid_argument",
    );
    assert!(
        g.get_job_by_dedup_key("other", "shared")
            .await
            .unwrap()
            .is_none()
    );
    let owner = first(b).await;
    error(
        g.cancel_by_dedup_key("default", "shared", &old.id, 0).await,
        "invalid_state_transition",
    );
    b.complete(&owner.lease(), None).await.unwrap();
    error(
        g.cancel_by_dedup_key("default", "shared", &old.id, 1).await,
        "not_found",
    );
    let fresh = b.enqueue(keyed("shared")).await.unwrap().job;
    error(
        g.cancel_by_dedup_key("default", "shared", &old.id, 0).await,
        "invalid_state_transition",
    );
    let current = g
        .get_job_by_dedup_key("default", "shared")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.id, fresh.id);
    let cancelled = g
        .cancel_by_dedup_key("default", "shared", &fresh.id, 0)
        .await
        .unwrap();
    assert_eq!(
        (cancelled.status, cancelled.attempts),
        (JobStatus::Cancelled, 0)
    );
    assert!(
        g.get_job_by_dedup_key("default", "shared")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        b.get_job(&old.id).await.unwrap().status,
        JobStatus::Completed
    );

    // A matching proof can cancel a running Run member too, exactly once.
    let input = SubmitRunItem {
        dedup_key: Some("shared".into()),
        ..item("m", 1)
    };
    let run = b
        .submit_run(SubmitRunRequest::new("fetch", vec![input]))
        .await
        .unwrap();
    let active = first(b).await;
    g.cancel_by_dedup_key(
        "default",
        "shared",
        &active.job.id,
        active.job.fencing_token,
    )
    .await
    .unwrap();
    error(b.complete(&active.lease(), None).await, "fencing_mismatch");
    let parent = b.get_run(&run.id).await.unwrap();
    assert_eq!((parent.cancelled_items, parent.running_items), (1, 0));
}

pub async fn c52_offline_worker_retention(f: Fixture) {
    let b = &f.store;
    let locks = b.leader_lock().unwrap();
    let cleanup = b.retention_store().unwrap();
    let scheduler = locks
        .try_acquire("scheduler", "scheduler", 20_000)
        .await
        .unwrap()
        .unwrap();
    let ttl = if f.clock.is_some() { 30 } else { 500 };
    let old = locks
        .try_acquire("maintenance", "a", ttl)
        .await
        .unwrap()
        .unwrap();
    let req = |id: &str, ttl_ms| WorkerUpsertRequest {
        ttl_ms,
        ..WorkerUpsertRequest::new(id)
    };
    b.upsert_worker(req("graceful", 100)).await.unwrap();
    b.upsert_worker(req("vanished", 10)).await.unwrap();
    let previous = b.upsert_worker(req("replaced", 5)).await.unwrap();
    f.advance(1).await;
    b.deregister_worker("graceful").await.unwrap();
    let policy = RetentionPolicy {
        workers_ms: ttl * 2 / 3,
        limit: 1,
        ..Default::default()
    };
    error(cleanup.cleanup(policy).await, "fencing_mismatch");
    assert_eq!(
        cleanup
            .cleanup_guarded(Default::default(), &old)
            .await
            .unwrap()
            .workers,
        0
    );
    assert_eq!(
        cleanup.cleanup_guarded(policy, &old).await.unwrap().workers,
        0
    );
    f.reach(old.expires_at).await;
    let current = locks
        .try_acquire("maintenance", "b", 20_000)
        .await
        .unwrap()
        .unwrap();
    assert!(current.generation > old.generation);
    let replacement = b
        .upsert_worker(WorkerUpsertRequest {
            queues: vec!["bulk".into()],
            job_types: vec!["fetch".into()],
            concurrency: 2,
            metadata_json: Some(json!({"lang":"en"})),
            ..req("replaced", 10_000)
        })
        .await
        .unwrap();
    assert_eq!(previous.started_at, replacement.started_at);
    error(
        cleanup.cleanup_guarded(policy, &old).await,
        "fencing_mismatch",
    );
    error(
        cleanup.cleanup_guarded(policy, &scheduler).await,
        "fencing_mismatch",
    );
    for expected in [1, 1, 0] {
        assert_eq!(
            cleanup
                .cleanup_guarded(policy, &current)
                .await
                .unwrap()
                .workers,
            expected
        );
    }
    error(
        b.heartbeat_worker(WorkerHeartbeatRequest::new("vanished"))
            .await,
        "not_found",
    );
    let kept = b
        .heartbeat_worker(WorkerHeartbeatRequest::new("replaced"))
        .await
        .unwrap();
    assert_eq!(
        (
            kept.queues,
            kept.job_types,
            kept.concurrency,
            kept.metadata_json
        ),
        (
            replacement.queues,
            replacement.job_types,
            2,
            replacement.metadata_json
        )
    );
    let cleared = b
        .heartbeat_worker(WorkerHeartbeatRequest {
            queues: Some(vec![]),
            job_types: Some(vec![]),
            metadata_json: Some(None),
            ..WorkerHeartbeatRequest::new("replaced")
        })
        .await
        .unwrap();
    assert!(
        cleared.queues.is_empty()
            && cleared.job_types.is_empty()
            && cleared.metadata_json.is_none()
    );
    assert_eq!(cleared.concurrency, 2);
    b.upsert_worker(req("race", 1)).await.unwrap();
    let quick = RetentionPolicy {
        workers_ms: 20,
        ..policy
    };
    f.advance(21).await;
    let (left, right, proof) = (b.clone(), b.clone(), current.clone());
    let (purged, registered) = race(
        async move {
            left.retention_store()
                .unwrap()
                .cleanup_guarded(quick, &proof)
                .await
        },
        async move { right.upsert_worker(req("race", 10_000)).await },
    )
    .await;
    assert!(purged.unwrap().workers <= 1);
    registered.unwrap();
    let online = b
        .list_workers(WorkerFilter {
            status: Some(WorkerStatus::Online),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        online
            .iter()
            .map(|w| w.worker_id.as_str())
            .collect::<Vec<_>>(),
        ["race", "replaced"]
    );
    assert!(
        b.list_workers(WorkerFilter {
            status: Some(WorkerStatus::Offline),
            ..Default::default()
        })
        .await
        .unwrap()
        .is_empty()
    );
    assert!(locks.renew(&scheduler, 20_000).await.unwrap().is_some());
    assert!(locks.release(&current).await.unwrap());
    error(
        cleanup.cleanup_guarded(policy, &current).await,
        "fencing_mismatch",
    );
}
