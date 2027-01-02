//! Shared backend contract. Call `support::conformance!(fixture)` where
//! `async fn fixture(case_name: &str) -> support::Fixture` returns an empty,
//! isolated database/namespace per test. For live stores pass None as clock:
//! the harness waits on the store's real UTC deadlines, never overrides them.

mod step_probe;
pub use step_probe::*;
mod steps;
pub use steps::*;
mod dispatch;
pub use dispatch::*;
mod finishes;
pub use finishes::*;
mod queue_policies;
pub use queue_policies::*;
mod governance;
pub use governance::*;

use chrono::{DateTime, Duration, Utc};
use jobloom::*;
use serde_json::json;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use tokio::sync::Barrier;
use tokio::time::{sleep, timeout};

type Time = DateTime<Utc>;
type Store = Arc<dyn Backend>;
const TRACE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

pub struct Fixture {
    store: Store,
    /// Memory's deterministic clock holds the current absolute Unix millisecond.
    clock: Option<Arc<AtomicI64>>,
}

impl Fixture {
    pub fn new(store: Store, clock: Option<Arc<AtomicI64>>) -> Self {
        Self { store, clock }
    }

    async fn now(&self) -> Time {
        self.store.now().await.unwrap()
    }

    async fn reach(&self, instant: Time) {
        if let Some(clock) = &self.clock {
            clock.fetch_max(instant.timestamp_millis(), Ordering::SeqCst);
        } else {
            timeout(std::time::Duration::from_secs(10), async {
                while let Ok(delay) = (instant - self.now().await).to_std() {
                    if delay.is_zero() {
                        break;
                    }
                    sleep(delay).await;
                }
            })
            .await
            .expect("server clock did not reach test deadline");
        }
    }

    async fn advance(&self, ms: i64) {
        self.reach(self.now().await + Duration::milliseconds(ms))
            .await;
    }
}

// The barrier matters for Memory too: joining immediately-ready futures
// on one executor would never exercise independent competing workers.
async fn race<T: Send + 'static, U: Send + 'static>(
    left: impl Future<Output = T> + Send + 'static,
    right: impl Future<Output = U> + Send + 'static,
) -> (T, U) {
    let a = Arc::new(Barrier::new(2));
    let b = a.clone();
    let l = tokio::spawn(async move {
        a.wait().await;
        left.await
    });
    let r = tokio::spawn(async move {
        b.wait().await;
        right.await
    });
    timeout(std::time::Duration::from_secs(15), async {
        (l.await.unwrap(), r.await.unwrap())
    })
    .await
    .expect("competing operations deadlocked")
}

fn error<T>(result: Result<T>, code: &str) {
    assert_eq!(result.err().map(|e| e.code()), Some(code));
}

fn job() -> EnqueueRequest {
    EnqueueRequest::new("fetch", json!({}))
}

fn keyed(key: &str) -> EnqueueRequest {
    EnqueueRequest {
        dedup_key: Some(key.into()),
        ..job()
    }
}

fn claim(worker: &str, limit: usize) -> ClaimRequest {
    ClaimRequest {
        limit,
        ..ClaimRequest::new(worker)
    }
}

async fn first(store: &Store) -> ClaimedJob {
    let mut claimed = store.claim(claim("a", 1)).await.unwrap();
    assert_eq!(claimed.len(), 1);
    claimed.pop().unwrap()
}

async fn history(store: &Store, id: &str) -> Vec<Attempt> {
    let mut rows = store.list_attempts(id, Page::default()).await.unwrap();
    rows.sort_by_key(|a| a.attempt_no);
    rows
}

fn item(key: &str, priority: i32) -> SubmitRunItem {
    SubmitRunItem {
        item_key: Some(key.into()),
        priority: Some(Priority(priority)),
        trace_parent: Some(TRACE.into()),
        ..SubmitRunItem::new(json!({"key": key}))
    }
}

fn pair() -> SubmitRunRequest {
    SubmitRunRequest::new("fetch", vec![item("x", 10), item("y", 0)])
}

async fn members(store: &Store, run: &str) -> Vec<Job> {
    let filter = JobFilter {
        run_id: Some(run.into()),
        ..Default::default()
    };
    let mut jobs = store.list_jobs(filter).await.unwrap();
    jobs.sort_by(|l, r| l.item_key.cmp(&r.item_key));
    jobs
}

async fn expire_job(f: &Fixture) -> ClaimedJob {
    let b = &f.store;
    b.enqueue(job()).await.unwrap();
    let a = b
        .claim(ClaimRequest {
            lease_duration_ms: 250,
            ..claim("a", 1)
        })
        .await
        .unwrap()
        .remove(0);
    f.reach(a.job.locked_until.unwrap()).await;
    a
}

async fn assert_fenced(b: &Store, stale: &JobLease, retry_at: Time) {
    error(
        b.heartbeat(stale, 60000, Some("old".into())).await,
        "fencing_mismatch",
    );
    error(b.complete(stale, None).await, "fencing_mismatch");
    for when in [None, Some(retry_at)] {
        error(
            b.fail_or_retry(stale, None, "old".into(), when).await,
            "fencing_mismatch",
        );
    }
}

pub async fn c01_basic_enqueue_claim_complete(f: Fixture) {
    let b = &f.store;
    let out = b.enqueue(job()).await.unwrap();
    assert!(!out.deduplicated);
    assert_eq!(out.job.status, JobStatus::Pending);
    let c = first(b).await;
    assert_eq!(c.job.id, out.job.id);
    let lease = c.lease();
    assert_eq!(lease.fencing_token, 1);
    f.advance(1).await;
    b.heartbeat(&lease, 30000, Some("reading".into()))
        .await
        .unwrap();
    let data = Some(json!({"count":1}));
    let done = b.complete(&lease, data.clone()).await.unwrap();
    assert_eq!((done.status, done.attempts), (JobStatus::Completed, 1));
    assert!(
        done.active_attempt_id.is_none() && done.locked_by.is_none() && done.locked_until.is_none()
    );
    assert_eq!(done.result_json, data);
    let rows = history(b, &done.id).await;
    assert_eq!(rows.len(), 1);
    let a = &rows[0];
    assert_eq!(a.id, lease.attempt_id);
    assert_eq!((a.status, a.attempt_no), (AttemptStatus::Completed, 1));
    assert_eq!(a.phase.as_deref(), Some("reading"));
    assert_eq!(a.worker_id, "a");
    assert!(a.finished_at.is_some());
    assert_eq!(a.result_json, data);
}

pub async fn c02_priority_ordering(f: Fixture) {
    let b = &f.store;
    let t = f.now().await - Duration::seconds(1);
    let reqs = [-10, 0, 10, 100, 1000, 1000, 1000]
        .into_iter()
        .enumerate()
        .map(|(i, p)| EnqueueRequest {
            priority: Priority(p),
            run_at: Some(if i == 4 {
                t + Duration::milliseconds(1)
            } else {
                t
            }),
            ..job()
        })
        .collect();
    let mut rows = b.enqueue_batch(reqs).await.unwrap();
    rows.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then(a.run_at.cmp(&b.run_at))
            .then(a.id.cmp(&b.id))
    });
    let claimed = b.claim(claim("a", 7)).await.unwrap();
    assert_eq!(claimed.len(), 7);
    for (actual, expected) in claimed.iter().zip(rows) {
        assert_eq!(actual.job.id, expected.id);
        assert_eq!(actual.attempt.attempt_no, 1);
    }
}

pub async fn c03_dedup_key_no_duplicate(f: Fixture) {
    let b = &f.store;
    let req = EnqueueRequest {
        payload_json: json!({"n":1}),
        ..keyed("k")
    };
    let original = b.enqueue(req).await.unwrap().job;
    let duplicate = b
        .enqueue(EnqueueRequest {
            payload_json: json!({"n":2}),
            ..keyed("k")
        })
        .await
        .unwrap();
    assert_eq!(duplicate.job.id, original.id);
    assert!(duplicate.deduplicated && !duplicate.priority_bumped);
    let c = first(b).await;
    let running = b
        .enqueue(EnqueueRequest {
            priority: Priority::URGENT,
            ..keyed("k")
        })
        .await
        .unwrap();
    assert!(running.deduplicated && !running.priority_bumped);
    assert_eq!(running.job.payload_json, original.payload_json);
    assert_eq!(running.job.priority, Priority::NORMAL);
    assert_eq!(running.job.active_attempt_id, Some(c.attempt.id));
    let other = b
        .enqueue(EnqueueRequest {
            queue: "archive".into(),
            ..keyed("k")
        })
        .await
        .unwrap();
    assert!(!other.deduplicated);
    assert_eq!(b.list_jobs(JobFilter::default()).await.unwrap().len(), 2);
}

pub async fn c04_dedup_in_place_priority_bump(f: Fixture) {
    let b = &f.store;
    let t = f.now().await;
    let delayed = EnqueueRequest {
        priority: Priority::LOW,
        run_at: Some(t + Duration::seconds(5)),
        ..keyed("k")
    };
    let id = b.enqueue(delayed).await.unwrap().job.id;
    let normal = b.enqueue(job()).await.unwrap().job;
    let bumped = b
        .enqueue(EnqueueRequest {
            priority: Priority::HIGH,
            run_at: Some(t),
            ..keyed("k")
        })
        .await
        .unwrap();
    assert!(bumped.deduplicated && bumped.priority_bumped);
    assert_eq!(bumped.job.id, id);
    assert_eq!(bumped.job.run_at, t);
    let a = first(b).await;
    assert_eq!(a.job.id, id);
    let next = f.now().await + Duration::milliseconds(500);
    b.fail_or_retry(&a.lease(), None, "busy".into(), Some(next))
        .await
        .unwrap();
    let urgent = b
        .enqueue(EnqueueRequest {
            priority: Priority::URGENT,
            ..keyed("k")
        })
        .await
        .unwrap();
    assert!(urgent.priority_bumped);
    assert_eq!(urgent.job.run_at, next);
    let early = b.claim(claim("a", 2)).await.unwrap();
    assert_eq!(early.len(), 1);
    assert_eq!(early[0].job.id, normal.id);
    f.reach(next).await;
    let again = first(b).await;
    assert_eq!(again.job.id, id);
    assert_eq!(
        (again.job.attempts, again.job.priority),
        (2, Priority::URGENT)
    );
}

pub async fn c05_delayed_run_at(f: Fixture) {
    let b = &f.store;
    let due = f.now().await + Duration::milliseconds(500);
    let j = b
        .enqueue(EnqueueRequest {
            run_at: Some(due),
            ..job()
        })
        .await
        .unwrap();
    if f.clock.is_some() {
        f.reach(due - Duration::milliseconds(1)).await;
    }
    assert!(b.claim(claim("a", 1)).await.unwrap().is_empty());
    f.reach(due).await;
    assert_eq!(first(b).await.job.id, j.job.id);
}

pub async fn c06_retry_and_explicit_retry_after(f: Fixture) {
    let b = &f.store;
    let loom = JobLoom::with_backend("suite", b.clone());
    let policy = RetryPolicy {
        max_attempts: 2,
        base_delay_ms: 5000,
        jitter_ms: 200,
        ..RetryPolicy::default()
    };
    loom.register_job_with_policy("fetch", policy, |_, _| async {
        ExecutionResult::retry("later", Some(321))
    })
    .unwrap();
    let j = loom.enqueue("fetch", ()).unwrap().send().await.unwrap().job;
    assert_eq!(j.max_attempts, 2);
    let start = f.now().await;
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    let end = f.now().await;
    let after = b.get_job(&j.id).await.unwrap();
    assert_eq!(after.status, JobStatus::RetryWait);
    assert!((start..=end).contains(&(after.run_at - Duration::milliseconds(321))));
    if f.clock.is_some() {
        f.advance(320).await;
    }
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 0);
    f.reach(after.run_at).await;
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    let dead = b.get_job(&j.id).await.unwrap();
    assert_eq!((dead.status, dead.attempts), (JobStatus::Dead, 2));
    let rows = history(b, &j.id).await;
    assert_eq!(
        rows.iter().map(|a| a.status).collect::<Vec<_>>(),
        [AttemptStatus::Retry, AttemptStatus::Failed]
    );
    assert_eq!(b.queue_stats().await.unwrap()[0].dead, 1);
}

pub async fn c07_dlq_manual_retry(f: Fixture) {
    let b = &f.store;
    let mut req = SubmitRunRequest::new("fetch", vec![item("j", 0)]);
    req.max_attempts = Some(1);
    let r = b.submit_run(req).await.unwrap();
    let a = first(b).await;
    b.fail_or_retry(&a.lease(), None, "failed".into(), None)
        .await
        .unwrap();
    assert_eq!(b.get_run(&r.id).await.unwrap().status, RunStatus::Failed);
    let reset = b.retry_dead_job(&a.job.id).await.unwrap();
    assert_eq!((reset.status, reset.attempts), (JobStatus::Pending, 0));
    let reopened = b.get_run(&r.id).await.unwrap();
    assert_eq!(
        (reopened.status, reopened.failed_items),
        (RunStatus::Running, 0)
    );
    assert!(reopened.finished_at.is_none());
    let c = first(b).await;
    assert_eq!((c.job.fencing_token, c.attempt.attempt_no), (2, 2));
    let done = b.complete(&c.lease(), None).await.unwrap();
    assert_eq!(done.attempts, 1);
    assert_eq!(history(b, &done.id).await.len(), 2);
    let r = b.get_run(&r.id).await.unwrap();
    assert_eq!(
        (r.status, r.completed_items, r.failed_items),
        (RunStatus::Completed, 1, 0)
    );
    error(b.cancel_run(&r.id).await, "invalid_state_transition");
    assert_eq!(b.queue_stats().await.unwrap()[0].dead, 0);
}

pub async fn c08_lease_expiry_and_rescue(f: Fixture) {
    let b = &f.store;
    let jobs = b
        .enqueue_batch(vec![
            EnqueueRequest {
                max_attempts: 2,
                ..job()
            },
            EnqueueRequest {
                max_attempts: 1,
                ..job()
            },
        ])
        .await
        .unwrap();
    let rows = b
        .claim(ClaimRequest {
            lease_duration_ms: 500,
            ..claim("a", 2)
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    if f.clock.is_some() {
        f.advance(499).await;
    }
    assert!(b.rescue_expired_leases().await.unwrap().is_empty());
    f.reach(
        rows.iter()
            .filter_map(|c| c.job.locked_until)
            .max()
            .unwrap(),
    )
    .await;
    assert_eq!(b.rescue_expired_leases().await.unwrap().len(), 2);
    assert!(b.rescue_expired_leases().await.unwrap().is_empty());
    for (j, expected) in jobs.iter().zip([JobStatus::RetryWait, JobStatus::Dead]) {
        let after = b.get_job(&j.id).await.unwrap();
        assert_eq!((after.status, after.attempts), (expected, 1));
        assert_eq!(history(b, &j.id).await[0].status, AttemptStatus::Lost);
    }
    assert_eq!(b.queue_stats().await.unwrap()[0].dead, 1);
}

pub async fn c09_fencing_token_rejects_stale_worker(f: Fixture) {
    let b = &f.store;
    let a = expire_job(&f).await;
    b.rescue_expired_leases().await.unwrap();
    let c = b.claim(claim("b", 1)).await.unwrap().remove(0);
    assert_eq!(c.job.fencing_token, 2);
    assert_fenced(b, &a.lease(), f.now().await).await;
    // Each component matters even when the other two really match.
    let mut wrong_id = c.lease();
    wrong_id.attempt_id = a.attempt.id;
    error(b.complete(&wrong_id, None).await, "fencing_mismatch");
    let mut wrong_token = c.lease();
    wrong_token.fencing_token -= 1;
    error(b.complete(&wrong_token, None).await, "fencing_mismatch");
    let current = b.get_job(&c.job.id).await.unwrap();
    assert_eq!(current.locked_until, c.job.locked_until);
    assert_eq!(current.active_attempt_id, Some(c.attempt.id.clone()));
    assert_eq!(current.locked_by.as_deref(), Some("b"));
    assert_eq!(current.status, JobStatus::Running);
    let rows = history(b, &current.id).await;
    assert_eq!(
        (rows[0].status, rows[1].status),
        (AttemptStatus::Lost, AttemptStatus::Running)
    );
    b.complete(&c.lease(), None).await.unwrap();
}

pub async fn c10_batch_run_lifecycle_and_pause(f: Fixture) {
    let b = &f.store;
    let run = b.submit_run(pair()).await.unwrap();
    assert_eq!((run.total_items, run.run_concurrency), (2, 1));
    let x = first(b).await;
    assert_eq!(x.job.item_key.as_deref(), Some("x"));
    assert_eq!(
        b.pause_run(&run.id).await.unwrap().control_status,
        RunControlStatus::Paused
    );
    b.complete(&x.lease(), None).await.unwrap();
    assert!(b.claim(claim("b", 1)).await.unwrap().is_empty());
    b.resume_run(&run.id).await.unwrap();
    let y = b.claim(claim("b", 1)).await.unwrap().remove(0);
    assert_eq!(y.job.item_key.as_deref(), Some("y"));
    b.complete(&y.lease(), None).await.unwrap();
    let done = b.get_run(&run.id).await.unwrap();
    assert_eq!(
        (done.status, done.completed_items, done.running_items),
        (RunStatus::Completed, 2, 0)
    );
    assert_eq!(done.control_status, RunControlStatus::Active);
    assert!(done.finished_at.is_some());
}

pub async fn c11_batch_run_rerun_failed_and_clone(f: Fixture) {
    let b = &f.store;
    let mut req = pair();
    req.metadata_json = Some(json!({"batch":"april"}));
    let run = b.submit_run(req).await.unwrap();
    error(b.rerun_failed(&run.id, None).await, "invalid_argument");
    let x = first(b).await;
    b.complete(&x.lease(), None).await.unwrap();
    let y = first(b).await;
    b.fail_or_retry(&y.lease(), None, "failed".into(), None)
        .await
        .unwrap();
    let source = b.get_run(&run.id).await.unwrap();
    assert_eq!(
        (source.status, source.completed_items, source.failed_items),
        (RunStatus::PartialFailed, 1, 1)
    );
    let subset = b.rerun_failed(&run.id, Some("again".into())).await.unwrap();
    let copy = b.clone_run(&run.id, None).await.unwrap();
    assert_eq!((subset.total_items, copy.total_items), (1, 2));
    assert_eq!(
        (subset.rerun_kind, copy.rerun_kind),
        (Some(RerunKind::Failed), Some(RerunKind::Clone))
    );
    assert_eq!(b.list_runs(RunFilter::default()).await.unwrap().len(), 3);
    assert_eq!(b.list_jobs(JobFilter::default()).await.unwrap().len(), 5);
    let mut ids = std::collections::HashSet::new();
    for child in [subset, copy] {
        assert_eq!(child.metadata_json, source.metadata_json);
        assert_eq!(child.parent_run_id.as_ref(), Some(&source.id));
        assert_eq!(child.status, RunStatus::Pending);
        assert_eq!(child.run_concurrency, source.run_concurrency);
        let rows = members(b, &child.id).await;
        assert_eq!(rows.len() as u64, child.total_items);
        for (new, old) in rows.iter().rev().zip([&y.job, &x.job]) {
            assert_ne!(new.id, old.id);
            assert!(ids.insert(new.id.clone()));
            assert_eq!(new.payload_json, old.payload_json);
            assert_eq!(new.item_key, old.item_key);
            assert_eq!(new.trace_parent, old.trace_parent);
            assert_eq!(new.priority, old.priority);
            assert_eq!(new.max_attempts, old.max_attempts);
            assert_eq!((new.attempts, new.fencing_token), (0, 0));
        }
    }
}

pub async fn c12_batch_run_cancel_invalidates_attempts(f: Fixture) {
    let b = &f.store;
    let req = SubmitRunRequest::new(
        "fetch",
        vec![
            item("dead", 4),
            item("delayed", 3),
            item("live", 2),
            item("waiting", 0),
        ],
    );
    let run = b.submit_run(req).await.unwrap();
    let dead = first(b).await;
    b.fail_or_retry(&dead.lease(), None, "failed".into(), None)
        .await
        .unwrap();
    let delayed = first(b).await;
    let later = f.now().await + Duration::seconds(60);
    b.fail_or_retry(&delayed.lease(), None, "retry".into(), Some(later))
        .await
        .unwrap();
    let live = first(b).await;
    let cancelled = b.cancel_run(&run.id).await.unwrap();
    assert_eq!(
        (cancelled.status, cancelled.control_status),
        (RunStatus::Cancelled, RunControlStatus::Cancelled)
    );
    assert_eq!(
        (
            cancelled.cancelled_items,
            cancelled.failed_items,
            cancelled.running_items
        ),
        (3, 1, 0)
    );
    assert_fenced(b, &live.lease(), later).await;
    error(
        b.retry_dead_job(&dead.job.id).await,
        "invalid_state_transition",
    );
    assert_eq!(
        history(b, &live.job.id).await[0].status,
        AttemptStatus::Lost
    );
    let rows = members(b, &run.id).await;
    assert_eq!(rows[0].status, JobStatus::Dead);
    assert!(rows[1..].iter().all(|j| j.status == JobStatus::Cancelled));
}

pub async fn c13_schedule_cas_single_fire(f: Fixture) {
    let b = &f.store;
    let mut def = ScheduleDef::every("s", 60);
    def.allow_concurrent = true;
    let due = f.now().await;
    let next = due + Duration::seconds(60);
    let observed = b.upsert_schedule(def, Some(due)).await.unwrap();
    let l = ScheduleClaim::automatic(&observed, "a", next);
    let r = ScheduleClaim::automatic(&observed, "b", next);
    let (x, y) = (b.clone(), b.clone());
    let (left, right) = race(async move { x.claim_schedule_run(l).await }, async move {
        y.claim_schedule_run(r).await
    })
    .await;
    let (ok, err) = if left.is_ok() {
        (left, right)
    } else {
        (right, left)
    };
    assert_eq!(ok.unwrap().scheduled_for, Some(due));
    error(err, "invalid_state_transition");
    error(
        b.claim_schedule_run(ScheduleClaim::automatic(&observed, "b", next))
            .await,
        "invalid_state_transition",
    );
    assert_eq!(b.get_schedule("s").await.unwrap().next_run_at, Some(next));
    assert_eq!(
        b.list_schedule_runs("s", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
}

pub async fn c14_schedule_manual_run_now_and_reentrancy(f: Fixture) {
    let b = &f.store;
    let next = f.now().await + Duration::seconds(60);
    for (name, allow) in [("single", false), ("overlap", true)] {
        let mut def = ScheduleDef::every(name, 60);
        def.allow_concurrent = allow;
        b.upsert_schedule(def, Some(next)).await.unwrap();
        let a = b
            .claim_schedule_run(ScheduleClaim::manual(name, "a"))
            .await
            .unwrap();
        assert_eq!(a.trigger_source, TriggerSource::Manual);
        assert_eq!(a.scheduled_for, None);
        let second = b.claim_schedule_run(ScheduleClaim::manual(name, "b")).await;
        if allow {
            let second = second.unwrap();
            assert_ne!(second.id, a.id);
            b.finish_schedule_run(&a.lease(), ScheduleRunStatus::Completed, None, None)
                .await
                .unwrap();
            b.heartbeat_schedule_run(&second.lease(), 30000)
                .await
                .unwrap();
        } else {
            error(second, "schedule_already_running");
        }
        let history = b.list_schedule_runs(name, Page::default()).await.unwrap();
        assert_eq!(
            history
                .iter()
                .filter(|r| r.status == ScheduleRunStatus::Running)
                .count(),
            1
        );
        assert_eq!(b.get_schedule(name).await.unwrap().next_run_at, Some(next));
    }
}

pub async fn c17_expired_writer_before_rescue(f: Fixture) {
    let b = &f.store;
    let a = expire_job(&f).await;
    assert_fenced(b, &a.lease(), f.now().await).await;
    let j = b.get_job(&a.job.id).await.unwrap();
    assert_eq!(
        (j.status, j.attempts, j.active_attempt_id),
        (JobStatus::Running, 1, Some(a.attempt.id))
    );
    assert_eq!(j.locked_until, a.job.locked_until);
    let history = history(b, &j.id).await;
    assert_eq!(history[0].status, AttemptStatus::Running);
    assert!(history[0].finished_at.is_none());
}

pub async fn c18_heartbeat_rescue_race(f: Fixture) {
    let b = &f.store;
    b.enqueue(job()).await.unwrap();
    let original = b
        .claim(ClaimRequest {
            lease_duration_ms: 1000,
            ..claim("a", 1)
        })
        .await
        .unwrap()
        .remove(0);
    let initial = original.job.locked_until.unwrap();
    if f.clock.is_some() {
        f.advance(900).await;
    }
    let renewal = if f.clock.is_some() { 1000 } else { 1900 };
    b.heartbeat(&original.lease(), renewal, None).await.unwrap();
    let renewed = b
        .get_job(&original.job.id)
        .await
        .unwrap()
        .locked_until
        .unwrap();
    assert!(renewed > initial);
    for (deadline, expired) in [(initial, false), (renewed, true)] {
        f.reach(deadline).await;
        let (l, r) = (b.clone(), b.clone());
        let lease = original.lease();
        let (heartbeat, rescue) = race(
            async move { l.heartbeat(&lease, 100, None).await },
            async move { r.rescue_expired_leases().await },
        )
        .await;
        if expired {
            error(heartbeat, "fencing_mismatch");
            assert_eq!(rescue.unwrap(), std::slice::from_ref(&original.job.id));
        } else {
            heartbeat.unwrap();
            assert!(rescue.unwrap().is_empty());
            assert_eq!(
                b.get_job(&original.job.id).await.unwrap().locked_until,
                Some(renewed)
            );
        }
    }
    let j = b.get_job(&original.job.id).await.unwrap();
    assert_eq!(
        (j.status, j.attempts, j.active_attempt_id),
        (JobStatus::RetryWait, 1, None)
    );
    assert_eq!(history(b, &j.id).await[0].status, AttemptStatus::Lost);
}

pub async fn c19_run_capacity_race(f: Fixture) {
    let b = &f.store;
    let run = b.submit_run(pair()).await.unwrap();
    let (l, r) = (b.clone(), b.clone());
    let (left, right) = race(async move { l.claim(claim("a", 10)).await }, async move {
        r.claim(claim("b", 10)).await
    })
    .await;
    assert_eq!(left.unwrap().len() + right.unwrap().len(), 1);
    assert!(b.claim(claim("b", 10)).await.unwrap().is_empty());
    let run = b.get_run(&run.id).await.unwrap();
    assert_eq!((run.running_items, run.total_items), (1, 2));
    let rows = members(b, &run.id).await;
    assert_eq!(rows[0].status, JobStatus::Running);
    assert_eq!((rows[1].status, rows[1].attempts), (JobStatus::Pending, 0));
    let solo = b.enqueue(job()).await.unwrap();
    assert_eq!(first(b).await.job.id, solo.job.id);
}

pub async fn c20_cancel_complete_race(f: Fixture) {
    let b = &f.store;
    let run = b.submit_run(pair()).await.unwrap();
    let x = first(b).await;
    let (l, r) = (b.clone(), b.clone());
    let (lease, id) = (x.lease(), run.id.clone());
    let (complete, cancel) = race(async move { l.complete(&lease, None).await }, async move {
        r.cancel_run(&id).await
    })
    .await;
    cancel.unwrap();
    let after = b.get_run(&run.id).await.unwrap();
    assert_eq!(
        (after.status, after.running_items),
        (RunStatus::Cancelled, 0)
    );
    let jobs = members(b, &run.id).await;
    assert_eq!(jobs[1].status, JobStatus::Cancelled);
    let item = (
        after.completed_items,
        after.cancelled_items,
        jobs[0].status,
        history(b, &x.job.id).await[0].status,
    );
    if complete.is_ok() {
        assert_eq!(item, (1, 1, JobStatus::Completed, AttemptStatus::Completed));
    } else {
        error(complete, "fencing_mismatch");
        assert_eq!(item, (0, 2, JobStatus::Cancelled, AttemptStatus::Lost));
    }
}

pub async fn c21_active_key_batch_clone_replay(f: Fixture) {
    let b = &f.store;
    let key = |k: &str| SubmitRunItem {
        dedup_key: Some(k.into()),
        ..SubmitRunItem::new(json!({}))
    };
    let run = b
        .submit_run(SubmitRunRequest::new("fetch", vec![key("k")]))
        .await
        .unwrap();
    for (left, right) in [("z", "z"), ("p", "k")] {
        error(
            b.submit_run(SubmitRunRequest::new("fetch", vec![key(left), key(right)]))
                .await,
            "already_exists",
        );
    }
    error(b.clone_run(&run.id, None).await, "already_exists");
    let dead = first(b).await;
    b.fail_or_retry(&dead.lease(), None, "fatal".into(), None)
        .await
        .unwrap();
    let fresh = b.enqueue(keyed("k")).await.unwrap().job;
    error(b.retry_dead_job(&dead.job.id).await, "already_exists");
    error(b.rerun_failed(&run.id, None).await, "already_exists");
    assert_eq!(b.list_runs(RunFilter::default()).await.unwrap().len(), 1);
    assert_eq!(b.list_jobs(JobFilter::default()).await.unwrap().len(), 2);
    let after = b.get_run(&run.id).await.unwrap();
    assert_eq!((after.status, after.failed_items), (RunStatus::Failed, 1));
    assert_eq!(
        b.get_job(&dead.job.id).await.unwrap().status,
        JobStatus::Dead
    );
    assert!(fresh.run_id.is_none());
    assert_eq!(
        b.get_job(&fresh.id).await.unwrap().status,
        JobStatus::Pending
    );
}

pub async fn c22_typed_worker_filter(f: Fixture) {
    let b = &f.store;
    let loom = JobLoom::with_backend("suite", b.clone());
    let unknown = loom
        .enqueue("convert", ())
        .unwrap()
        .priority(Priority::URGENT)
        .send()
        .await
        .unwrap()
        .job;
    let j = loom.enqueue("fetch", ()).unwrap().send().await.unwrap().job;
    loom.register_job("fetch", |_, _| async { ExecutionResult::completed(None) })
        .unwrap();
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    let unregistered = JobLoom::with_backend("empty", b.clone());
    error(
        unregistered.run_once("default", 1).await,
        "registry_not_configured",
    );
    let after = b.get_job(&unknown.id).await.unwrap();
    assert_eq!((after.status, after.attempts), (JobStatus::Pending, 0));
    assert_eq!(b.get_job(&j.id).await.unwrap().status, JobStatus::Completed);
    assert_eq!(b.queue_stats().await.unwrap()[0].dead, 0);
}

pub async fn c23_crashed_schedule_recovery(f: Fixture) {
    let b = &f.store;
    let due = f.now().await;
    let next = due + Duration::seconds(2);
    let schedule = b
        .upsert_schedule(ScheduleDef::every("s", 2), Some(due))
        .await
        .unwrap();
    let mut req = ScheduleClaim::automatic(&schedule, "a", next);
    req.lease_duration_ms = 1000;
    let first = b.claim_schedule_run(req).await.unwrap();
    f.reach(first.locked_until.unwrap()).await;
    assert_eq!(
        b.rescue_schedule_leases().await.unwrap(),
        std::slice::from_ref(&first.id)
    );
    let advanced = b.get_schedule("s").await.unwrap();
    assert_eq!(advanced.next_run_at, Some(next));
    assert_eq!(advanced.consecutive_failures, 1);
    assert!(advanced.running_run_id.is_none());
    f.reach(next).await;
    let second = b
        .claim_schedule_run(ScheduleClaim::automatic(
            &advanced,
            "b",
            next + Duration::seconds(2),
        ))
        .await
        .unwrap();
    error(
        b.finish_schedule_run(&first.lease(), ScheduleRunStatus::Completed, None, None)
            .await,
        "fencing_mismatch",
    );
    let live = b.get_schedule("s").await.unwrap();
    assert_eq!(live.running_run_id.as_ref(), Some(&second.id));
    assert_eq!(live.consecutive_failures, 1);
    b.finish_schedule_run(&second.lease(), ScheduleRunStatus::Failed, None, None)
        .await
        .unwrap();
    error(
        b.finish_schedule_run(&second.lease(), ScheduleRunStatus::Failed, None, None)
            .await,
        "fencing_mismatch",
    );
    let after = b.get_schedule("s").await.unwrap();
    assert_eq!(after.consecutive_failures, 2);
    assert!(after.running_run_id.is_none());
    let history = b.list_schedule_runs("s", Page::default()).await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(
        (history[0].scheduled_for, history[1].scheduled_for),
        (Some(next), Some(due))
    );
    assert_eq!(history[1].error_message.as_deref(), Some("lease_expired"));
}

pub async fn c15_resource_gate_and_cache(f: Fixture) {
    use std::sync::Mutex;
    use std::time::{Duration as Wait, Instant};
    let loom = JobLoom::with_backend("suite", f.store.clone());
    let starts = Arc::new(Mutex::new(Vec::new()));
    let options = JobOptions {
        rate_limit: Some(RateLimitPolicy {
            resource: "origin".into(),
            max_concurrency: Some(1),
            min_start_interval_ms: Some(100),
        }),
        cache: CachePolicy {
            enabled: true,
            ttl_seconds: Some(1),
        },
        ..Default::default()
    };
    let active = Arc::new(AtomicI64::new(0));
    for typ in ["fetch", "scrape"] {
        let starts = starts.clone();
        let active = active.clone();
        loom.register_job_with_options(typ, options.clone(), move |_, _| {
            let (starts, active) = (starts.clone(), active.clone());
            async move {
                assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
                starts.lock().unwrap().push(Instant::now());
                sleep(Wait::from_millis(20)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                ExecutionResult::completed(Some(json!({"v":1})))
            }
        })
        .unwrap();
    }
    loom.enqueue("fetch", ())
        .unwrap()
        .cache_key("v1:x")
        .send()
        .await
        .unwrap();
    loom.enqueue("scrape", ()).unwrap().send().await.unwrap();
    let (a, b) = tokio::join!(loom.run_once("default", 1), loom.run_once("default", 1));
    assert_eq!((a.unwrap(), b.unwrap()), (1, 1));
    let hit = loom
        .enqueue("fetch", ())
        .unwrap()
        .cache_key("v1:x")
        .send()
        .await
        .unwrap()
        .job;
    loom.run_once("default", 1).await.unwrap();
    assert_eq!(
        f.store.get_job(&hit.id).await.unwrap().result_json,
        Some(json!({"v":1}))
    );
    assert_eq!(
        history(&f.store, &hit.id).await[0].status,
        AttemptStatus::Completed
    );
    {
        let stamps = starts.lock().unwrap();
        assert_eq!(stamps.len(), 2);
        assert!(stamps[1].duration_since(stamps[0]) >= Wait::from_millis(100));
    }
    f.advance(1100).await;
    let miss = loom
        .enqueue("fetch", ())
        .unwrap()
        .cache_key("v1:x")
        .send()
        .await
        .unwrap()
        .job;
    loom.run_once("default", 1).await.unwrap();
    assert_eq!(
        f.store.get_job(&miss.id).await.unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(starts.lock().unwrap().len(), 3);
}

pub async fn c28_fixed_rate_dispatch(f: Fixture) {
    let app = JobLoom::with_backend("scheduler", f.store.clone());
    let def = ScheduleDef::every("overdue", 10);
    let start = f.now().await - Duration::milliseconds(33_500);
    f.store
        .upsert_schedule(def.clone(), Some(start))
        .await
        .unwrap();
    let received = Arc::new(tokio::sync::Notify::new());
    let signal = received.clone();
    app.register_schedule(def, move || {
        signal.notify_one();
        async { Ok(None) }
    })
    .await
    .unwrap();
    let stop = CancellationToken::new();
    let token = stop.clone();
    let task = tokio::spawn(async move {
        app.start_with(
            RuntimeOptions {
                scheduler_interval: std::time::Duration::from_millis(20),
                concurrency: 0,
                ..Default::default()
            },
            token,
        )
        .await
    });
    timeout(std::time::Duration::from_secs(4), received.notified())
        .await
        .unwrap();
    sleep(std::time::Duration::from_millis(60)).await;
    stop.cancel();
    task.await.unwrap().unwrap();
    let state = f.store.get_schedule("overdue").await.unwrap();
    assert_eq!(state.next_run_at, Some(start + Duration::seconds(40)));
    let history = f
        .store
        .list_schedule_runs("overdue", Page::default())
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].scheduled_for, Some(start));
    assert_eq!(history[0].status, ScheduleRunStatus::Completed);
}

pub async fn c31_worker_registry_lifecycle(f: Fixture) {
    let ttl = if f.clock.is_some() { 1000 } else { 300 };
    let half = if f.clock.is_some() { 500 } else { 120 };
    let after = if f.clock.is_some() { 600 } else { 260 };

    let mut w1 = WorkerUpsertRequest::new("worker_py");
    w1.service_name = "ingest".into();
    w1.queues = vec!["bulk".into()];
    w1.job_types = vec!["crawl.a".into()];
    w1.concurrency = 2;
    w1.metadata_json = Some(json!({"lang": "python"}));
    w1.ttl_ms = ttl;
    let first = f.store.upsert_worker(w1).await.unwrap();
    assert_eq!(first.status, WorkerStatus::Online);

    let mut w2 = WorkerUpsertRequest::new("worker_ts");
    w2.service_name = "ingest".into();
    w2.queues = vec!["interactive".into()];
    w2.job_types = vec!["crawl.b".into()];
    w2.concurrency = 1;
    w2.ttl_ms = ttl;
    let second = f.store.upsert_worker(w2).await.unwrap();
    assert_eq!(second.status, WorkerStatus::Online);

    f.advance(half).await;
    let mut hb = WorkerHeartbeatRequest::new("worker_py");
    hb.ttl_ms = ttl;
    let renewed = f.store.heartbeat_worker(hb).await.unwrap();
    assert_eq!(renewed.status, WorkerStatus::Online);
    assert_eq!(renewed.started_at, first.started_at);

    f.advance(after).await;
    let online = f
        .store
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
        vec!["worker_py"]
    );
    let offline = f
        .store
        .list_workers(WorkerFilter {
            status: Some(WorkerStatus::Offline),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        offline
            .iter()
            .map(|w| w.worker_id.as_str())
            .collect::<Vec<_>>(),
        vec!["worker_ts"]
    );
    let by_queue = f
        .store
        .list_workers(WorkerFilter {
            queue: Some("bulk".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        by_queue
            .iter()
            .map(|w| w.worker_id.as_str())
            .collect::<Vec<_>>(),
        vec!["worker_py"]
    );

    assert!(f.store.deregister_worker("worker_py").await.unwrap());
    assert!(!f.store.deregister_worker("missing_worker").await.unwrap());
    assert!(
        f.store
            .list_workers(WorkerFilter {
                status: Some(WorkerStatus::Online),
                ..Default::default()
            })
            .await
            .unwrap()
            .is_empty()
    );
    let all = f.store.list_workers(WorkerFilter::default()).await.unwrap();
    assert_eq!(
        all.iter()
            .map(|w| (w.worker_id.as_str(), w.status))
            .collect::<Vec<_>>(),
        vec![
            ("worker_py", WorkerStatus::Offline),
            ("worker_ts", WorkerStatus::Offline)
        ]
    );
}

pub async fn c32_shared_concurrency_key_cap(f: Fixture) {
    f.store
        .set_resource_limit(ResourceLimitRequest::new("site:a").max_concurrency(1))
        .await
        .unwrap();
    let mut r1 = EnqueueRequest::new("fetch", json!({"n": 1}));
    r1.concurrency_key = Some("site:a".into());
    r1.priority = Priority::HIGH;
    let mut r2 = EnqueueRequest::new("fetch", json!({"n": 2}));
    r2.concurrency_key = Some("site:a".into());
    r2.priority = Priority::HIGH;
    let mut r3 = EnqueueRequest::new("fetch", json!({"n": 3}));
    r3.concurrency_key = Some("site:b".into());
    r3.priority = Priority::NORMAL;

    let mut a1 = f.store.enqueue(r1).await.unwrap().job;
    let mut a2 = f.store.enqueue(r2).await.unwrap().job;
    if (a1.run_at, &a1.id) > (a2.run_at, &a2.id) {
        std::mem::swap(&mut a1, &mut a2);
    }
    let b1 = f.store.enqueue(r3).await.unwrap().job;

    let c1 = f.store.claim(ClaimRequest::new("w1")).await.unwrap();
    assert_eq!(c1.len(), 1);
    assert_eq!(c1[0].job.id, a1.id);

    let c2 = f.store.claim(ClaimRequest::new("w2")).await.unwrap();
    assert_eq!(c2.len(), 1);
    assert_eq!(c2[0].job.id, b1.id);

    assert!(
        f.store
            .claim(ClaimRequest::new("w2"))
            .await
            .unwrap()
            .is_empty()
    );

    f.advance(100).await;
    f.store.complete(&c1[0].lease(), None).await.unwrap();

    let c3 = f.store.claim(ClaimRequest::new("w2")).await.unwrap();
    assert_eq!(c3.len(), 1);
    assert_eq!(c3[0].job.id, a2.id);

    assert_eq!(
        f.store.get_job(&a1.id).await.unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(
        f.store.get_job(&a2.id).await.unwrap().status,
        JobStatus::Running
    );
    assert_eq!(
        f.store.get_job(&b1.id).await.unwrap().status,
        JobStatus::Running
    );

    // Clone and rerun_failed preserve concurrency_key.
    let mut run_item = SubmitRunItem::new(json!({"x": 1}));
    run_item.concurrency_key = Some("site:a".into());
    let run = f
        .store
        .submit_run(SubmitRunRequest::new("fetch", vec![run_item]))
        .await
        .unwrap();
    let cloned = f.store.clone_run(&run.id, None).await.unwrap();
    let cloned_jobs = members(&f.store, &cloned.id).await;
    assert_eq!(cloned_jobs[0].concurrency_key.as_deref(), Some("site:a"));
}

pub async fn c33_shared_concurrency_min_interval(f: Fixture) {
    let interval_ms: u64 = if f.clock.is_some() { 5000 } else { 350 };
    let mid_ms: i64 = if f.clock.is_some() { 1000 } else { 80 };

    f.store
        .set_resource_limit(ResourceLimitRequest::new("site:paced").min_interval_ms(interval_ms))
        .await
        .unwrap();
    let mut r1 = EnqueueRequest::new("fetch", json!({"p": 1}));
    r1.concurrency_key = Some("site:paced".into());
    let mut r2 = EnqueueRequest::new("fetch", json!({"p": 2}));
    r2.concurrency_key = Some("site:paced".into());
    let mut p1 = f.store.enqueue(r1).await.unwrap().job;
    let mut p2 = f.store.enqueue(r2).await.unwrap().job;
    if (p1.run_at, &p1.id) > (p2.run_at, &p2.id) {
        std::mem::swap(&mut p1, &mut p2);
    }

    let c1 = f.store.claim(ClaimRequest::new("w1")).await.unwrap();
    assert_eq!(c1.len(), 1);
    assert_eq!(c1[0].job.id, p1.id);
    f.store.complete(&c1[0].lease(), None).await.unwrap();

    f.advance(mid_ms).await;
    assert!(
        f.store
            .claim(ClaimRequest::new("w2"))
            .await
            .unwrap()
            .is_empty()
    );

    f.advance(interval_ms as i64 - mid_ms + 30).await;
    let c2 = f.store.claim(ClaimRequest::new("w2")).await.unwrap();
    assert_eq!(c2.len(), 1);
    assert_eq!(c2[0].job.id, p2.id);

    assert_eq!(
        f.store.get_job(&p1.id).await.unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(
        f.store.get_job(&p2.id).await.unwrap().status,
        JobStatus::Running
    );
    assert_eq!(f.store.list_resource_limits().await.unwrap().len(), 1);
    assert!(f.store.delete_resource_limit("site:paced").await.unwrap());
    assert!(
        f.store
            .get_resource_limit("site:paced")
            .await
            .unwrap()
            .is_none()
    );
}

pub async fn c34_handler_phase_and_custom_error_code(f: Fixture) {
    let mut req = EnqueueRequest::new("fetch", json!({}));
    req.max_attempts = 3;
    let j = f.store.enqueue(req).await.unwrap().job;
    let claimed = f.store.claim(ClaimRequest::new("w1")).await.unwrap();
    assert_eq!(claimed.len(), 1);
    let lease = claimed[0].lease();
    f.store
        .heartbeat(&lease, 5000, Some("page_3_of_10".into()))
        .await
        .unwrap();
    f.store
        .fail_or_retry(
            &lease,
            Some("auth_required".into()),
            "credentials expired".into(),
            None,
        )
        .await
        .unwrap();
    let done = f.store.get_job(&j.id).await.unwrap();
    assert_eq!(done.status, JobStatus::Dead);
    assert_eq!(done.attempts, 1);
    assert_eq!(done.phase.as_deref(), Some("page_3_of_10"));
    assert_eq!(done.last_error_code.as_deref(), Some("auth_required"));
    let attempts = history(&f.store, &j.id).await;
    assert_eq!(attempts[0].status, AttemptStatus::Failed);
    assert_eq!(attempts[0].phase.as_deref(), Some("page_3_of_10"));
    assert_eq!(attempts[0].error_code.as_deref(), Some("auth_required"));
}

pub async fn c39_handler_phase_boundaries(f: Fixture) {
    #[derive(serde::Deserialize)]
    struct Labels {
        valid: Vec<String>,
        invalid: Vec<String>,
    }
    let raw = std::fs::read("../spec/v1/conformance/phase-labels.json").unwrap();
    let labels: Arc<Labels> = Arc::new(serde_json::from_slice(&raw).unwrap());
    let expected = labels.valid.last().unwrap().clone();
    let loom = JobLoom::with_backend("suite", f.store.clone());
    loom.register_job("phase_probe", move |ctx, _| {
        let labels = labels.clone();
        async move {
            for label in &labels.valid {
                ctx.set_phase(label).await.unwrap();
            }
            for label in &labels.invalid {
                error(ctx.set_phase(label).await, "invalid_argument");
                error(ctx.report_phase(label).await, "invalid_argument");
            }
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    let job = loom
        .enqueue("phase_probe", ())
        .unwrap()
        .send()
        .await
        .unwrap()
        .job;
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    let saved = f.store.get_job(&job.id).await.unwrap();
    assert_eq!((saved.status, saved.attempts), (JobStatus::Completed, 1));
    let attempts = history(&f.store, &job.id).await;
    assert_eq!(attempts.len(), 1);
    assert_eq!(saved.phase, Some(expected));
    assert_eq!(attempts[0].phase, saved.phase);
}

pub async fn c35_dynamic_config_layered_merge(f: Fixture) {
    use ConfigScopeType::*;
    let app = JobLoom::with_backend("ingest", f.store);
    for (scope, id, config) in [
        (
            Global,
            "default",
            json!({"max_pages":5,"timeout_ms":3000,"nested":{"a":1,"b":2}}),
        ),
        (Service, "ingest", json!({"max_pages":10,"nested":{"b":3}})),
        (Worker, "w1", json!({"timeout_ms":null})),
    ] {
        let req = UpsertConfigRequest::new(scope, id, config).namespace("crawler");
        assert_eq!(app.upsert_config(req).await.unwrap().revision, 1);
    }
    let stale = UpsertConfigRequest::new(Global, "default", json!({"max_pages":6}))
        .namespace("crawler")
        .expected_revision(99);
    error(app.upsert_config(stale).await, "invalid_state_transition");
    let eff = app
        .get_effective_config("crawler", None, Some("default"), Some("w1"))
        .await
        .unwrap();
    assert_eq!(eff.config, json!({"max_pages":10,"nested":{"a":1,"b":3}}));
    assert!(app.delete_config(Worker, "w1", "crawler").await.unwrap());

    app.upsert_config(UpsertConfigRequest::new(
        Global,
        "default",
        json!({"draining":true}),
    ))
    .await
    .unwrap();
    for (patch, expected) in [
        (json!({}), json!({"draining":true})),
        (json!({"draining":null}), json!({})),
        (json!({"draining":false}), json!({"draining":false})),
    ] {
        app.upsert_config(UpsertConfigRequest::new(Queue, "bulk", patch))
            .await
            .unwrap();
        let eff = app
            .get_effective_config(RUNTIME_NAMESPACE, None, Some("bulk"), Some("w1"))
            .await
            .unwrap();
        assert_eq!(eff.config, expected);
    }
    error(
        app.backend()
            .get_config(Queue, "  ", RUNTIME_NAMESPACE)
            .await,
        "invalid_argument",
    );
    error(
        app.backend()
            .delete_config(Global, " ", RUNTIME_NAMESPACE)
            .await,
        "invalid_argument",
    );

    let create = |app: JobLoom| async move {
        app.upsert_config(UpsertConfigRequest::new(Queue, "new", json!({})).expected_revision(0))
            .await
    };
    let (left, right) = race(create(app.clone()), create(app)).await;
    let (ok, conflict) = if left.is_ok() {
        (left, right)
    } else {
        (right, left)
    };
    assert_eq!(ok.unwrap().revision, 1);
    error(conflict, "invalid_state_transition");
}

pub async fn c36_dynamic_config_schema_and_secret_guard(f: Fixture) {
    let app = JobLoom::with_backend("ingest", f.store);
    let schema = json!({"type":"object","additionalProperties":false,
        "properties":{"max_pages":{"type":"integer","minimum":1,"maximum":100}}});
    app.register_config_schema("crawler", schema.clone(), None)
        .await
        .unwrap();
    let schemas = app.list_config_schemas().await.unwrap();
    assert_eq!(schemas[0].schema_json, schema);
    let raw = std::fs::read("../spec/v1/conformance/runtime-schema.json").unwrap();
    let expected: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(schemas[1].namespace, RUNTIME_NAMESPACE);
    assert_eq!(schemas[1].schema_json, expected);
    for (ns, config) in [
        ("crawler", json!({"max_pages":200})),
        ("crawler", json!({"api_key":"plain"})),
        ("custom", json!({"items":[{"apiKey":"plain"}]})),
        ("runtime", json!({"local_limit":0})),
    ] {
        let req =
            UpsertConfigRequest::new(ConfigScopeType::Global, "default", config).namespace(ns);
        error(app.upsert_config(req).await, "invalid_argument");
    }
    let valid =
        UpsertConfigRequest::new(ConfigScopeType::Global, "default", json!({"max_pages":20}))
            .namespace("crawler");
    assert_eq!(app.upsert_config(valid).await.unwrap().revision, 1);
    error(
        app.backend()
            .upsert_config_schema("runtime", json!({}), None)
            .await,
        "invalid_argument",
    );
    for ns in ["runtime", "crawler"] {
        let input =
            UpsertConfigRequest::new(ConfigScopeType::Global, "default", json!({"max_pages":101}))
                .namespace(ns);
        error(app.backend().upsert_config(input).await, "invalid_argument");
    }
}

pub async fn c37_runtime_limits(f: Fixture) {
    let app = JobLoom::with_backend("ingest", f.store.clone());
    let cap = |scope| UpsertConfigRequest::new(scope, "default", json!({"global_limit":1}));
    app.upsert_config(cap(ConfigScopeType::Queue))
        .await
        .unwrap();
    let mut first = job();
    first.priority = Priority::HIGH;
    let j1 = f.store.enqueue(first).await.unwrap().job;
    let j2 = f.store.enqueue(job()).await.unwrap().job;
    let rows = f.store.claim(claim("a", 2)).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].job.id, j1.id);
    assert!(f.store.claim(claim("b", 1)).await.unwrap().is_empty());
    f.store.complete(&rows[0].lease(), None).await.unwrap();
    assert_eq!(f.store.claim(claim("b", 1)).await.unwrap()[0].job.id, j2.id);
    app.upsert_config(cap(ConfigScopeType::Global))
        .await
        .unwrap();
    f.store
        .enqueue(EnqueueRequest {
            queue: "other".into(),
            ..job()
        })
        .await
        .unwrap();
    let other = ClaimRequest {
        queue: "other".into(),
        ..claim("a", 1)
    };
    assert!(f.store.claim(other).await.unwrap().is_empty());
}

pub async fn c38_backend_aware_runtime_defaults(f: Fixture) {
    let (poll, tick) = match f.store.mode() {
        BackendMode::Memory => (250, 1000),
        BackendMode::Sqlite => (750, 2000),
        // The PostgreSQL conformance fixture uses polling without LISTEN.
        BackendMode::Postgres => (1000, 2000),
        BackendMode::Redis => (500, 2000),
        BackendMode::RedisMemoryFallback => panic!("tests require a live Redis store"),
    };
    let app = JobLoom::with_backend("ingest", f.store);
    let opts = app.default_runtime_options();
    assert_eq!(opts.poll_interval.as_millis(), poll);
    assert_eq!(opts.scheduler_interval.as_millis(), tick);
}

macro_rules! conformance {
    ($factory:path $(, $reason:literal)?) => {
        macro_rules! check {
            ($case:ident) => {
                $(#[ignore = $reason])?
                #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
                async fn $case() {
                    $crate::support::$case($factory(stringify!($case)).await).await;
                }
            };
        }
        check!(c01_basic_enqueue_claim_complete);
        check!(c02_priority_ordering);
        check!(c03_dedup_key_no_duplicate);
        check!(c04_dedup_in_place_priority_bump);
        check!(c05_delayed_run_at);
        check!(c06_retry_and_explicit_retry_after);
        check!(c07_dlq_manual_retry);
        check!(c08_lease_expiry_and_rescue);
        check!(c09_fencing_token_rejects_stale_worker);
        check!(c10_batch_run_lifecycle_and_pause);
        check!(c11_batch_run_rerun_failed_and_clone);
        check!(c12_batch_run_cancel_invalidates_attempts);
        check!(c13_schedule_cas_single_fire);
        check!(c14_schedule_manual_run_now_and_reentrancy);
        check!(c15_resource_gate_and_cache);
        check!(c17_expired_writer_before_rescue);
        check!(c18_heartbeat_rescue_race);
        check!(c19_run_capacity_race);
        check!(c20_cancel_complete_race);
        check!(c21_active_key_batch_clone_replay);
        check!(c22_typed_worker_filter);
        check!(c23_crashed_schedule_recovery);
        check!(c28_fixed_rate_dispatch);
        check!(c31_worker_registry_lifecycle);
        check!(c32_shared_concurrency_key_cap);
        check!(c33_shared_concurrency_min_interval);
        check!(c34_handler_phase_and_custom_error_code);
        check!(c35_dynamic_config_layered_merge);
        check!(c36_dynamic_config_schema_and_secret_guard);
        check!(c37_runtime_limits);
        check!(c38_backend_aware_runtime_defaults);
        check!(c39_handler_phase_boundaries);
        check!(c40_queue_and_type_intersection);
        check!(c41_pause_claim_serialization);
        check!(c42_bounded_key_progress);
        check!(c43_resource_limit_replacement);
        check!(c44_explicit_cooldown);
        check!(c45_attempt_deadline);
        check!(c46_expiry_without_consumers);
        check!(c47_running_expiry);
        check!(c48_conditional_key_cancel);
        check!(c52_offline_worker_retention);
        check!(c70_queue_priority_and_distribution);
        check!(c71_queue_holes_and_faults);
        check!(c72_shared_queue_tickets);
        check!(c65_two_last_members_one_finish);
        check!(c66_reopened_run_new_generation);
        check!(c67_cancel_versus_last_completion);
        check!(c68_expiry_rescue_and_member_cancel);
        check!(c69_finish_retention_and_large_generation);
        check!(c63_due_cursor_ties_and_ineligible_page);
        check!(c64_heterogeneous_callbacks_and_target_policy);
        check!(c57_enqueue_schedule_competition);
        check!(c58_idle_leader_and_expired_dispatch);
        check!(c59_manual_delivery_identity);
        check!(c60_delivery_dedup_binding);
        check!(c61_retire_recreate_and_stale_tick);
        check!(c62_callback_retirement_fence);
        check!(c77_step_lazy_retry_and_version);
        check!(c78_step_portable_codec);
        check!(c79_step_takeover_fences_old_owner);
        check!(c80_step_capacity_race);
        check!(c81_step_same_key_and_recursion);
        check!(c82_step_replay_and_new_job_isolation);
        check!(c85_step_capability_and_plain_fast_path);
        check!(c86_step_execution_cutoff_and_cancel);
    };
}
pub(crate) use conformance;
