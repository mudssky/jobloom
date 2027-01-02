use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use jobloom::*;
use tokio::time::{Instant, sleep, timeout};

#[path = "runtime/bindings.rs"]
mod bindings;
#[path = "runtime/governance.rs"]
mod governance;
#[path = "runtime/throughput.rs"]
mod throughput;

fn timed_loom() -> JobLoom {
    // Tie storage time to Tokio's controllable monotonic clock for lease tests.
    let t = Instant::now();
    let backend = MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(1_767_225_600_000 + t.elapsed().as_millis() as i64).unwrap()
    });
    JobLoom::with_backend("clock", Arc::new(backend))
        .with_lease_duration(Duration::from_millis(60))
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn long_handlers_renew_without_phase_updates() {
    let app = timed_loom();
    app.register_job("slow", |_, _| async {
        sleep(Duration::from_millis(350)).await;
        ExecutionResult::completed(None)
    })
    .unwrap();
    let j = app.enqueue("slow", 0).unwrap().send().await.unwrap().job;
    let mut observations = app.observe();
    assert_eq!(app.run_once("default", 1).await.unwrap(), 1);
    assert_eq!(
        observations.recv().await.unwrap(),
        Observation::Settled {
            status: JobStatus::Completed,
            cache_hit: false
        }
    );
    assert_eq!(app.backend().get_job(&j.id).await.unwrap().attempts, 1);
    app.register_schedule(ScheduleDef::every("refresh", 90), || async {
        sleep(Duration::from_millis(250)).await;
        Ok(None)
    })
    .await
    .unwrap();
    let accepted = app.accept_schedule_now("refresh").await.unwrap();
    assert_eq!(accepted.status, ScheduleRunStatus::Running);
    assert_eq!(
        app.accept_schedule_now("refresh").await.unwrap_err().code(),
        "schedule_already_running"
    );
    assert_eq!(
        observations.recv().await.unwrap(),
        Observation::ScheduleSettled(ScheduleRunStatus::Completed)
    );
    assert!(
        app.backend()
            .get_schedule("refresh")
            .await
            .unwrap()
            .running_run_id
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn losing_a_lease_signals_the_handler_and_reports_failure() {
    let app = timed_loom();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    app.register_job("slow", move |ctx, _| {
        let tx = tx.clone();
        async move {
            tx.send(ctx.cancellation).await.unwrap();
            std::future::pending::<ExecutionResult>().await
        }
    })
    .unwrap();
    let j = app.enqueue("slow", 1).unwrap().send().await.unwrap().job;
    let task = tokio::spawn({
        let app = app.clone();
        async move { app.run_once("default", 1).await }
    });
    let token = rx.recv().await.unwrap();
    app.backend().cancel_job(&j.id).await.unwrap();
    timeout(Duration::from_millis(40), token.cancelled())
        .await
        .unwrap();
    assert_eq!(task.await.unwrap().unwrap_err().code(), "fencing_mismatch");
    assert_eq!(
        app.backend().get_job(&j.id).await.unwrap().status,
        JobStatus::Cancelled
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_drains_a_single_slot_and_stops_admissions() {
    let loom = timed_loom();
    let mut events = loom.observe();
    let stop = CancellationToken::new();
    let shutdown = stop.clone();
    loom.register_job("slow", move |_, _| {
        let stop = shutdown.clone();
        async move {
            stop.cancel();
            sleep(Duration::from_millis(100)).await;
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    for n in 0..2 {
        loom.enqueue("slow", n).unwrap().send().await.unwrap();
    }
    timeout(Duration::from_secs(2), loom.start(stop))
        .await
        .unwrap()
        .unwrap();
    let stats = &loom.backend().queue_stats().await.unwrap()[0];
    assert_eq!((stats.pending, stats.running, stats.completed), (1, 0, 1));
    assert!(matches!(
        events.try_recv(),
        Ok(Observation::Settled {
            status: JobStatus::Completed,
            ..
        })
    ));
    assert!(events.is_empty());
}

#[tokio::test(start_paused = true)]
async fn forced_shutdown_does_not_ack_an_incomplete_job() {
    let app = timed_loom();
    let stop = CancellationToken::new();
    let halt = stop.clone();
    app.register_job("hung", move |_, _| {
        halt.cancel();
        std::future::pending::<ExecutionResult>()
    })
    .unwrap();
    let id = app
        .enqueue("hung", ())
        .unwrap()
        .send()
        .await
        .unwrap()
        .job
        .id;
    let options = RuntimeOptions {
        shutdown_grace: Duration::from_millis(90),
        ..Default::default()
    };
    assert!(app.start_with(options, stop).await.is_err());
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        app.backend().rescue_expired_leases().await.unwrap(),
        vec![id]
    );
}

#[test]
fn c28_cron_dst_and_fixed_rate_coalescing() {
    let time = |s: &str| s.parse::<DateTime<Utc>>().unwrap();
    let vectors: serde_json::Value =
        serde_json::from_slice(&std::fs::read("../spec/v1/conformance/timezones.json").unwrap())
            .unwrap();
    let packed: serde_json::Value =
        serde_json::from_str(include_str!("../contracts/timezone-rules.json")).unwrap();
    assert_eq!(vectors["version"], packed["version"]);
    for (alias, canonical) in vectors["names"].as_object().unwrap() {
        assert_eq!(canonical_timezone(alias).unwrap(), canonical);
    }
    for name in vectors["invalid"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .chain([""])
    {
        assert_eq!(
            canonical_timezone(name).unwrap_err().code(),
            "invalid_argument"
        );
        for mut def in [
            ScheduleDef::every("s", 10),
            ScheduleDef::cron("s", "0 * * * *"),
        ] {
            def.timezone = name.into();
            assert_eq!(def.validate().unwrap_err().code(), "invalid_argument");
        }
    }
    assert!(
        ScheduleDef::cron("s", format!("{}* * * * *", " ".repeat(4096)))
            .validate()
            .is_err()
    );
    for expr in vectors["invalid_cron"].as_array().unwrap() {
        let def = ScheduleDef::cron("s", expr.as_str().unwrap());
        assert_eq!(
            def.validate().unwrap_err().code(),
            "invalid_argument",
            "{expr}"
        );
    }
    let t = time("2026-01-01T00:00:00Z");
    for expr in vectors["no_occurrence"].as_array().unwrap() {
        let def = ScheduleDef::cron("s", expr.as_str().unwrap());
        def.validate().unwrap();
        assert_eq!(def.next_after(t, t).unwrap_err().code(), "invalid_argument");
    }
    let mut examples: Vec<[String; 4]> = serde_json::from_value(vectors["cron"].clone()).unwrap();
    examples.extend([
        [
            "America/New_York",
            "30 1 * * *",
            "2026-11-01T06:10:00Z",
            "2026-11-02T06:30:00Z",
        ]
        .map(str::to_owned),
        [
            "UTC",
            "5 * * * * *",
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:05Z",
        ]
        .map(str::to_owned),
    ]);
    for [zone, expression, after, next] in examples {
        let mut def = ScheduleDef::cron("s", expression);
        def.timezone = zone;
        assert_eq!(
            def.next_after(time(&after), time(&after)).unwrap(),
            time(&next),
            "{}",
            def.timezone
        );
    }
    assert_eq!(
        ScheduleDef::every("s", 10)
            .next_after(t, t + chrono::Duration::milliseconds(33500))
            .unwrap(),
        t + chrono::Duration::seconds(40)
    );
    assert!(ScheduleDef::cron("s", "0 28 * * *").validate().is_err());
    assert!(ScheduleDef::cron("s", "0 1 * * 7").validate().is_err());
}

#[tokio::test(start_paused = true)]
async fn scheduler_applies_live_intervals_and_respects_the_leader_ttl() {
    let app = timed_loom();
    let (fired, mut runs) = tokio::sync::mpsc::unbounded_channel();
    app.register_schedule(ScheduleDef::every("s", 1), move || {
        fired.send(()).unwrap();
        async { Ok(None) }
    })
    .await
    .unwrap();
    let stop = CancellationToken::new();
    let runner = {
        let (app, stop) = (app.clone(), stop.clone());
        let options = RuntimeOptions {
            concurrency: 0,
            scheduler_interval: Duration::from_secs(4),
            leader_ttl: Duration::from_secs(12),
            ..Default::default()
        };
        tokio::spawn(async move { app.start_with(options, stop).await })
    };
    let interval = |ms| {
        UpsertConfigRequest::new(
            ConfigScopeType::Global,
            "default",
            serde_json::json!({"scheduler_interval_ms":ms}),
        )
    };
    sleep(Duration::from_millis(200)).await;
    app.upsert_config(interval(50)).await.unwrap();
    // A hot change interrupts the four-second wait; the first tick is due at 1s.
    timeout(Duration::from_secs(1), runs.recv())
        .await
        .unwrap()
        .unwrap();
    app.upsert_config(interval(60000)).await.unwrap();
    // Above TTL / 3 we fall back to the caller's four seconds, not 50ms or 60s.
    assert!(timeout(Duration::from_secs(2), runs.recv()).await.is_err());
    timeout(Duration::from_secs(3), runs.recv())
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    runner.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn c28_two_schedulers_coalesce_once_and_release_leadership() {
    let base = Instant::now();
    let store = Arc::new(MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(1_767_225_600_000 + base.elapsed().as_millis() as i64)
            .unwrap()
    }));
    let nodes = [
        JobLoom::with_backend("a", store.clone()),
        JobLoom::with_backend("b", store.clone()),
    ];
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let start = store.now().await.unwrap();
    for app in &nodes {
        let mut def = ScheduleDef::every("s", 10);
        def.mode = ScheduleMode::Leader;
        let count = count.clone();
        app.register_schedule(def, move || {
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async { Ok(None) }
        })
        .await
        .unwrap();
    }
    tokio::time::advance(Duration::from_millis(33500)).await;
    let stop = CancellationToken::new();
    let handles = nodes.clone().map(|app| {
        let token = stop.clone();
        tokio::spawn(async move { app.start(token).await })
    });
    sleep(Duration::from_millis(1500)).await;
    let roles = nodes.each_ref().map(|app| app.health().leadership);
    assert!(roles.contains(&LeadershipState::Leader));
    assert!(roles.contains(&LeadershipState::Standby));
    stop.cancel();
    for h in handles {
        h.await.unwrap().unwrap();
    }
    assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 1);
    let s = store.get_schedule("s").await.unwrap();
    assert_eq!(
        s.next_run_at.unwrap(),
        start + chrono::Duration::seconds(40)
    );
    assert_eq!(
        store
            .list_schedule_runs("s", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .try_acquire("scheduler", "replacement", 1000)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn start_registers_heartbeats_and_deregisters_worker_with_metadata() {
    let loom = JobLoom::memory()
        .with_lease_duration(Duration::from_millis(180))
        .unwrap();
    loom.register_job("crawl.a", |_ctx, _job| async {
        ExecutionResult::completed(None)
    })
    .unwrap();
    let stop = CancellationToken::new();
    let runner = loom.clone();
    let token = stop.clone();
    let task = tokio::spawn(async move {
        runner
            .start_with(
                RuntimeOptions {
                    fair_queues: Some(vec!["fast".into(), "bulk".into()]),
                    concurrency: 2,
                    poll_interval: Duration::from_millis(20),
                    scheduler_interval: Duration::from_millis(50),
                    rescue_interval: Duration::from_millis(50),
                    leader_ttl: Duration::from_millis(200),
                    worker_metadata: Some(serde_json::json!({"region": "ap-east"})),
                    ..Default::default()
                },
                token,
            )
            .await
    });
    let initial = timeout(Duration::from_secs(2), async {
        loop {
            let rows = loom
                .list_workers(WorkerFilter {
                    status: Some(WorkerStatus::Online),
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(w) = rows.into_iter().next() {
                return w;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(initial.queues, vec!["fast", "bulk"]);
    assert_eq!(initial.job_types, vec!["crawl.a"]);
    assert_eq!(initial.concurrency, 2);
    assert_eq!(
        initial.metadata_json,
        Some(serde_json::json!({"region": "ap-east"}))
    );
    timeout(Duration::from_secs(2), async {
        loop {
            let rows = loom
                .list_workers(WorkerFilter {
                    status: Some(WorkerStatus::Online),
                    ..Default::default()
                })
                .await
                .unwrap();
            if rows
                .first()
                .is_some_and(|w| w.last_heartbeat_at > initial.last_heartbeat_at)
            {
                break;
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    stop.cancel();
    task.await.unwrap().unwrap();
    let after = loom
        .list_workers(WorkerFilter {
            status: Some(WorkerStatus::Offline),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].worker_id, initial.worker_id);
    assert_eq!(after[0].status, WorkerStatus::Offline);
}

#[tokio::test]
async fn handler_set_phase_and_permanent_with_code_ergonomics() {
    for bad in ["", "UPPER", "1bad", "a/b", &"a".repeat(65)] {
        assert_eq!(
            ExecutionResult::permanent_with_code(bad, "msg")
                .unwrap_err()
                .code(),
            "invalid_argument"
        );
    }
    let loom = JobLoom::memory();
    loom.register_job("auth_fail", |ctx, _job| async move {
        ctx.set_phase("fetch_page_1").await.unwrap();
        ctx.set_phase("page_3_of_10").await.unwrap();
        assert_eq!(
            ctx.set_phase("x".repeat(65)).await.unwrap_err().code(),
            "invalid_argument"
        );
        ExecutionResult::permanent_with_code("auth_required", "credentials expired").unwrap()
    })
    .unwrap();
    let j = loom
        .enqueue("auth_fail", serde_json::json!({}))
        .unwrap()
        .max_attempts(3)
        .send()
        .await
        .unwrap()
        .job;
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    let settled = loom.backend().get_job(&j.id).await.unwrap();
    assert_eq!(settled.status, JobStatus::Dead);
    assert_eq!(settled.attempts, 1);
    assert_eq!(settled.phase.as_deref(), Some("page_3_of_10"));
    assert_eq!(settled.last_error_code.as_deref(), Some("auth_required"));
    let attempts = loom
        .backend()
        .list_attempts(&j.id, Page::default())
        .await
        .unwrap();
    assert_eq!(attempts[0].status, AttemptStatus::Failed);
    assert_eq!(attempts[0].phase.as_deref(), Some("page_3_of_10"));
    assert_eq!(attempts[0].error_code.as_deref(), Some("auth_required"));
}

#[tokio::test(start_paused = true)]
async fn callback_leadership_does_not_enable_managed_leader_enqueue() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for opt_in in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let app=timed_loom().with_dispatch_policy("mixed",move |request|{
            if matches!(request,DispatchAuthorization::Schedule {action:DispatchAction::Automatic,schedule,..} if schedule.mode==ScheduleMode::Leader) {
                seen.fetch_add(1,Ordering::SeqCst);
            }
            true
        }).unwrap();
        let mut cb = ScheduleDef::every("callback", 10);
        cb.mode = ScheduleMode::Leader;
        app.register_schedule(cb, || async { Ok(None) })
            .await
            .unwrap();
        for (id, mode) in [("auto", ScheduleMode::Leader), ("cas", ScheduleMode::Cas)] {
            let mut def = ScheduleDef::every(id, 10);
            def.mode = mode;
            app.declare_schedule(def, EnqueueTarget::new("bulk", "refresh"), 0)
                .await
                .unwrap();
        }
        let b = app.backend();
        let due = b.get_schedule("auto").await.unwrap().next_run_at;
        tokio::time::advance(Duration::from_secs(10)).await;
        let stop = CancellationToken::new();
        let node = app.clone();
        let halt = stop.clone();
        let task = tokio::spawn(async move {
            node.start_with(
                RuntimeOptions {
                    enqueue_leader: opt_in,
                    concurrency: 0,
                    ..Default::default()
                },
                halt,
            )
            .await
        });
        sleep(Duration::from_millis(1500)).await;
        assert_eq!(app.health().leadership, LeadershipState::Leader);
        assert_eq!(
            b.list_schedule_runs("callback", Page::default())
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            app.list_schedule_deliveries("cas", Page::default())
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            app.list_schedule_deliveries("auto", Page::default())
                .await
                .unwrap()
                .len(),
            usize::from(opt_in)
        );
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(opt_in));
        stop.cancel();
        task.await.unwrap().unwrap();
        if !opt_in {
            assert_eq!(b.get_schedule("auto").await.unwrap().next_run_at, due);
            // A host driving scheduler_tick intentionally supplies a proof.
            let proof = b
                .leader_lock()
                .unwrap()
                .try_acquire("scheduler", &app.health().instance_id, 3000)
                .await
                .unwrap()
                .unwrap();
            let tick = app
                .scheduler_tick(
                    &mut ScheduleSweep::default(),
                    64,
                    Some(&proof),
                    &CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(tick.dispatched, 1);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 2);
    }
}
