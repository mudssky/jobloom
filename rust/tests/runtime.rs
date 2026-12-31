use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use jobloom::*;
use tokio::time::{Instant, sleep, timeout};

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
    for (zone, expression, after, next) in [
        (
            "America/New_York",
            "30 2 * * *",
            "2026-03-08T05:00:00Z",
            "2026-03-09T06:30:00Z",
        ),
        (
            "America/New_York",
            "30 1 * * *",
            "2026-11-01T04:00:00Z",
            "2026-11-01T05:30:00Z",
        ),
        (
            "America/New_York",
            "30 1 * * *",
            "2026-11-01T05:30:00Z",
            "2026-11-02T06:30:00Z",
        ),
        (
            "America/New_York",
            "30 1 * * *",
            "2026-11-01T06:10:00Z",
            "2026-11-02T06:30:00Z",
        ),
        (
            "UTC",
            "5 * * * * *",
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:05Z",
        ),
    ] {
        let mut def = ScheduleDef::cron("s", expression);
        def.timezone = zone.into();
        assert_eq!(
            def.next_after(time(after), time(after)).unwrap(),
            time(next)
        );
    }
    let t = time("2026-01-01T00:00:00Z");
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
