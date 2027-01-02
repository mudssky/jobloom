use super::*;
use tokio::sync::oneshot;

#[tokio::test(start_paused = true)]
async fn scheduler_only_signals_without_callbacks_or_workers() {
    let app = timed_loom();
    let options = RuntimeOptions {
        concurrency: 0,
        ..app.default_runtime_options()
    };
    let stop = CancellationToken::new();
    let (started, notification) = oneshot::channel();
    let runtime = app.start_with_started(options, stop.clone(), started);
    tokio::pin!(runtime);
    tokio::select! {
        result = &mut runtime => panic!("exited before cancellation: {result:?}"),
        result = timeout(Duration::from_secs(2), notification) => result.unwrap().unwrap(),
    }
    assert!(
        app.list_workers(WorkerFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    stop.cancel();
    runtime.await.unwrap();
}

fn check_conflict(error: JobLoomError, stage: &str, bound: i64, observed: i64) {
    assert_eq!(error.code(), "invalid_state_transition");
    let detail = error.to_string();
    assert!(
        detail.contains(stage) && detail.contains("nightly"),
        "{detail}"
    );
    assert!(detail.contains(&format!("bound={bound}")), "{detail}");
    assert!(detail.contains(&format!("observed={observed}")), "{detail}");
    assert!(!detail.contains("PRIVATE"));
}

#[tokio::test(start_paused = true)]
async fn stale_future_callback_prevents_startup_until_rebound() {
    let app = timed_loom();
    let db = app.backend();
    let peer = JobLoom::with_backend("peer", db.clone());
    let mut def = ScheduleDef::every("nightly", 86_400);
    def.mode = ScheduleMode::Leader;
    def.description = Some("PRIVATE".into());
    app.register_schedule(def.clone(), || async { Ok(Some("original".into())) })
        .await
        .unwrap();
    let rejected = app
        .register_schedule_with_revision(def.clone(), 0, || async {
            panic!("rejected callback published")
        })
        .await
        .unwrap_err();
    check_conflict(rejected, "register", 0, 1);
    assert_eq!(
        app.trigger_schedule_now("nightly")
            .await
            .unwrap()
            .summary
            .as_deref(),
        Some("original")
    );
    def.name = "PRIVATE change".into();
    let replaced = peer
        .register_schedule_with_revision(def.clone(), 1, || async { Ok(None) })
        .await
        .unwrap();
    peer.register_schedule(ScheduleDef::every("unbound", 1), || async { Ok(None) })
        .await
        .unwrap();
    db.pause_schedule("nightly").await.unwrap();

    let stop = CancellationToken::new();
    let done = stop.clone();
    app.register_job("ready", move |_, _| {
        done.cancel();
        async { ExecutionResult::completed(None) }
    })
    .unwrap();
    let job = app.enqueue("ready", ()).unwrap().send().await.unwrap().job;
    let mut events = app.observe();
    let error = timeout(Duration::from_secs(2), app.start(stop.clone()))
        .await
        .unwrap()
        .unwrap_err();
    check_conflict(error, "start", 1, 2);
    assert!(events.try_recv().is_err());
    assert!(
        db.list_workers(WorkerFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(db.get_job(&job.id).await.unwrap().attempts, 0);
    assert_eq!(
        db.list_schedule_runs("nightly", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
    let row = db.get_schedule("nightly").await.unwrap();
    assert_eq!(row.next_run_at, replaced.next_run_at);
    assert!(row.paused);
    app.register_schedule_with_revision(def, 2, || async { Ok(None) })
        .await
        .unwrap();
    // A caller abandoning its notification must not prevent normal work.
    let (started, notification) = oneshot::channel();
    drop(notification);
    timeout(
        Duration::from_secs(2),
        app.start_with_started(app.default_runtime_options(), stop, started),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(db.get_job(&job.id).await.unwrap().attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn due_conflict_reports_without_consuming_or_blocking_neighbors() {
    let app = timed_loom();
    let db = app.backend();
    let peer = JobLoom::with_backend("peer", db.clone());
    app.register_schedule(ScheduleDef::every("nightly", 60), || async {
        panic!("stale callback ran")
    })
    .await
    .unwrap();
    app.register_schedule(ScheduleDef::every("other", 1), || async { Ok(None) })
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let (started, notification) = oneshot::channel();
    let task = tokio::spawn({
        let app = app.clone();
        let stop = stop.clone();
        async move {
            app.start_with_started(app.default_runtime_options(), stop, started)
                .await
        }
    });
    timeout(Duration::from_secs(2), notification)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !db.list_workers(WorkerFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
    let mut events = app.observe();
    let row = peer
        .register_schedule(ScheduleDef::every("nightly", 1), || async { Ok(None) })
        .await
        .unwrap();
    check_conflict(
        app.trigger_schedule_now("nightly").await.unwrap_err(),
        "manual",
        1,
        2,
    );
    let observed = timeout(Duration::from_secs(2), async {
        (events.recv().await.unwrap(), events.recv().await.unwrap())
    })
    .await
    .unwrap();
    assert_eq!(
        observed,
        (
            Observation::Error {
                code: "invalid_state_transition"
            },
            Observation::ScheduleSettled(ScheduleRunStatus::Completed)
        )
    );
    stop.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(
        db.get_schedule("nightly").await.unwrap().next_run_at,
        row.next_run_at
    );
    assert!(
        db.list_schedule_runs("nightly", Page::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.list_schedule_runs("other", Page::default())
            .await
            .unwrap()
            .len(),
        1
    );
}
