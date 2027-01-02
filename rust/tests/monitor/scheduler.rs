//! Gate the actual due-page read independently of the ordinary metrics reads.
use super::support::Probe;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use jobloom::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Duration, advance, timeout};

type PageRead = (Option<DueCursor>, oneshot::Sender<Result<()>>);

struct Pages {
    db: Arc<MemoryBackend>,
    clock: Arc<AtomicI64>,
    reads: mpsc::UnboundedSender<PageRead>,
    fail_write: AtomicBool,
}

fn unavailable() -> JobLoomError {
    JobLoomError::BackendUnavailable("PRIVATE".into())
}

#[async_trait]
impl DispatchStore for Pages {
    async fn list_due_schedules(&self, req: DueSchedules) -> Result<Vec<ScheduleRecord>> {
        let (release, wait) = oneshot::channel();
        self.reads.send((req.after.clone(), release)).unwrap();
        wait.await.unwrap()?;
        self.db.list_due_schedules(req).await
    }

    async fn dispatch_schedule(&self, req: DispatchRequest) -> Result<ScheduleDelivery> {
        if self.fail_write.swap(false, Ordering::SeqCst) {
            return Err(unavailable());
        }
        self.db.dispatch_schedule(req).await
    }

    async fn schedule_record(&self, id: &str) -> Result<Option<ScheduleRecord>> {
        self.db.schedule_record(id).await
    }

    async fn declare_schedule(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected: i64,
        initial: DateTime<Utc>,
    ) -> Result<ScheduleRecord> {
        self.db
            .declare_schedule(def, target, expected, initial)
            .await
    }

    async fn register_callback(
        &self,
        def: ScheduleDef,
        expected: i64,
        initial: DateTime<Utc>,
    ) -> Result<ScheduleState> {
        self.db.register_callback(def, expected, initial).await
    }

    async fn set_schedule_paused(
        &self,
        id: &str,
        expected: i64,
        paused: bool,
    ) -> Result<ScheduleRecord> {
        self.db.set_schedule_paused(id, expected, paused).await
    }

    async fn unregister_schedule(&self, id: &str, expected: i64) -> Result<ScheduleRecord> {
        self.db.unregister_schedule(id, expected).await
    }
}

fn fixture() -> (JobLoom, Arc<Pages>, mpsc::UnboundedReceiver<PageRead>) {
    let (reads, rx) = mpsc::unbounded_channel();
    let clock = Arc::new(AtomicI64::new(1_767_225_600_000));
    let time = clock.clone();
    let pages = Arc::new(Pages {
        clock,
        db: Arc::new(MemoryBackend::with_clock(move || {
            DateTime::from_timestamp_millis(time.load(Ordering::Relaxed)).unwrap()
        })),
        reads,
        fail_write: AtomicBool::new(false),
    });
    let backend = Probe::with_dispatch(pages.db.clone(), Some(pages.clone()));
    (JobLoom::with_backend("probe", backend), pages, rx)
}

fn start(loom: &JobLoom) -> (CancellationToken, tokio::task::JoinHandle<Result<()>>) {
    let stop = CancellationToken::new();
    let halt = stop.clone();
    let loom = loom.clone();
    let options = RuntimeOptions {
        concurrency: 0,
        due_page_size: 1,
        ..Default::default()
    };
    (
        stop,
        tokio::spawn(async move { loom.start_with(options, halt).await }),
    )
}

async fn page(
    rx: &mut mpsc::UnboundedReceiver<PageRead>,
    after: Option<&str>,
) -> oneshot::Sender<Result<()>> {
    let (cursor, release) = timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cursor.as_ref().map(|c| c.id.as_str()), after);
    release
}

async fn check(monitor: &Monitor, seconds: f64, failures: usize) {
    let metrics = monitor.metrics().await.unwrap();
    for expected in [
        format!("jobloom_scheduler_scan_in_progress_seconds {seconds}"),
        format!("jobloom_scheduler_consecutive_failures {failures}"),
        "jobloom_schedule_lag_seconds 0".to_string(),
    ] {
        assert!(metrics.lines().any(|l| l == expected), "{metrics}");
    }
}

#[tokio::test(start_paused = true)]
async fn managed_scan_failures_clear_only_after_a_clean_sweep() {
    let (loom, pages, mut reads) = fixture();
    let app = loom.with_dispatch_policy("ns", |_| true).unwrap();
    app.declare_schedule(
        ScheduleDef::every("enqueue", 60),
        EnqueueTarget::new("bulk", "fetch"),
        0,
    )
    .await
    .unwrap();
    let (stop, task) = start(&app);
    let first = page(&mut reads, None).await;
    advance(Duration::from_millis(100)).await;
    let monitor = app.monitor();
    for seconds in [0.3, 0.5] {
        advance(Duration::from_millis(200)).await;
        check(&monitor, seconds, 0).await;
    }
    assert!(reads.is_empty());
    first.send(Err(unavailable())).unwrap();
    for failures in [1, 2] {
        let next = page(&mut reads, None).await;
        advance(Duration::from_millis(100)).await;
        check(&monitor, 0.1, failures).await;
        if failures == 1 {
            next.send(Err(unavailable())).unwrap();
        } else {
            // Still empty at the original cutoff. Only the next sweep is due.
            pages.clock.fetch_add(60_000, Ordering::Relaxed);
            next.send(Ok(())).unwrap();
        }
    }

    let admission = page(&mut reads, None).await;
    check(&monitor, 0.0, 0).await;
    pages.fail_write.store(true, Ordering::SeqCst);
    admission.send(Ok(())).unwrap();
    // The failed tuple was inspected, so an empty tail proves nothing.
    // The next sweep must also finish its full page and empty tail.
    for after in [Some("enqueue"), None, Some("enqueue")] {
        let next = page(&mut reads, after).await;
        check(&monitor, 0.0, 1).await;
        next.send(Ok(())).unwrap();
    }
    let next = page(&mut reads, None).await;
    check(&monitor, 0.0, 0).await;
    assert_eq!(
        pages.db.list_jobs(Default::default()).await.unwrap().len(),
        1
    );

    next.send(Err(unavailable())).unwrap();
    let blocked = page(&mut reads, None).await;
    advance(Duration::from_millis(100)).await;
    check(&monitor, 0.1, 1).await;
    stop.cancel();
    task.await.unwrap().unwrap();
    check(&monitor, 0.0, 0).await;

    let (stop, task) = start(&app);
    let _restart = page(&mut reads, None).await;
    assert!(blocked.send(Err(unavailable())).is_err());
    advance(Duration::from_millis(100)).await;
    check(&monitor, 0.1, 0).await;
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_role_and_manual_ticks_do_not_report_managed_scans() {
    let (loom, _, mut reads) = fixture();
    let monitor = loom.monitor();
    let (stop, task) = start(&loom);
    assert!(timeout(Duration::from_secs(2), reads.recv()).await.is_err());
    check(&monitor, 0.0, 0).await;
    let app = loom.with_dispatch_policy("ns", |_| true).unwrap();
    let tick = tokio::spawn(async move {
        app.scheduler_tick(
            &mut ScheduleSweep::default(),
            1,
            None,
            &CancellationToken::new(),
        )
        .await
    });
    let pending = page(&mut reads, None).await;
    advance(Duration::from_millis(100)).await;
    check(&monitor, 0.0, 0).await;
    pending.send(Err(unavailable())).unwrap();
    assert!(tick.await.unwrap().is_err());
    check(&monitor, 0.0, 0).await;
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn retiring_the_last_callback_discards_a_pending_scan() {
    let (app, _, mut reads) = fixture();
    app.register_schedule(ScheduleDef::every("old", 60), || async { Ok(None) })
        .await
        .unwrap();
    let monitor = app.monitor();
    let (stop, task) = start(&app);
    page(&mut reads, None)
        .await
        .send(Err(unavailable()))
        .unwrap();
    let blocked = page(&mut reads, None).await;
    advance(Duration::from_millis(100)).await;
    check(&monitor, 0.1, 1).await;
    app.unregister_schedule("old", 1).await.unwrap();
    check(&monitor, 0.0, 0).await;
    app.register_schedule(ScheduleDef::every("new", 60), || async { Ok(None) })
        .await
        .unwrap();
    blocked.send(Err(unavailable())).unwrap();
    let _new = page(&mut reads, None).await;
    check(&monitor, 0.0, 0).await;
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn stale_bindings_and_slow_failing_handlers_do_not_fail_a_scan() {
    let (app, pages, mut reads) = fixture();
    let monitor = app.monitor();
    let mut events = app.observe();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    app.register_schedule(ScheduleDef::every("callback", 60), move || {
        let gate = gate.clone();
        async move {
            gate.notified().await;
            Err("PRIVATE".into())
        }
    })
    .await
    .unwrap();
    app.register_schedule(ScheduleDef::every("stale", 60), || async {
        panic!("stale")
    })
    .await
    .unwrap();
    pages.clock.fetch_add(60_000, Ordering::Relaxed);
    let (stop, task) = start(&app);
    let first = page(&mut reads, None).await;
    pages
        .db
        .upsert_schedule(
            ScheduleDef::every("stale", 61),
            Some(pages.db.now().await.unwrap()),
        )
        .await
        .unwrap();
    first.send(Ok(())).unwrap();
    page(&mut reads, Some("callback"))
        .await
        .send(Ok(()))
        .unwrap();
    assert_eq!(
        events.recv().await.unwrap(),
        Observation::Error {
            code: "invalid_state_transition"
        }
    );
    advance(Duration::from_millis(100)).await;
    check(&monitor, 0.0, 0).await;
    release.notify_one();
    assert_eq!(
        events.recv().await.unwrap(),
        Observation::ScheduleSettled(ScheduleRunStatus::Failed)
    );
    check(&monitor, 0.0, 0).await;
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn unavailable_authority_does_not_start_a_scan() {
    let app = JobLoom::with_backend(
        "fallback",
        Arc::new(MemoryBackend::as_redis_fallback("offline")),
    )
    .with_dispatch_policy("ns", |_| true)
    .unwrap();
    let monitor = app.monitor();
    let mut events = app.observe();
    let (stop, task) = start(&app);
    timeout(Duration::from_secs(2), async {
        while !matches!(
            events.recv().await.unwrap(),
            Observation::Error {
                code: "backend_unavailable"
            }
        ) {}
    })
    .await
    .unwrap();
    check(&monitor, 0.0, 0).await;
    stop.cancel();
    task.await.unwrap().unwrap();
}
