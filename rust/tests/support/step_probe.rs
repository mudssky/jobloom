//! Count owner operations at the real worker/store boundary. Do not use
//! a timing threshold as a substitute for observing the actual calls.
use super::*;
use async_trait::async_trait;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize};

pub(crate) struct Probe {
    db: Store,
    dispatch: Option<Arc<dyn DispatchStore>>,
    enabled: AtomicBool,
    lookups: AtomicUsize,
    loads: AtomicUsize,
    commits: AtomicUsize,
}

#[async_trait]
impl Backend for Probe {
    fn mode(&self) -> BackendMode {
        self.db.mode()
    }
    async fn now(&self) -> Result<Time> {
        self.db.now().await
    }
    fn dispatch_store(&self) -> Option<&dyn DispatchStore> {
        self.dispatch.as_deref()
    }
    fn step_store(&self) -> Option<&dyn StepStore> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        self.enabled.load(Ordering::SeqCst).then_some(self)
    }
}

#[async_trait]
impl StepStore for Probe {
    async fn load_step(&self, lease: &JobLease, key: &str) -> Result<Option<String>> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if key == "bad@v1" {
            return Err(JobLoomError::InvalidStateTransition("bad archive".into()));
        }
        self.db.step_store().unwrap().load_step(lease, key).await
    }
    async fn commit_step(
        &self,
        lease: &JobLease,
        key: &str,
        raw: &str,
        label: Option<&str>,
    ) -> Result<()> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        self.db
            .step_store()
            .unwrap()
            .commit_step(lease, key, raw, label)
            .await?;
        if key == "lost@v1" {
            return Err(JobLoomError::OutcomeUnknown);
        }
        Ok(())
    }
}

impl Probe {
    /// Forward the base backend operations without optional capabilities.
    pub(super) fn new(db: Store) -> Arc<Self> {
        Self::with_dispatch(db, None)
    }

    pub(crate) fn with_dispatch(db: Store, dispatch: Option<Arc<dyn DispatchStore>>) -> Arc<Self> {
        Arc::new(Self {
            db,
            dispatch,
            enabled: AtomicBool::new(false),
            lookups: AtomicUsize::new(0),
            loads: AtomicUsize::new(0),
            commits: AtomicUsize::new(0),
        })
    }
}

pub async fn c85_step_capability_and_plain_fast_path(f: Fixture) {
    let db = Probe::new(f.store);
    let app = JobLoom::with_backend("probe", db.clone());
    app.register_job("fetch", |ctx, job| async move {
        match job.payload_json.as_str().unwrap() {
            "plain" => (),
            "unsupported" => error(
                ctx.step("x@v1", super::steps::never::<bool>).await,
                "backend_unavailable",
            ),
            "step" => assert!(ctx.step("x@v1", || async { Ok(true) }).await.unwrap()),
            _ => unreachable!(),
        }
        ExecutionResult::completed(None)
    })
    .unwrap();
    let run = async |kind: &str, n: usize| {
        let request = EnqueueRequest::new("fetch", json!(kind));
        db.enqueue_batch(vec![request; n]).await.unwrap();
        let begin = std::time::Instant::now();
        assert_eq!(app.run_once("default", n).await.unwrap(), n);
        begin.elapsed()
    };
    let counts = || {
        (
            db.lookups.load(Ordering::SeqCst),
            db.loads.load(Ordering::SeqCst),
            db.commits.load(Ordering::SeqCst),
        )
    };
    let n = 8;
    let plain = run("plain", n).await;
    assert_eq!(counts(), (0, 0, 0));
    run("unsupported", 1).await;
    assert_eq!(counts(), (1, 0, 0));
    db.enabled.store(true, Ordering::SeqCst);
    let stepped = run("step", n).await;
    assert_eq!(counts(), (n + 1, n, n));
    app.register_job("propagate", |ctx, job| async move {
        ctx.step(job.payload_json.as_str().unwrap(), || async { Ok(true) })
            .await?;
        Ok(ExecutionResult::completed(None))
    })
    .unwrap();
    for (key, code) in [
        ("bad@v1", "invalid_state_transition"),
        ("lost@v1", "outcome_unknown"),
    ] {
        let id = db
            .enqueue(EnqueueRequest::new("propagate", json!(key)))
            .await
            .unwrap()
            .job
            .id;
        error(app.run_once("default", 1).await, code);
        assert_eq!(db.get_job(&id).await.unwrap().status, JobStatus::Running);
    }
    assert_eq!(counts(), (n + 3, n + 2, n + 1));
    eprintln!(
        "C85 {:?}: {n} plain {plain:?} owner calls=0; {n} stepped {stepped:?} loads={n} commits={n}",
        db.mode()
    );
}

// Forward the required pre-step surface unchanged. The Probe exercises
// third-party stores with no reader or owner extension.
macro_rules! forward {
    ($trait:ident { $($method:ident($($arg:ident:$ty:ty),*) -> $ret:ty;)* }) => {
        #[async_trait]
        impl $trait for Probe {
            $(async fn $method(&self, $($arg:$ty),*) -> Result<$ret> {
                self.db.$method($($arg),*).await
            })*
        }
    }
}
forward! { QueueStore {
    enqueue(req: EnqueueRequest) -> EnqueueOutcome;
    enqueue_batch(items: Vec<EnqueueRequest>) -> Vec<Job>;
    claim(req: ClaimRequest) -> Vec<ClaimedJob>;
    heartbeat(lease: &JobLease, lease_duration_ms: i64, phase: Option<String>) -> ();
    complete(lease: &JobLease, result_json: Option<Value>) -> Job;
    fail_or_retry(lease: &JobLease, error_code: Option<String>, error_message: String, retry_at: Option<Time>) -> Job;
    rescue_expired_leases() -> Vec<String>;
    retry_dead_job(job_id: &str) -> Job;
    cancel_job(job_id: &str) -> Job;
}}
forward! { RunStore {
    submit_run(req: SubmitRunRequest) -> Run;
    pause_run(run_id: &str) -> Run;
    resume_run(run_id: &str) -> Run;
    cancel_run(run_id: &str) -> Run;
    rerun_failed(source_run_id: &str, reason: Option<String>) -> Run;
    clone_run(source_run_id: &str, reason: Option<String>) -> Run;
}}
forward! { OpsReader {
    get_job(job_id: &str) -> Job;
    list_jobs(filter: JobFilter) -> Vec<Job>;
    list_attempts(job_id: &str, page: Page) -> Vec<Attempt>;
    queue_stats() -> Vec<QueueStats>;
    get_run(run_id: &str) -> Run;
    list_runs(filter: RunFilter) -> Vec<Run>;
    get_schedule(schedule_id: &str) -> ScheduleState;
    list_schedules() -> Vec<ScheduleState>;
    list_schedule_runs(schedule_id: &str, page: Page) -> Vec<ScheduleRun>;
    list_workers(filter: WorkerFilter) -> Vec<Worker>;
}}
forward! { ScheduleStore {
    upsert_schedule(def: ScheduleDef, initial_next_run_at: Option<Time>) -> ScheduleState;
    pause_schedule(schedule_id: &str) -> ScheduleState;
    resume_schedule(schedule_id: &str) -> ScheduleState;
    claim_schedule_run(req: ScheduleClaim) -> ScheduleRun;
    heartbeat_schedule_run(lease: &ScheduleLease, lease_duration_ms: i64) -> ();
    finish_schedule_run(lease: &ScheduleLease, status: ScheduleRunStatus, summary: Option<String>, error_message: Option<String>) -> ScheduleRun;
    rescue_schedule_leases() -> Vec<String>;
}}
forward! { ConfigStore {
    upsert_config(req: UpsertConfigRequest) -> ConfigEntry;
    delete_config(scope_type: ConfigScopeType, scope_id: &str, namespace: &str) -> bool;
    get_config(scope_type: ConfigScopeType, scope_id: &str, namespace: &str) -> Option<ConfigEntry>;
    upsert_config_schema(namespace: &str, schema: Value, description: Option<String>) -> ConfigSchema;
    get_config_schema(namespace: &str) -> Option<ConfigSchema>;
}}
forward! { WorkerStore {
    upsert_worker(req: WorkerUpsertRequest) -> Worker;
    heartbeat_worker(req: WorkerHeartbeatRequest) -> Worker;
    deregister_worker(worker_id: &str) -> bool;
}}
forward! { ResourceLimitStore {
    set_resource_limit(req: ResourceLimitRequest) -> ResourceLimit;
    delete_resource_limit(resource_key: &str) -> bool;
    get_resource_limit(resource_key: &str) -> Option<ResourceLimit>;
    list_resource_limits() -> Vec<ResourceLimit>;
}}
