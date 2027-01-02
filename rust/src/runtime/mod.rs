//! The worker, reconciler and scheduler own independent supervised loops.
//! No worker claims a second job while its one available slot is occupied.
mod bindings;
mod calendar;
mod chunks;
mod execute;
mod fills;
mod maintenance;
pub use maintenance::MaintenanceOptions;
mod policy;
mod queues;
mod scheduler;
pub use queues::{QueuePolicy, QueueSelector, QueueStrategy};
pub use scheduler::{ScheduleSweep, ScheduleTick};

use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, OnceLock, RwLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, broadcast, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

pub use chunks::EnqueueChunks;
pub(crate) use policy::Gate;
pub use policy::JobOptions;

use crate::{
    BackendMode, CancellationToken, JobLoom, JobLoomError, JobStatus, LeadershipState, Result,
    ScheduleRunStatus, WorkerHeartbeatRequest, WorkerStatus, WorkerUpsertRequest, invalid,
};

/// Control loop bounds. The defaults intentionally use a single worker slot.
#[derive(Clone, Debug)]
pub struct RuntimeOptions {
    /// The single strict-priority queue, unless fair_queues is provided.
    pub queue: String,
    /// Rotate across 1–64 distinct queues. Priority is local to each queue.
    pub fair_queues: Option<Vec<String>>,
    /// Explicit start-ticket policy, exclusive with legacy queue selection.
    pub queue_policy: Option<QueuePolicy>,
    /// Opt in as a contender for leader-mode Enqueue schedules.
    pub enqueue_leader: bool,
    /// Indexed rows per scheduler tick (1..=64, no lookahead).
    pub due_page_size: usize,
    pub concurrency: usize,
    pub poll_interval: Duration,
    pub scheduler_interval: Duration,
    pub rescue_interval: Duration,
    /// Independently fenced automatic retention; disabled by default.
    pub maintenance: Option<MaintenanceOptions>,
    pub leader_ttl: Duration,
    pub shutdown_grace: Duration,
    /// Optional non-sensitive metadata stored in the durable worker registry.
    pub worker_metadata: Option<serde_json::Value>,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            queue: "default".into(),
            fair_queues: None,
            queue_policy: None,
            enqueue_leader: false,
            due_page_size: 64,
            concurrency: 1,
            poll_interval: Duration::from_millis(250),
            scheduler_interval: Duration::from_secs(1),
            rescue_interval: Duration::from_secs(5),
            maintenance: None,
            leader_ttl: Duration::from_secs(15),
            shutdown_grace: Duration::from_secs(30),
            worker_metadata: None,
        }
    }
}

impl RuntimeOptions {
    /// Build backend-aware recommended runtime defaults (SQLite vs Postgres vs Redis vs Memory).
    pub fn for_backend(mode: BackendMode) -> Self {
        let poll_ms = match mode {
            BackendMode::Memory => return Self::default(),
            BackendMode::Sqlite => 750,
            BackendMode::Postgres => 2000,
            BackendMode::Redis | BackendMode::RedisMemoryFallback => 500,
        };
        Self {
            poll_interval: Duration::from_millis(poll_ms),
            scheduler_interval: Duration::from_secs(2),
            ..Default::default()
        }
    }

    fn validate(&self) -> Result<()> {
        if !(1..=64).contains(&self.due_page_size) {
            return Err(invalid("invalid due page size"));
        }
        if let Some(policy) = &self.queue_policy {
            if self.fair_queues.is_some() || self.queue != "default" {
                return Err(invalid("conflicting queue policy"));
            }
            policy.validate()?;
        }
        if let Some(queues) = &self.fair_queues {
            if !(1..=64).contains(&queues.len())
                || queues.iter().any(|q| q.trim().is_empty())
                || queues.iter().collect::<HashSet<_>>().len() != queues.len()
            {
                return Err(invalid("fair queues require 1..64 distinct names"));
            }
        } else if self.queue.is_empty() {
            return Err(invalid("empty queue"));
        }
        if let Some(maintenance) = self.maintenance {
            maintenance.validate()?;
        }
        if self.concurrency > 4096
            || [
                self.poll_interval,
                self.scheduler_interval,
                self.rescue_interval,
                self.leader_ttl,
                self.shutdown_grace,
            ]
            .iter()
            .any(|d| *d < Duration::from_millis(1) || d.as_secs() > 86_400)
        {
            return Err(invalid(
                "invalid queue, worker capacity, cadence or leader TTL",
            ));
        }
        if self.leader_ttl < 3 * self.scheduler_interval {
            return Err(JobLoomError::InvalidArgument(format!(
                "leader_ttl must be at least {:?} (3 × scheduler_interval {:?})",
                3 * self.scheduler_interval,
                self.scheduler_interval
            )));
        }
        Ok(())
    }
}

/// Low-cardinality post-commit observations, without business data or raw errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    Settled { status: JobStatus, cache_hit: bool },
    ScheduleSettled(ScheduleRunStatus),
    Rescued { jobs: usize, schedules: usize },
    Error { code: &'static str },
    Leadership(LeadershipState),
}

// Publish one coherent generation to workers, scheduler and presence.
// A new generation interrupts old sleeps, never a running handler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Controls {
    limit: usize,
    status: WorkerStatus,
    poll: Duration,
    scheduler: Duration,
}

impl Controls {
    fn resolve(options: &RuntimeOptions, cfg: &serde_json::Value) -> Self {
        let interval = |key: &str| {
            cfg.get(key)?
                .as_u64()
                .filter(|ms| (1..=86_400_000).contains(ms))
                .map(Duration::from_millis)
        };
        let limit = cfg
            .get("local_limit")
            .and_then(|v| v.as_u64())
            .filter(|n| (1..=4096).contains(n))
            .map_or(options.concurrency, |n| n as usize);
        Self {
            limit,
            status: if cfg.get("draining").and_then(|v| v.as_bool()) == Some(true) {
                WorkerStatus::Draining
            } else {
                WorkerStatus::Online
            },
            poll: interval("poll_interval_ms").unwrap_or(options.poll_interval),
            scheduler: interval("scheduler_interval_ms")
                .filter(|period| *period <= options.leader_ttl / 3)
                .unwrap_or(options.scheduler_interval),
        }
    }
}

pub(crate) struct State {
    pub(crate) registry: OnceLock<Arc<crate::monitor::Registry>>,
    running: AtomicBool,
    scan: std::sync::Mutex<scheduler::Scan>,
    fills: fills::CacheFills,
    leadership: RwLock<LeadershipState>,
    events: broadcast::Sender<Observation>,
    controls: watch::Sender<Controls>,
    in_flight: AtomicUsize,
    slot_available: Notify,
}

impl Default for State {
    fn default() -> Self {
        Self {
            registry: OnceLock::new(),
            running: AtomicBool::new(false),
            scan: Default::default(),
            fills: fills::CacheFills::default(),
            leadership: RwLock::new(LeadershipState::Single),
            events: broadcast::channel(256).0,
            controls: watch::channel(Controls::resolve(
                &RuntimeOptions::default(),
                &serde_json::Value::Null,
            ))
            .0,
            in_flight: AtomicUsize::new(0),
            slot_available: Notify::new(),
        }
    }
}

impl State {
    pub(crate) fn leadership(&self) -> LeadershipState {
        *self.leadership.read().expect("leadership poisoned")
    }

    fn set_leadership(&self, new: LeadershipState) {
        let mut state = self.leadership.write().expect("leadership poisoned");
        if *state != new {
            *state = new;
            self.emit(Observation::Leadership(new));
        }
    }

    pub(crate) fn emit(&self, observation: Observation) {
        if let Some(registry) = self.registry.get() {
            registry.observe(&observation);
        }
        // Unsupported or slow consumers never block renewal/finalization.
        let _ = self.events.send(observation);
    }
}

struct Running<'a>(&'a State);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.set_leadership(LeadershipState::Single);
        self.0.reset_scan();
        self.0.running.store(false, Ordering::Release);
    }
}

impl JobLoom {
    /// Change the lease on this handle before starting it. Both job and
    /// schedule callbacks are renewed at one third of this duration.
    pub fn with_lease_duration(mut self, lease: Duration) -> Result<Self> {
        if !(3..=86_400_000).contains(&lease.as_millis())
            || !lease.subsec_nanos().is_multiple_of(1_000_000)
        {
            return Err(invalid("lease must be 3ms..24h"));
        }
        self.lease_duration_ms = lease.as_millis() as i64;
        Ok(self)
    }

    /// Subscribe to bounded best-effort observations. A lagging subscriber
    /// should fetch a fresh snapshot instead of assuming replay is complete.
    pub fn observe(&self) -> broadcast::Receiver<Observation> {
        self.runtime.events.subscribe()
    }

    pub(crate) fn observe_error(&self, error: &JobLoomError) {
        self.runtime.emit(Observation::Error { code: error.code() });
    }

    /// Run the default queue, scheduler and reconciler with backend-aware defaults until cancellation.
    pub async fn start(&self, stop: CancellationToken) -> Result<()> {
        self.start_with(self.default_runtime_options(), stop).await
    }

    /// Supervise a runtime. Set concurrency to zero for a scheduler-only node.
    /// Check every local callback against the authoritative definition before
    /// starting any work. Rebind stale handlers before retrying on this instance.
    /// A timed-out shutdown aborts outstanding futures without acknowledging
    /// unfinished jobs; the next reconciler can recover them by lease.
    pub async fn start_with(&self, options: RuntimeOptions, stop: CancellationToken) -> Result<()> {
        self.run_managed(options, stop, None).await
    }

    /// Like [`Self::start_with`], but send `()` once after startup checks pass
    /// and the configured loops have launched. Startup failure or early
    /// cancellation drops the sender without sending. A dropped receiver
    /// does not stop the runtime.
    ///
    /// This is not proof of leadership or ongoing health. Keep supervising
    /// the returned future for errors and cancellation after notification.
    pub async fn start_with_started(
        &self,
        options: RuntimeOptions,
        stop: CancellationToken,
        started: oneshot::Sender<()>,
    ) -> Result<()> {
        self.run_managed(options, stop, Some(started)).await
    }

    async fn run_managed(
        &self,
        options: RuntimeOptions,
        stop: CancellationToken,
        mut started: Option<oneshot::Sender<()>>,
    ) -> Result<()> {
        options.validate()?;
        if self.dispatch_policy.is_some() || options.enqueue_leader {
            self.dispatcher()?;
            if options.enqueue_leader && self.dispatch_policy.is_none() {
                return Err(JobLoomError::Forbidden);
            }
        }
        let selector = Arc::new(match options.queue_policy.clone() {
            Some(policy) => QueueSelector::new(policy)?,
            None => QueueSelector::legacy(
                options
                    .fair_queues
                    .clone()
                    .unwrap_or_else(|| vec![options.queue.clone()]),
            )?,
        });
        if options.maintenance.is_some()
            && (self.backend.retention_store().is_none()
                || self.backend.leader_lock().is_none()
                || self.backend.governance_store().is_none())
        {
            return Err(invalid("backend lacks guarded maintenance"));
        }
        if self.runtime.running.swap(true, Ordering::AcqRel) {
            return Err(JobLoomError::AlreadyExists("runtime".into()));
        }
        let _running = Running(&self.runtime);
        self.preflight_callbacks(&stop).await?;
        if stop.is_cancelled() {
            return Ok(());
        }
        let mut tasks = JoinSet::new();
        let child = stop.child_token();
        let _cancel = child.clone().drop_guard();
        let mut registered_types: Vec<String> = self
            .job_handlers
            .read()
            .expect("job registry poisoned")
            .keys()
            .cloned()
            .collect();
        registered_types.sort();
        let queues = selector.queues();
        let mut previous = HashMap::new();
        self.runtime.in_flight.store(0, Ordering::Release);
        self.runtime
            .controls
            .send_replace(Controls::resolve(&options, &serde_json::Value::Null));
        tokio::select! {
            biased;
            () = stop.cancelled() => return Ok(()),
            () = self.sync_configs_once(&queues[0], &options, &mut previous) => {}
        }
        let initial = *self.runtime.controls.borrow();
        let worker_registration = (options.concurrency > 0).then(|| WorkerUpsertRequest {
            worker_id: self.instance_id.clone(),
            service_name: self.service_name.clone(),
            queues: queues.to_vec(),
            job_types: registered_types.clone(),
            concurrency: initial.limit as u32,
            metadata_json: options.worker_metadata.clone(),
            status: initial.status,
            ttl_ms: self.lease_duration_ms,
        });
        if stop.is_cancelled() {
            return Ok(());
        }
        if let Some(reg) = worker_registration.clone() {
            let worker_registered = match self.backend.upsert_worker(reg.clone()).await {
                Ok(_) => true,
                Err(e) if self.backend.mode() != BackendMode::RedisMemoryFallback => {
                    self.observe_error(&e);
                    false
                }
                Err(_) => false,
            };
            let loom = self.clone();
            let halt = child.clone();
            let period = Duration::from_millis((self.lease_duration_ms as u64 / 3).max(1));
            tasks.spawn(async move {
                loom.worker_heartbeat_loop(reg, worker_registered, period, halt)
                    .await
            });
        }
        let (loom, config, halt) = (self.clone(), options.clone(), child.clone());
        tasks.spawn(async move { loom.scheduler(config, halt).await });
        let (loom, halt) = (self.clone(), child.clone());
        tasks.spawn(async move { loom.reconciler(options.rescue_interval, halt).await });
        if let Some(maintenance) = options.maintenance {
            let (loom, halt) = (self.clone(), child.clone());
            tasks.spawn(async move { loom.maintainer(maintenance, halt).await });
        }

        let period = Duration::from_millis((self.lease_duration_ms as u64 / 3).clamp(50, 5000))
            .min(
                (options.poll_interval * 2)
                    .clamp(Duration::from_millis(50), Duration::from_secs(5)),
            );
        let mut spawned = 0;
        let mut crashed = false;
        loop {
            // A scheduler-only process must not gain workers via dynamic config.
            if options.concurrency > 0 && !registered_types.is_empty() {
                let limit = self.runtime.controls.borrow().limit;
                for slot in spawned..limit {
                    let (loom, selector, halt) = (self.clone(), selector.clone(), child.clone());
                    tasks.spawn(async move { loom.worker(selector, slot, halt).await });
                }
                spawned = spawned.max(limit);
            }
            // The first iteration launches the initial worker slots; later
            // iterations only adjust capacity after configuration changes.
            if let Some(sender) = started.take()
                && !stop.is_cancelled()
            {
                let _ = sender.send(());
            }
            tokio::select! {
                () = stop.cancelled() => break,
                result = tasks.join_next() => {
                    crashed = !matches!(result, Some(Ok(()))) || !stop.is_cancelled();
                    break;
                }
                () = self.backend.wait_for_work(&queues[0], period) => {}
            }
            tokio::select! {
                () = stop.cancelled() => break,
                () = self.sync_configs_once(&queues[0], &options, &mut previous) => {}
            }
        }
        child.cancel();
        self.runtime.reset_scan();
        // The grace clock protects handlers even if presence is blocked.
        // Join the write before deregistering; dropping it cannot prove rollback.
        let mark_draining = async {
            if worker_registration.is_some() {
                let mut hb = WorkerHeartbeatRequest::new(&self.instance_id);
                hb.status = Some(WorkerStatus::Draining);
                hb.ttl_ms = self.lease_duration_ms;
                let _ = self.backend.heartbeat_worker(hb).await;
            }
        };
        let drain = async {
            let result = timeout(options.shutdown_grace, async {
                while let Some(result) = tasks.join_next().await {
                    crashed |= result.is_err();
                }
            })
            .await;
            if result.is_err() {
                tasks.shutdown().await;
            }
            result
        };
        let (drained, ()) = tokio::join!(drain, mark_draining);
        if worker_registration.is_some() {
            let _ = self.backend.deregister_worker(&self.instance_id).await;
        }
        if drained.is_err() {
            return Err(JobLoomError::BackendUnavailable(
                "shutdown grace elapsed".into(),
            ));
        }
        if crashed {
            return Err(JobLoomError::Internal(
                "runtime task stopped unexpectedly".into(),
            ));
        }
        Ok(())
    }

    async fn worker_heartbeat_loop(
        &self,
        mut reg: WorkerUpsertRequest,
        mut registered: bool,
        period: Duration,
        stop: CancellationToken,
    ) {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = sleep(period) => {}
            }
            if stop.is_cancelled() {
                return;
            }
            let live = *self.runtime.controls.borrow();
            reg.status = live.status;
            reg.concurrency = live.limit as u32;
            let outcome = if !registered {
                self.backend.upsert_worker(reg.clone()).await.map(|_| {
                    registered = true;
                })
            } else {
                let mut hb = WorkerHeartbeatRequest::new(&self.instance_id);
                hb.status = Some(reg.status);
                hb.concurrency = Some(reg.concurrency);
                hb.ttl_ms = self.lease_duration_ms;
                match self.backend.heartbeat_worker(hb).await {
                    Ok(_) => Ok(()),
                    Err(JobLoomError::NotFound(_)) if !stop.is_cancelled() => {
                        self.backend.upsert_worker(reg.clone()).await.map(|_| ())
                    }
                    Err(e) => Err(e),
                }
            };
            if let Err(e) = outcome
                && !stop.is_cancelled()
                && self.backend.mode() != BackendMode::RedisMemoryFallback
            {
                self.observe_error(&e);
            }
        }
    }

    async fn sync_configs_once(
        &self,
        queue: &str,
        options: &RuntimeOptions,
        previous: &mut HashMap<String, crate::EffectiveConfig>,
    ) {
        let mut namespaces = vec![crate::RUNTIME_NAMESPACE.to_owned()];
        {
            let guard = self
                .config_subscribers
                .read()
                .expect("config subscribers poisoned");
            for ns in guard.keys() {
                if ns != crate::RUNTIME_NAMESPACE {
                    namespaces.push(ns.clone());
                }
            }
        }
        for ns in namespaces {
            let eff = match self
                .get_effective_config(
                    &ns,
                    Some(&self.service_name),
                    Some(queue),
                    Some(&self.instance_id),
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if self.backend.mode() != BackendMode::RedisMemoryFallback {
                        self.observe_error(&e);
                    }
                    continue;
                }
            };
            if previous.get(&ns) == Some(&eff) {
                continue;
            }
            if ns == crate::RUNTIME_NAMESPACE {
                self.runtime
                    .controls
                    .send_replace(Controls::resolve(options, &eff.config));
            }
            let cbs = {
                let guard = self
                    .config_subscribers
                    .read()
                    .expect("config subscribers poisoned");
                guard.get(&ns).cloned().unwrap_or_default()
            };
            for cb in cbs {
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(eff.clone())))
                    .is_err()
                {
                    self.observe_error(&JobLoomError::Internal(
                        "config subscriber panicked".into(),
                    ));
                }
            }
            previous.insert(ns, eff);
        }
    }

    async fn worker(&self, selector: Arc<QueueSelector>, slot: usize, stop: CancellationToken) {
        let mut controls = self.runtime.controls.subscribe();
        while !stop.is_cancelled() {
            let live = *controls.borrow_and_update();
            if live.status == WorkerStatus::Draining || slot >= live.limit {
                tokio::select! {
                    () = stop.cancelled() => return,
                    _ = controls.changed() => continue,
                }
            }
            // Excess slots park on a shrink. Their in-flight work still
            // counts against capacity until its original lease settles.
            if self
                .runtime
                .in_flight
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    (n < live.limit).then_some(n + 1)
                })
                .is_err()
            {
                tokio::select! {
                    () = stop.cancelled() => return,
                    _ = controls.changed() => continue,
                    () = self.runtime.slot_available.notified() => continue,
                }
            }
            let mut start = 0;
            let attempt = async {
                let req = self.claim_request(&selector.queues()[0], 1)?;
                let admit = || {
                    let now = *self.runtime.controls.borrow();
                    !stop.is_cancelled()
                        && now.status != WorkerStatus::Draining
                        && slot < now.limit
                        && self.runtime.in_flight.load(Ordering::Acquire) <= now.limit
                };
                let (first, owner) = selector
                    .probe(req, admit, |req| self.backend.claim(req))
                    .await?;
                start = first;
                if let Some(owner) = owner {
                    self.execute(owner).await?;
                    return Ok::<_, JobLoomError>(true);
                }
                Ok(false)
            }
            .await;
            let processed = attempt.unwrap_or_else(|err| {
                self.observe_error(&err);
                false
            });
            self.runtime.in_flight.fetch_sub(1, Ordering::AcqRel);
            self.runtime.slot_available.notify_one();
            if processed {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                () = stop.cancelled() => return,
                _ = controls.changed() => {},
                () = self.backend.wait_for_work(&selector.queues()[start], live.poll) => {}
            }
        }
    }

    async fn reconciler(&self, every: Duration, stop: CancellationToken) {
        while !stop.is_cancelled() {
            let jobs = self
                .backend
                .rescue_expired_leases()
                .await
                .unwrap_or_else(|e| {
                    self.observe_error(&e);
                    Vec::new()
                });
            // Expiry settles waiting work even when no handlers are present,
            // every queue is paused, or physical cleanup is disabled.
            if !stop.is_cancelled()
                && let Some(store) = self.backend.governance_store()
                && let Err(error) = store.expire_jobs(16).await
            {
                self.observe_error(&error);
            }
            let schedules = if !stop.is_cancelled() && self.backend.schedule_available() {
                self.backend
                    .rescue_schedule_leases()
                    .await
                    .unwrap_or_else(|e| {
                        self.observe_error(&e);
                        Vec::new()
                    })
            } else {
                Vec::new()
            };
            if !jobs.is_empty() || !schedules.is_empty() {
                self.runtime.emit(Observation::Rescued {
                    jobs: jobs.len(),
                    schedules: schedules.len(),
                });
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = sleep(every) => {}
            }
        }
    }
}
