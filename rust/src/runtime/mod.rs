//! The worker, reconciler and scheduler own independent supervised loops.
//! No worker claims a second job while its one available slot is occupied.
mod calendar;
mod chunks;
mod execute;
mod fills;
mod policy;
mod scheduler;

use std::collections::HashSet;
use std::sync::{
    Arc, OnceLock, RwLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::broadcast;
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
    pub concurrency: usize,
    pub poll_interval: Duration,
    pub scheduler_interval: Duration,
    pub rescue_interval: Duration,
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
            concurrency: 1,
            poll_interval: Duration::from_millis(250),
            scheduler_interval: Duration::from_secs(1),
            rescue_interval: Duration::from_secs(5),
            leader_ttl: Duration::from_secs(15),
            shutdown_grace: Duration::from_secs(30),
            worker_metadata: None,
        }
    }
}

impl RuntimeOptions {
    fn validate(&self) -> Result<()> {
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
            || self.leader_ttl / 3 < self.scheduler_interval
        {
            return Err(invalid(
                "invalid queue, worker capacity, cadence or leader TTL",
            ));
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

pub(crate) struct State {
    pub(crate) registry: OnceLock<Arc<crate::monitor::Registry>>,
    running: AtomicBool,
    fills: fills::CacheFills,
    leadership: RwLock<LeadershipState>,
    events: broadcast::Sender<Observation>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            registry: OnceLock::new(),
            running: AtomicBool::new(false),
            fills: fills::CacheFills::default(),
            leadership: RwLock::new(LeadershipState::Single),
            events: broadcast::channel(256).0,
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
        self.0.running.store(false, Ordering::Release);
    }
}

impl JobLoom {
    /// Change the lease on this handle before starting it. Both job and
    /// schedule callbacks are renewed at one third of this duration.
    pub fn with_lease_duration(mut self, lease: Duration) -> Result<Self> {
        if !(3..=86_400_000).contains(&lease.as_millis()) {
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

    /// Run the default queue, scheduler and reconciler until cancellation.
    pub async fn start(&self, stop: CancellationToken) -> Result<()> {
        self.start_with(RuntimeOptions::default(), stop).await
    }

    /// Supervise a runtime. Set concurrency to zero for a scheduler-only node.
    /// A timed-out shutdown aborts outstanding futures without acknowledging
    /// unfinished jobs; the next reconciler can recover them by lease.
    pub async fn start_with(&self, options: RuntimeOptions, stop: CancellationToken) -> Result<()> {
        options.validate()?;
        if self.runtime.running.swap(true, Ordering::AcqRel) {
            return Err(JobLoomError::AlreadyExists("runtime".into()));
        }
        let _running = Running(&self.runtime);
        let mut tasks = JoinSet::new();
        let child = stop.child_token();
        let _cancel = child.clone().drop_guard();
        let registered_queues = options
            .fair_queues
            .clone()
            .unwrap_or_else(|| vec![options.queue.clone()]);
        let mut registered_types: Vec<String> = self
            .job_handlers
            .read()
            .expect("job registry poisoned")
            .keys()
            .cloned()
            .collect();
        registered_types.sort();
        let worker_registration = (options.concurrency > 0).then(|| WorkerUpsertRequest {
            worker_id: self.instance_id.clone(),
            service_name: self.service_name.clone(),
            queues: registered_queues.clone(),
            job_types: registered_types.clone(),
            concurrency: options.concurrency as u32,
            metadata_json: options.worker_metadata.clone(),
            status: WorkerStatus::Online,
            ttl_ms: self.lease_duration_ms,
        });
        let mut worker_registered = false;
        if let Some(req) = worker_registration.clone()
            && !stop.is_cancelled()
        {
            match self.backend.upsert_worker(req).await {
                Ok(_) => worker_registered = true,
                Err(e) if self.backend.mode() != BackendMode::RedisMemoryFallback => {
                    self.observe_error(&e);
                }
                Err(_) => {}
            }
            let loom = self.clone();
            let halt = child.clone();
            let reg = worker_registration.clone().expect("registration");
            let period = Duration::from_millis((self.lease_duration_ms as u64 / 3).max(1));
            tasks.spawn(async move {
                loom.worker_heartbeat_loop(reg, worker_registered, period, halt)
                    .await
            });
        }
        if !registered_types.is_empty() {
            let queues = Arc::new(registered_queues);
            let cursor = Arc::new(AtomicUsize::new(0));
            for _ in 0..options.concurrency {
                let (loom, names, cursor, halt) =
                    (self.clone(), queues.clone(), cursor.clone(), child.clone());
                tasks.spawn(async move {
                    loom.worker(names, cursor, options.poll_interval, halt)
                        .await
                });
            }
        }
        let (loom, config, halt) = (self.clone(), options.clone(), child.clone());
        tasks.spawn(async move { loom.scheduler(config, halt).await });
        let (loom, halt) = (self.clone(), child.clone());
        tasks.spawn(async move { loom.reconciler(options.rescue_interval, halt).await });

        let mut crashed = false;
        tokio::select! {
            () = stop.cancelled() => {},
            result = tasks.join_next() => { crashed = !matches!(result, Some(Ok(()))) || !stop.is_cancelled(); }
        }
        child.cancel();
        if worker_registration.is_some() {
            let mut hb = WorkerHeartbeatRequest::new(&self.instance_id);
            hb.status = Some(WorkerStatus::Draining);
            hb.ttl_ms = self.lease_duration_ms;
            let _ = self.backend.heartbeat_worker(hb).await;
        }
        let drained = timeout(options.shutdown_grace, async {
            while let Some(result) = tasks.join_next().await {
                crashed |= result.is_err();
            }
        })
        .await;
        if drained.is_err() {
            tasks.shutdown().await;
            if worker_registration.is_some() {
                let _ = self.backend.deregister_worker(&self.instance_id).await;
            }
            return Err(JobLoomError::BackendUnavailable(
                "shutdown grace elapsed".into(),
            ));
        }
        if worker_registration.is_some() {
            let _ = self.backend.deregister_worker(&self.instance_id).await;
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
        reg: WorkerUpsertRequest,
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
            let outcome = if !registered {
                self.backend.upsert_worker(reg.clone()).await.map(|_| {
                    registered = true;
                })
            } else {
                let mut hb = WorkerHeartbeatRequest::new(&self.instance_id);
                hb.status = Some(WorkerStatus::Online);
                hb.ttl_ms = self.lease_duration_ms;
                match self.backend.heartbeat_worker(hb).await {
                    Ok(_) => Ok(()),
                    Err(JobLoomError::NotFound(_)) => {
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

    async fn worker(
        &self,
        queues: Arc<Vec<String>>,
        cursor: Arc<AtomicUsize>,
        poll: Duration,
        stop: CancellationToken,
    ) {
        while !stop.is_cancelled() {
            // Reserve only a starting position, never a second lease. No
            // process-wide lock is held over I/O or handler execution.
            let start = cursor.fetch_add(1, Ordering::Relaxed) % queues.len();
            let mut processed = false;
            for offset in 0..queues.len() {
                if stop.is_cancelled() {
                    return;
                }
                let name = &queues[(start + offset) % queues.len()];
                match self.run_once(name, 1).await {
                    Ok(0) => continue,
                    Ok(_) => processed = true,
                    Err(_) => {} // Already observed. Don't reroute a failed claim.
                }
                break;
            }
            if processed {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = self.backend.wait_for_work(&queues[start], poll) => {}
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
            let schedules = if self.backend.schedule_available() {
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
