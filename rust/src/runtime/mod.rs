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
    CancellationToken, JobLoom, JobLoomError, JobStatus, LeadershipState, Result,
    ScheduleRunStatus, invalid,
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
        if !self
            .job_handlers
            .read()
            .expect("job registry poisoned")
            .is_empty()
        {
            let queues = Arc::new(
                options
                    .fair_queues
                    .clone()
                    .unwrap_or_else(|| vec![options.queue.clone()]),
            );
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
        let drained = timeout(options.shutdown_grace, async {
            while let Some(result) = tasks.join_next().await {
                crashed |= result.is_err();
            }
        })
        .await;
        if drained.is_err() {
            tasks.shutdown().await;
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
