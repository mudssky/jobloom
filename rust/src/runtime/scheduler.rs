use std::sync::RwLock;

use super::{RuntimeOptions, State};
use crate::{
    CancellationToken, DispatchAction, DispatchRequest, DueCursor, DueSchedules, JobLoom,
    JobLoomError, LeaderGuard, LeadershipState, Result, ScheduleClaim, ScheduleKind, ScheduleMode,
    ScheduleRun,
};
use chrono::{DateTime, Utc};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};

const LOCK_NAME: &str = "scheduler";
type Executions = JoinSet<Result<ScheduleRun>>;
type Term = RwLock<Option<LeaderGuard>>;

enum Driver {
    Managed { enqueue_leader: bool },
    Manual { has_guard: bool },
}

#[derive(Default)]
pub(super) struct Scan {
    started: Option<Instant>,
    failures: u64,
    partial: bool,
    dispatch: bool,
}

impl State {
    pub(crate) fn scan_progress(&self) -> (f64, u64) {
        let scan = self.scan.lock().expect("scan progress poisoned");
        (
            scan.started.map_or(0.0, |at| at.elapsed().as_secs_f64()),
            scan.failures,
        )
    }

    pub(super) fn reset_scan(&self) {
        *self.scan.lock().expect("scan progress poisoned") = Scan::default();
    }

    // Called under the callback registry's write lock. The running handle
    // may have an Enqueue policy even if the unregistering clone does not.
    pub(crate) fn callbacks_removed(&self) {
        let mut scan = self.scan.lock().expect("scan progress poisoned");
        if !scan.dispatch {
            *scan = Scan::default();
        }
    }

    fn finish_scan(&self, stop: &CancellationToken, failed: bool, continuing: bool) {
        let mut scan = self.scan.lock().expect("scan progress poisoned");
        if stop.is_cancelled() || scan.started.take().is_none() {
            return;
        }
        if failed {
            scan.failures = scan.failures.saturating_add(1);
            // A cursor can skip a failed tuple. Its remaining pages cannot
            // prove recovery, but retrying a failed initial read can.
            scan.partial |= continuing;
        } else if !continuing {
            if !scan.partial {
                scan.failures = 0;
            }
            scan.partial = false;
        }
    }
}

/// Process-local continuation; never persisted to a Schedule. Reuse this
/// state across ticks to advance past a full page of ineligible definitions.
#[derive(Default)]
pub struct ScheduleSweep {
    cutoff: Option<DateTime<Utc>>,
    after: Option<DueCursor>,
}

/// Bounded work measured separately from renewal and callback execution.
#[derive(Debug, Default)]
pub struct ScheduleTick {
    pub cutoff: Option<DateTime<Utc>>,
    pub due_page_requests: usize,
    pub due_rows: usize,
    pub clock_reads: usize,
    pub inspected: usize,
    pub claim_requests: usize,
    pub dispatched: usize,
    pub first_id: Option<String>,
    pub last_id: Option<String>,
}

impl JobLoom {
    pub(super) async fn scheduler(&self, options: RuntimeOptions, stop: CancellationToken) {
        let initial = if stop.is_cancelled() {
            None
        } else {
            self.elect(&options, None).await
        };
        let term = Term::new(initial);
        // A slow indexed page or a running callback never owns the renewal
        // cadence. Both futures stay supervised by this same runtime task.
        tokio::join!(
            self.keep_leader(&options, &stop, &term),
            self.scan_loop(&options, &stop, &term)
        );
        self.runtime.set_leadership(LeadershipState::Single);
    }

    async fn elect(
        &self,
        options: &RuntimeOptions,
        previous: Option<LeaderGuard>,
    ) -> Option<LeaderGuard> {
        let leader = options.enqueue_leader
            || self
                .schedule_handlers
                .read()
                .expect("schedule registry poisoned")
                .values()
                .any(|binding| binding.mode == ScheduleMode::Leader);
        if !leader {
            if let (Some(authority), Some(proof)) = (self.backend.leader_lock(), previous)
                && let Err(error) = authority.release(&proof).await
            {
                self.observe_error(&error);
            }
            self.runtime.set_leadership(LeadershipState::Single);
            return None;
        }
        if !self.backend.schedule_available() {
            self.runtime.set_leadership(LeadershipState::Unavailable);
            return None;
        }
        let control = async {
            let authority = self.backend.leader_lock().ok_or_else(|| {
                JobLoomError::BackendUnavailable("leader lock not available".into())
            })?;
            let ttl = options.leader_ttl.as_millis() as i64;
            if let Some(proof) = previous {
                authority.renew(&proof, ttl).await
            } else {
                authority
                    .try_acquire(LOCK_NAME, &self.instance_id, ttl)
                    .await
            }
        };
        match timeout(options.leader_ttl / 3, control)
            .await
            .unwrap_or_else(|_| {
                Err(JobLoomError::BackendUnavailable(
                    "leader renewal timeout".into(),
                ))
            }) {
            Ok(proof) => {
                self.runtime.set_leadership(if proof.is_some() {
                    LeadershipState::Leader
                } else {
                    LeadershipState::Standby
                });
                proof
            }
            Err(error) => {
                self.observe_error(&error);
                self.runtime.set_leadership(LeadershipState::Unavailable);
                None
            }
        }
    }

    async fn keep_leader(&self, options: &RuntimeOptions, stop: &CancellationToken, term: &Term) {
        loop {
            let period = self
                .runtime
                .controls
                .borrow()
                .scheduler
                .min(options.leader_ttl / 3);
            tokio::select! {
                biased;
                () = stop.cancelled()=>break,
                () = sleep(period)=>{}
            }
            let previous = term.read().expect("leader term poisoned").clone();
            let next = self.elect(options, previous).await;
            *term.write().expect("leader term poisoned") = next;
        }
        let current = term.write().expect("leader term poisoned").take();
        if let (Some(authority), Some(proof)) = (self.backend.leader_lock(), current)
            && let Err(error) = authority.release(&proof).await
        {
            self.observe_error(&error);
        }
    }

    async fn scan_loop(&self, options: &RuntimeOptions, stop: &CancellationToken, term: &Term) {
        let mut executions = Executions::new();
        let mut sweep = ScheduleSweep::default();
        let mut controls = self.runtime.controls.subscribe();
        let mut tick = interval(controls.borrow_and_update().scheduler);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                Some(done) = executions.join_next(), if !executions.is_empty() => self.finished(done),
                _ = controls.changed() => {
                    let period = controls.borrow_and_update().scheduler;
                    if period != tick.period() {
                        tick = interval(period);
                        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
                    }
                }
                _ = tick.tick() => {
                    let driver = Driver::Managed { enqueue_leader: options.enqueue_leader };
                    let result = self.pass(&mut sweep, options.due_page_size, stop, term,
                                           driver, &mut executions).await;
                    self.runtime.finish_scan(stop, result.is_err(), sweep.after.is_some());
                    if let Err(error) = result {
                        if matches!(error, JobLoomError::FencingMismatch { .. }) || !self.backend.schedule_available() {
                            *term.write().expect("leader term poisoned") = None;
                            self.runtime.set_leadership(LeadershipState::Unavailable);
                        }
                        self.observe_error(&error);
                    }
                }
            }
        }
        while let Some(done) = executions.join_next().await {
            self.finished(done);
        }
    }

    fn finished(&self, done: std::result::Result<Result<ScheduleRun>, tokio::task::JoinError>) {
        match done {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => self.observe_error(&error),
            Err(_) => {
                self.observe_error(&JobLoomError::Internal("schedule callback stopped".into()))
            }
        }
    }

    /// Perform one bounded scheduling pass. A host driving its own ticks
    /// supplies the current scheduler proof, or None for CAS only. This
    /// one-shot API waits for accepted callbacks; start_with does not.
    pub async fn scheduler_tick(
        &self,
        sweep: &mut ScheduleSweep,
        limit: usize,
        guard: Option<&LeaderGuard>,
        stop: &CancellationToken,
    ) -> Result<ScheduleTick> {
        if !(1..=64).contains(&limit) {
            return Err(crate::invalid("invalid due page size"));
        }
        let mut executions = Executions::new();
        let result = self
            .pass(
                sweep,
                limit,
                stop,
                &Term::new(guard.cloned()),
                Driver::Manual {
                    has_guard: guard.is_some(),
                },
                &mut executions,
            )
            .await;
        while let Some(done) = executions.join_next().await {
            self.finished(done);
        }
        result
    }

    async fn pass(
        &self,
        sweep: &mut ScheduleSweep,
        limit: usize,
        stop: &CancellationToken,
        term: &Term,
        driver: Driver,
        executions: &mut Executions,
    ) -> Result<ScheduleTick> {
        let mut stats = ScheduleTick::default();
        if stop.is_cancelled()
            || (self.dispatch_policy.is_none()
                && self
                    .schedule_handlers
                    .read()
                    .expect("schedule registry poisoned")
                    .is_empty())
        {
            return Ok(stats);
        }
        if !self.backend.schedule_available() {
            return Err(JobLoomError::BackendUnavailable(
                "schedule authority unavailable".into(),
            ));
        }
        let enqueue_leader = match driver {
            Driver::Manual { has_guard } => has_guard,
            Driver::Managed { enqueue_leader } => {
                // Serialize with last-callback removal and supervisor reset.
                // A dropped supervisor cancels its child before allowing restart.
                let handlers = self
                    .schedule_handlers
                    .read()
                    .expect("schedule registry poisoned");
                let mut scan = self.runtime.scan.lock().expect("scan progress poisoned");
                if !stop.is_cancelled() && (self.dispatch_policy.is_some() || !handlers.is_empty())
                {
                    scan.dispatch = self.dispatch_policy.is_some();
                    scan.started = Some(Instant::now());
                }
                enqueue_leader
            }
        };
        // Only race stop against discovery reads. A pending claim may have
        // committed; keep supervising it and any accepted callback.
        let cutoff = if let Some(at) = sweep.cutoff {
            at
        } else {
            stats.clock_reads += 1;
            let Some(now) = stop
                .run_until_cancelled(self.backend.now())
                .await
                .transpose()?
            else {
                return Ok(stats);
            };
            sweep.cutoff = Some(now);
            now
        };
        stats.cutoff = Some(cutoff);
        if stop.is_cancelled() {
            return Ok(stats);
        }
        let dispatch = self
            .backend
            .dispatch_store()
            .ok_or_else(crate::dispatch::unsupported)?;
        stats.due_page_requests = 1;
        let page = dispatch.list_due_schedules(DueSchedules {
            cutoff,
            limit,
            after: sweep.after.clone(),
        });
        let Some(rows) = stop.run_until_cancelled(page).await.transpose()? else {
            return Ok(stats);
        };
        if rows.len() > limit {
            return Err(crate::dispatch::corrupt());
        }
        stats.due_rows = rows.len();
        for mut row in rows {
            if stop.is_cancelled() {
                return Ok(stats);
            }
            let due = row.next_run_at.ok_or_else(crate::dispatch::corrupt)?;
            if due > cutoff
                || row.deleted
                || row.paused
                || !row.enabled
                || (row.target_kind == ScheduleKind::Enqueue) != row.target.is_some()
                || sweep
                    .after
                    .as_ref()
                    .is_some_and(|c| (due, &row.def.id) <= (c.next_run_at, &c.id))
            {
                return Err(crate::dispatch::corrupt());
            }
            // Advance on inspection, not on success. On error do not skip
            // the unread portion of this page or reinterpret failure as EOF.
            sweep.after = Some(DueCursor {
                next_run_at: due,
                id: row.def.id.clone(),
            });
            stats.first_id.get_or_insert_with(|| row.def.id.clone());
            stats.last_id = Some(row.def.id.clone());
            stats.inspected += 1;
            // A newer local registration can overtake an in-flight page.
            // Only a current or newer row can prove the binding obsolete.
            let binding = self.schedule_handler(&row.def.id);
            if let Some(local) = &binding
                && (local.revision != row.revision || row.target_kind != ScheduleKind::Callback)
            {
                if row.revision >= local.revision {
                    self.observe_error(&crate::dispatch::stale());
                }
                continue;
            }
            // Unsupported calendars are local to one inspected tuple. No
            // policy call, clock read or persisted cursor change for it.
            if let Err(error) = row.def.normalize_stored() {
                self.observe_error(&error);
                continue;
            }
            let handler = match row.target_kind {
                ScheduleKind::Callback => {
                    let Some(binding) = binding else {
                        continue;
                    };
                    if row.running_run_id.is_some() && !row.def.allow_concurrent {
                        continue;
                    }
                    Some(binding.handler)
                }
                ScheduleKind::Enqueue => {
                    // A managed callback contender may hold a scheduler
                    // proof without opting into Leader Enqueue.
                    if row.def.mode == ScheduleMode::Leader && !enqueue_leader {
                        continue;
                    }
                    let target = row.target.as_ref().ok_or_else(crate::dispatch::corrupt)?;
                    if self
                        .authorize_schedule(DispatchAction::Automatic, &row.def, target)
                        .is_err()
                    {
                        continue;
                    }
                    None
                }
            };
            if stop.is_cancelled() {
                return Ok(stats);
            }
            let generation = if row.def.mode == ScheduleMode::Leader {
                let proof = term.read().expect("leader term poisoned");
                let Some(proof) = proof
                    .as_ref()
                    .filter(|p| p.lock_name == LOCK_NAME && p.holder_id == self.instance_id)
                else {
                    continue;
                };
                Some(proof.generation)
            } else {
                None
            };
            stats.clock_reads += 1;
            let Some(now) = stop
                .run_until_cancelled(self.backend.now())
                .await
                .transpose()?
            else {
                return Ok(stats);
            };
            let next = row.def.next_after(due, now)?;
            if stop.is_cancelled() {
                return Ok(stats);
            }
            stats.claim_requests += 1;
            let result = if let Some(handler) = handler {
                let mut req = ScheduleClaim::automatic(&row.state, &self.instance_id, next);
                req.lease_duration_ms = self.lease_duration_ms;
                req.generation = generation;
                self.backend.claim_schedule_run(req).await.map(|run| {
                    let loom = self.clone();
                    executions.spawn(async move { loom.execute_schedule(run, handler).await });
                })
            } else {
                self.deliver(DispatchRequest::automatic(
                    &row.state,
                    &self.instance_id,
                    next,
                    generation,
                )?)
                .await
                .map(|_| ())
            };
            match result {
                Ok(()) => stats.dispatched += 1,
                Err(
                    JobLoomError::ScheduleAlreadyRunning(_)
                    | JobLoomError::InvalidStateTransition(_)
                    | JobLoomError::AlreadyExists(_)
                    | JobLoomError::NotFound(_),
                ) => {}
                Err(error) => return Err(error),
            }
        }
        if stats.due_rows < limit {
            *sweep = ScheduleSweep::default();
        }
        Ok(stats)
    }
}
