use std::sync::RwLock;

use super::RuntimeOptions;
use crate::{
    CancellationToken, DispatchAction, DispatchRequest, DueCursor, DueSchedules, JobLoom,
    JobLoomError, LeaderGuard, LeadershipState, Result, ScheduleClaim, ScheduleKind, ScheduleMode,
    ScheduleRecord, ScheduleRun,
};
use chrono::{DateTime, Utc};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

const LOCK_NAME: &str = "scheduler";
type Executions = JoinSet<Result<ScheduleRun>>;
type Term = RwLock<Option<LeaderGuard>>;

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
                    let result = self.pass(&mut sweep, options.due_page_size, stop, term,
                                           options.enqueue_leader, &mut executions).await;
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
                guard.is_some(),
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
        enqueue_leader: bool,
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
        let cutoff = if let Some(at) = sweep.cutoff {
            at
        } else {
            stats.clock_reads += 1;
            let now = self.backend.now().await?;
            sweep.cutoff = Some(now);
            now
        };
        stats.cutoff = Some(cutoff);
        if stop.is_cancelled() {
            return Ok(stats);
        }
        let rows = if let Some(dispatch) = self.backend.dispatch_store() {
            stats.due_page_requests = 1;
            dispatch
                .list_due_schedules(DueSchedules {
                    cutoff,
                    limit,
                    after: sweep.after.clone(),
                })
                .await?
        } else {
            // Callback-only third-party adapters on their own layout may
            // retain the legacy inventory path. Built-ins never enter it.
            if self.dispatch_policy.is_some() {
                return Err(crate::dispatch::unsupported());
            }
            let mut records: Vec<_> = self
                .backend
                .list_schedules()
                .await?
                .into_iter()
                .filter(|s| {
                    s.enabled
                        && !s.paused
                        && s.next_run_at.is_some_and(|at| {
                            at <= cutoff
                                && sweep
                                    .after
                                    .as_ref()
                                    .is_none_or(|c| (at, &s.def.id) > (c.next_run_at, &c.id))
                        })
                })
                .map(|state| ScheduleRecord {
                    state,
                    target_kind: ScheduleKind::Callback,
                    target: None,
                    deleted: false,
                    retired_once: false,
                    last_scheduled_for: None,
                })
                .collect();
            records.sort_unstable_by(|a, b| {
                (a.next_run_at, &a.def.id).cmp(&(b.next_run_at, &b.def.id))
            });
            records.truncate(limit);
            records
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
            // Bad historical zones are local to one inspected tuple. No
            // policy call, clock read or persisted cursor change for it.
            if let Err(error) = row.def.normalize_stored() {
                self.observe_error(&error);
                continue;
            }
            let handler = match row.target_kind {
                ScheduleKind::Callback => {
                    let Some(binding) = self.schedule_handler(&row.def.id) else {
                        continue;
                    };
                    if binding.revision != row.revision
                        || row.running_run_id.is_some() && !row.def.allow_concurrent
                    {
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
            let now = self.backend.now().await?;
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
