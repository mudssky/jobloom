use super::RuntimeOptions;
use crate::{
    CancellationToken, JobLoom, JobLoomError, LeaderGuard, LeadershipState, Result, ScheduleClaim,
    ScheduleMode, ScheduleRun,
};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, timeout};

const LOCK_NAME: &str = "scheduler";
type Executions = JoinSet<Result<ScheduleRun>>;

impl JobLoom {
    pub(super) async fn scheduler(&self, options: RuntimeOptions, stop: CancellationToken) {
        let mut guard = None;
        let mut executions = Executions::new();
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
                    let result = self.dispatch_due(&options, &stop, &mut guard, &mut executions).await;
                    if let Err(error) = result {
                        guard = None;
                        self.runtime.set_leadership(LeadershipState::Unavailable);
                        self.observe_error(&error);
                    }
                }
            }
        }
        if let (Some(authority), Some(proof)) = (self.backend.leader_lock(), guard)
            && let Err(error) = authority.release(&proof).await
        {
            self.observe_error(&error);
        }
        self.runtime.set_leadership(LeadershipState::Single);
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

    async fn dispatch_due(
        &self,
        options: &RuntimeOptions,
        stop: &CancellationToken,
        guard: &mut Option<LeaderGuard>,
        executions: &mut Executions,
    ) -> Result<()> {
        if self
            .schedule_handlers
            .read()
            .expect("schedule registry poisoned")
            .is_empty()
        {
            return Ok(());
        }
        // A local memory fallback may execute disposable jobs only. Never
        // elect a local substitute for a remote schedule authority.
        if !self.backend.schedule_available() {
            *guard = None;
            self.runtime.set_leadership(LeadershipState::Unavailable);
            return Ok(());
        }
        let schedules = self.backend.list_schedules().await?;
        let needs_guard = schedules.iter().any(|s| {
            s.def.mode == ScheduleMode::Leader && self.schedule_handler(&s.def.id).is_some()
        });
        if needs_guard {
            let authority = self.backend.leader_lock().ok_or_else(|| {
                JobLoomError::BackendUnavailable("leader lock not available".into())
            })?;
            let ttl = options.leader_ttl.as_millis() as i64;
            let previous = guard.take();
            let claim = async {
                if let Some(proof) = previous {
                    authority.renew(&proof, ttl).await
                } else {
                    authority
                        .try_acquire(LOCK_NAME, &self.instance_id, ttl)
                        .await
                }
            };
            *guard = timeout(options.leader_ttl / 3, claim)
                .await
                .map_err(|_| JobLoomError::BackendUnavailable("leader renewal timeout".into()))??;
            self.runtime.set_leadership(if guard.is_some() {
                LeadershipState::Leader
            } else {
                LeadershipState::Standby
            });
        } else if let (Some(authority), Some(proof)) = (self.backend.leader_lock(), guard.take()) {
            authority.release(&proof).await?;
            self.runtime.set_leadership(LeadershipState::Single);
        }
        let now = self.backend.now().await?;
        for state in schedules {
            if stop.is_cancelled() {
                break;
            }
            let Some(due) = state.next_run_at else {
                continue;
            };
            if !state.enabled || state.paused || due > now {
                continue;
            }
            let Some(handler) = self.schedule_handler(&state.def.id) else {
                continue;
            };
            let generation = if state.def.mode == ScheduleMode::Leader {
                let Some(proof) = guard.as_ref() else {
                    continue;
                };
                Some(proof.generation)
            } else {
                None
            };
            let next = match state.def.next_after(due, now) {
                Ok(next) => next,
                Err(error) => {
                    self.observe_error(&error);
                    continue;
                }
            };
            let mut req = ScheduleClaim::automatic(&state, &self.instance_id, next);
            req.lease_duration_ms = self.lease_duration_ms;
            req.generation = generation;
            // The store rechecks both the generation and the observed
            // occurrence. A local health flag alone never authorizes dispatch.
            match self.backend.claim_schedule_run(req).await {
                Ok(run) => {
                    let loom = self.clone();
                    executions.spawn(async move { loom.execute_schedule(run, handler).await });
                }
                Err(
                    JobLoomError::ScheduleAlreadyRunning(_)
                    | JobLoomError::InvalidStateTransition(_),
                ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}
