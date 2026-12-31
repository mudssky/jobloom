use async_trait::async_trait;

use super::{Instant, MemoryBackend, MemoryState, missing, new_id, stale, transition};
use crate::backend::{
    LeaderGuard, LeaderLock, ScheduleClaim, ScheduleLease, ScheduleStore, deadline, instant,
    invalid, optional,
};
use crate::{
    JobLoomError, Result, ScheduleDef, ScheduleMode, ScheduleRun, ScheduleRunStatus, ScheduleState,
    TriggerSource,
};

impl MemoryState {
    fn set_paused(&mut self, id: &str, paused: bool, now: Instant) -> Result<ScheduleState> {
        let schedule = self.schedules.get_mut(id).ok_or_else(|| missing(id))?;
        schedule.paused = paused;
        schedule.updated_at = now;
        Ok(schedule.clone())
    }

    fn is_leader(&self, name: &str, holder: &str, generation: i64, now: Instant) -> bool {
        self.leaders.get(name).is_some_and(|proof| {
            proof.holder_id == holder && proof.generation == generation && proof.expires_at > now
        })
    }

    fn check_schedule(&self, req: &ScheduleClaim, now: Instant) -> Result<()> {
        let id = &req.schedule_id;
        let schedule = self.schedules.get(id).ok_or_else(|| missing(id))?;
        if !schedule.enabled {
            return Err(transition("schedule is disabled"));
        }
        if req.instance_id.is_empty() {
            return Err(invalid("missing instance ID"));
        }
        if req.trigger_source == TriggerSource::Schedule {
            let due = req
                .scheduled_for
                .ok_or_else(|| invalid("missing occurrence"))?;
            if schedule.paused
                || req.expected_revision != Some(schedule.revision)
                || schedule.next_run_at != Some(due)
                || due > now
                || req.next_run_at.is_none_or(|next| next <= now)
                || self.last_tick.get(id).is_some_and(|last| *last >= due)
            {
                return Err(transition("stale, paused or not due"));
            }
            if schedule.def.mode == ScheduleMode::Leader
                && !req
                    .generation
                    .is_some_and(|n| self.is_leader("scheduler", &req.instance_id, n, now))
            {
                return Err(stale(id));
            }
        } else if req.scheduled_for.is_some() {
            return Err(invalid(
                "manual/event trigger must not own a scheduled occurrence",
            ));
        }
        if !schedule.def.allow_concurrent
            && self.schedule_leases.iter().any(|(_, sid, _)| sid == id)
        {
            return Err(JobLoomError::ScheduleAlreadyRunning(id.clone()));
        }
        Ok(())
    }

    fn live(&self, lease: &ScheduleLease, now: Instant) -> Result<&ScheduleRun> {
        let run = self
            .schedule_runs
            .get(&lease.schedule_id)
            .and_then(|runs| runs.get(&lease.run_id))
            .ok_or_else(|| missing(&lease.run_id))?;
        if run.instance_id != lease.instance_id
            || run.status != ScheduleRunStatus::Running
            || run.locked_until.is_none_or(|until| until <= now)
        {
            return Err(stale(&lease.run_id));
        }
        Ok(run)
    }

    fn store_execution(&mut self, run: ScheduleRun) {
        let list = self
            .schedule_runs
            .entry(run.schedule_id.clone())
            .or_default();
        if let Some(old) = list.get(&run.id).and_then(|row| row.locked_until) {
            self.schedule_leases
                .remove(&(old, run.schedule_id.clone(), run.id.clone()));
        }
        if let Some(until) = run.locked_until {
            self.schedule_leases
                .insert((until, run.schedule_id.clone(), run.id.clone()));
        }
        list.insert(run.id.clone(), run);
    }

    fn finish(
        &mut self,
        mut run: ScheduleRun,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error_message: Option<String>,
        now: Instant,
    ) -> ScheduleRun {
        run.duration_ms = Some((now - run.started_at).num_milliseconds().max(0));
        run.finished_at = Some(now);
        run.locked_until = None;
        run.status = status;
        run.summary = optional(summary);
        run.error_message = optional(error_message);
        let schedule = self
            .schedules
            .get_mut(&run.schedule_id)
            .expect("existing schedule");
        if schedule.running_run_id.as_ref() == Some(&run.id) {
            schedule.running_run_id = None;
        }
        schedule.last_run_at = Some(now);
        schedule.last_duration_ms = run.duration_ms;
        schedule.last_status = Some(status);
        schedule.last_summary.clone_from(&run.summary);
        schedule.last_error.clone_from(&run.error_message);
        if status == ScheduleRunStatus::Failed {
            schedule.consecutive_failures = schedule.consecutive_failures.saturating_add(1);
        } else if status == ScheduleRunStatus::Completed {
            schedule.consecutive_failures = 0;
        }
        schedule.updated_at = now;
        self.terminal
            .history
            .insert((now, run.schedule_id.clone(), run.id.clone()));
        self.store_execution(run.clone());
        run
    }
}

#[async_trait]
impl ScheduleStore for MemoryBackend {
    async fn upsert_schedule(
        &self,
        mut def: ScheduleDef,
        initial_next_run_at: Option<Instant>,
    ) -> Result<ScheduleState> {
        def.validate()?;
        def.description = optional(def.description);
        let next = initial_next_run_at.map(instant).transpose()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        if let Some(current) = state.schedules.get_mut(&def.id) {
            if current.def != def {
                current.revision = current
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| transition("revision overflow"))?;
                current.def = def;
                current.next_run_at = next;
                current.updated_at = now;
            }
            return Ok(current.clone());
        }
        let schedule = ScheduleState {
            def,
            enabled: true,
            paused: false,
            revision: 1,
            running_run_id: None,
            next_run_at: next,
            last_run_at: None,
            last_status: None,
            last_duration_ms: None,
            last_summary: None,
            last_error: None,
            consecutive_failures: 0,
            updated_at: now,
        };
        state
            .schedules
            .insert(schedule.def.id.clone(), schedule.clone());
        Ok(schedule)
    }

    async fn pause_schedule(&self, schedule_id: &str) -> Result<ScheduleState> {
        self.lock()?
            .set_paused(schedule_id, true, self.current_time())
    }

    async fn resume_schedule(&self, schedule_id: &str) -> Result<ScheduleState> {
        self.lock()?
            .set_paused(schedule_id, false, self.current_time())
    }

    async fn claim_schedule_run(&self, mut req: ScheduleClaim) -> Result<ScheduleRun> {
        req.scheduled_for = req.scheduled_for.map(instant).transpose()?;
        req.next_run_at = req.next_run_at.map(instant).transpose()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        state.check_schedule(&req, now)?;
        let run = ScheduleRun {
            id: new_id(),
            schedule_id: req.schedule_id,
            instance_id: req.instance_id,
            scheduled_for: req.scheduled_for,
            locked_until: Some(deadline(now, req.lease_duration_ms)?),
            trigger_source: req.trigger_source,
            status: ScheduleRunStatus::Running,
            started_at: now,
            finished_at: None,
            duration_ms: None,
            summary: None,
            error_message: None,
        };
        if let Some(due) = run.scheduled_for {
            state.last_tick.insert(run.schedule_id.clone(), due);
        }
        let schedule = state
            .schedules
            .get_mut(&run.schedule_id)
            .expect("validated schedule");
        if !schedule.def.allow_concurrent {
            schedule.running_run_id = Some(run.id.clone());
        }
        if run.scheduled_for.is_some() {
            schedule.next_run_at = req.next_run_at;
        }
        schedule.updated_at = now;
        state.store_execution(run.clone());
        Ok(run)
    }

    async fn heartbeat_schedule_run(
        &self,
        lease: &ScheduleLease,
        lease_duration_ms: i64,
    ) -> Result<()> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let mut run = state.live(lease, now)?.clone();
        run.locked_until = run
            .locked_until
            .max(Some(deadline(now, lease_duration_ms)?));
        state.store_execution(run);
        Ok(())
    }

    async fn finish_schedule_run(
        &self,
        lease: &ScheduleLease,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error_message: Option<String>,
    ) -> Result<ScheduleRun> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let run = state.live(lease, now)?.clone();
        if status == ScheduleRunStatus::Running {
            return Err(invalid("a terminal ScheduleRun status is required"));
        }
        Ok(state.finish(run, status, summary, error_message, now))
    }

    async fn rescue_schedule_leases(&self) -> Result<Vec<String>> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let expired: Vec<_> = state
            .schedule_leases
            .iter()
            .take_while(|(until, _, _)| *until <= now)
            .map(|(_, sid, id)| state.schedule_runs[sid][id].clone())
            .collect();
        Ok(expired
            .into_iter()
            .map(|run| {
                state
                    .finish(
                        run,
                        ScheduleRunStatus::Failed,
                        None,
                        Some("lease_expired".into()),
                        now,
                    )
                    .id
            })
            .collect())
    }
}

#[async_trait]
impl LeaderLock for MemoryBackend {
    async fn try_acquire(
        &self,
        lock_name: &str,
        holder_id: &str,
        ttl_ms: i64,
    ) -> Result<Option<LeaderGuard>> {
        if lock_name.is_empty() || holder_id.is_empty() {
            return Err(invalid("empty lock or holder ID"));
        }
        let mut state = self.lock()?;
        let now = self.current_time();
        let expires_at = deadline(now, ttl_ms)?;
        let generation = if let Some(current) = state.leaders.get(lock_name) {
            if current.expires_at > now {
                return Ok(None);
            }
            current
                .generation
                .checked_add(1)
                .ok_or_else(|| transition("generation exhausted"))?
        } else {
            1
        };
        let guard = LeaderGuard {
            lock_name: lock_name.into(),
            holder_id: holder_id.into(),
            generation,
            expires_at,
        };
        state.leaders.insert(lock_name.into(), guard.clone());
        Ok(Some(guard))
    }

    async fn renew(&self, guard: &LeaderGuard, ttl_ms: i64) -> Result<Option<LeaderGuard>> {
        let mut state = self.lock()?;
        let now = self.current_time();
        if !state.is_leader(&guard.lock_name, &guard.holder_id, guard.generation, now) {
            return Ok(None);
        }
        let live = state
            .leaders
            .get_mut(&guard.lock_name)
            .expect("validated leader");
        live.expires_at = deadline(now, ttl_ms)?;
        Ok(Some(live.clone()))
    }

    async fn release(&self, guard: &LeaderGuard) -> Result<bool> {
        let mut state = self.lock()?;
        let now = self.current_time();
        if !state.is_leader(&guard.lock_name, &guard.holder_id, guard.generation, now) {
            return Ok(false);
        }
        // Keep the generation so a later acquisition by this same holder
        // cannot make a delayed release from the previous term effective.
        state
            .leaders
            .get_mut(&guard.lock_name)
            .expect("validated leader")
            .expires_at = now;
        Ok(true)
    }
}
