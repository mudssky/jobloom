use std::ops::Bound::{Excluded, Unbounded};

use async_trait::async_trait;

use super::{Instant, MemoryBackend, MemoryState, conflict, missing};
use crate::backend::{Page, instant};
use crate::dispatch::*;
use crate::{Result, ScheduleDef, ScheduleRun, ScheduleState};

impl ScheduleRecord {
    pub(super) fn public_state(&self) -> ScheduleState {
        let mut state = self.state.clone();
        state.def.project_timezone();
        state
    }

    fn snapshot(&self) -> Self {
        let mut row = self.clone();
        row.def.project_timezone();
        row
    }
}

impl MemoryState {
    pub(super) fn schedule(&self, id: &str) -> Result<&ScheduleRecord> {
        self.schedules.get(id).ok_or_else(|| missing(id))
    }

    /// Index membership follows every change to next_run_at, live status
    /// or pause. The ordinary inventory remains a separate read.
    pub(super) fn save_schedule(&mut self, row: ScheduleRecord) {
        let id = &row.def.id;
        if let Some(at) = self.schedules.get(id).and_then(|s| s.next_run_at) {
            self.due.remove(&(at, id.clone()));
        }
        if let Some(at) = row.next_run_at
            && row.enabled
            && !row.paused
            && !row.deleted
        {
            self.due.insert((at, id.clone()));
        }
        self.schedules.insert(id.clone(), row);
    }

    pub(super) fn store_finished(&mut self, run: ScheduleRun) {
        let sid = run.schedule_id.clone();
        self.terminal.history.insert((
            run.finished_at.expect("finished"),
            sid.clone(),
            run.id.clone(),
        ));
        self.store_execution(run);
        let rows = self.schedule_runs.get_mut(&sid).expect("history");
        let finished = rows.values().filter(|row| row.finished_at.is_some());
        if finished.clone().count() > 100 {
            let oldest = finished
                .min_by_key(|row| (row.started_at, &row.id))
                .expect("bounded history");
            let key = oldest.id.clone();
            self.terminal.history.remove(&(
                oldest.finished_at.expect("finished"),
                sid,
                key.clone(),
            ));
            self.deliveries.remove(&key);
            rows.remove(&key);
        }
    }

    fn delivery(&self, receipt: &ScheduleDelivery) -> ScheduleDelivery {
        let mut row = receipt.clone();
        row.job_status = self.jobs.get(&row.job_id).map(|job| job.status);
        row
    }

    pub(super) fn seal_terminal(&mut self, id: &str) {
        let Some((policy, input)) = self.finish_policies.get(id) else {
            return;
        };
        // Inputs were validated and detached at admission. Only a successful
        // reopen can start another generation, and it checks the i64 ceiling.
        let run = self.runs.get_mut(id).expect("configured Run");
        let (summary, job) = policy.seal(run, input);
        let history = self.finishes.entry(id.to_owned()).or_default();
        history.push_front(summary);
        history.truncate(16);
        if let Some(job) = job {
            self.put_job(job);
        }
    }
}

impl MemoryBackend {
    pub(super) fn register(
        &self,
        def: ScheduleDef,
        target: Option<EnqueueTarget>,
        expected: Option<i64>,
        initial: Option<Instant>,
    ) -> Result<ScheduleRecord> {
        let mut state = self.lock()?;
        let old = state.schedules.get(&def.id).cloned();
        let row = ScheduleRecord::write(old, def, target, expected, initial, self.current_time())?;
        state.save_schedule(row.clone());
        Ok(row)
    }

    pub(super) fn pause(
        &self,
        id: &str,
        expected: Option<i64>,
        paused: bool,
    ) -> Result<ScheduleRecord> {
        let mut state = self.lock()?;
        let mut row = state.schedule(id)?.clone();
        row.set_pause(expected, paused, self.current_time())?;
        state.save_schedule(row.clone());
        Ok(row)
    }
}

#[async_trait]
impl DispatchStore for MemoryBackend {
    async fn schedule_record(&self, id: &str) -> Result<Option<ScheduleRecord>> {
        validate_id(id)?;
        Ok(self.lock()?.schedules.get(id).map(ScheduleRecord::snapshot))
    }

    async fn list_due_schedules(&self, req: DueSchedules) -> Result<Vec<ScheduleRecord>> {
        req.validate()?;
        let state = self.lock()?;
        let cutoff = instant(req.cutoff)?.min(self.current_time());
        let lower = req.after.map_or(Unbounded, |cursor| {
            Excluded((cursor.next_run_at, cursor.id))
        });
        Ok(state
            .due
            .range((lower, Unbounded))
            .take(req.limit)
            .take_while(|(at, _)| *at <= cutoff)
            .map(|(_, id)| state.schedules[id].snapshot())
            .collect())
    }

    async fn declare_schedule(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected: i64,
        initial: Instant,
    ) -> Result<ScheduleRecord> {
        self.register(def, Some(target), Some(expected), Some(initial))
    }

    async fn register_callback(
        &self,
        def: ScheduleDef,
        expected: i64,
        initial: Instant,
    ) -> Result<ScheduleState> {
        Ok(self
            .register(def, None, Some(expected), Some(initial))?
            .state)
    }

    async fn set_schedule_paused(
        &self,
        id: &str,
        expected: i64,
        paused: bool,
    ) -> Result<ScheduleRecord> {
        self.pause(id, Some(expected), paused)
    }

    async fn unregister_schedule(&self, id: &str, expected: i64) -> Result<ScheduleRecord> {
        let mut state = self.lock()?;
        let mut row = state.schedule(id)?.clone();
        let busy = state.schedule_leases.iter().any(|(_, sid, _)| sid == id);
        row.retire(expected, busy, self.current_time())?;
        state.save_schedule(row.clone());
        Ok(row)
    }

    async fn dispatch_schedule(&self, req: DispatchRequest) -> Result<ScheduleDelivery> {
        req.validate()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let mut schedule = state.schedule(&req.schedule_id)?.clone();
        let target = schedule.check_dispatch(&req, state.leaders.get("scheduler"), now)?;
        let id = req.run_id();
        if let Some(existing) = state.deliveries.get(&id) {
            req.prior(existing)?;
            return Ok(state.delivery(existing));
        }
        let owner = target
            .dedup_key
            .as_ref()
            .and_then(|key| state.active_keys.get(&(target.queue.clone(), key.clone())));
        let (job, outcome) = if let Some(owner) = owner {
            let job = state.job(owner)?;
            target.check_owner(job, now)?;
            (job.clone(), DeliveryOutcome::Deduplicated)
        } else {
            let job = target.pending(now)?;
            if state.jobs.contains_key(&job.id) {
                return Err(conflict("job ID"));
            }
            (job, DeliveryOutcome::Enqueued)
        };
        let (run, receipt) = schedule.deliver(&req, id, &job, outcome, now);
        if outcome == DeliveryOutcome::Enqueued {
            state.put_job(job);
        }
        state.save_schedule(schedule);
        state.deliveries.insert(receipt.id.clone(), receipt.clone());
        state.store_finished(run);
        Ok(receipt)
    }
}

#[async_trait]
impl DispatchReader for MemoryBackend {
    async fn list_schedule_definitions(&self, id: Option<&str>) -> Result<Vec<ScheduleDefinition>> {
        let state = self.lock()?;
        if let Some(id) = id {
            validate_id(id)?;
            return Ok(state
                .schedules
                .get(id)
                .map(ScheduleDefinition::from)
                .into_iter()
                .collect());
        }
        let mut rows: Vec<_> = state
            .schedules
            .values()
            .filter(|s| !s.deleted)
            .map(ScheduleDefinition::from)
            .collect();
        rows.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        Ok(rows)
    }

    async fn list_schedule_deliveries(
        &self,
        id: &str,
        page: Page,
    ) -> Result<Vec<ScheduleDelivery>> {
        page.validate()?;
        let state = self.lock()?;
        state.schedule(id)?;
        let mut rows: Vec<_> = state
            .schedule_runs
            .get(id)
            .into_iter()
            .flat_map(|history| history.keys())
            .filter_map(|key| state.deliveries.get(key))
            .filter(|d| {
                page.before.as_ref().is_none_or(|c| {
                    (d.started_at.timestamp_millis(), &d.id) < (c.before_ms, &c.before_id)
                })
            })
            .collect();
        rows.sort_unstable_by(|a, b| (b.started_at, &b.id).cmp(&(a.started_at, &a.id)));
        Ok(rows
            .into_iter()
            .take(page.limit)
            .map(|d| state.delivery(d))
            .collect())
    }
}

#[async_trait]
impl RunFinishStore for MemoryBackend {
    async fn list_run_finishes(&self, id: &str) -> Result<RunFinishHistory> {
        let state = self.lock()?;
        state.run(id)?;
        let rows = state
            .finishes
            .get(id)
            .into_iter()
            .flatten()
            .map(|f| {
                let mut row = f.clone();
                row.job_status = row
                    .job_id
                    .as_ref()
                    .and_then(|jid| state.jobs.get(jid))
                    .map(|j| j.status);
                row
            })
            .collect();
        RunFinishHistory::new(id, rows)
    }
}
