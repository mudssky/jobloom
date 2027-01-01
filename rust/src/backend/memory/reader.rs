use std::collections::BTreeMap;

use async_trait::async_trait;

use super::{Instant, MemoryBackend, missing};
use crate::backend::{JobFilter, OpsReader, Page, RunFilter, WorkerFilter};
use crate::{
    Attempt, DeadJobFilter, Job, JobStatus, QueuePause, QueuePauseFilter, QueueStats, Result, Run,
    ScheduleRun, ScheduleState, Worker,
};

/// Filter before slicing. Sort borrowed references rather than cloning
/// every payload; only the selected page crosses the store boundary.
fn page<'a, T: Clone + 'a>(
    rows: impl Iterator<Item = &'a T>,
    page: Page,
    key: impl Fn(&'a T) -> (Instant, &'a str),
) -> Result<Vec<T>> {
    page.validate()?;
    let mut rows: Vec<_> = rows
        .filter(|row| {
            page.before.as_ref().is_none_or(|cursor| {
                let (ts, id) = key(row);
                (ts.timestamp_millis(), id) < (cursor.before_ms, cursor.before_id.as_str())
            })
        })
        .collect();
    let compare = |a: &&'a T, b: &&'a T| key(b).cmp(&key(a));
    if rows.len() > page.limit {
        rows.select_nth_unstable_by(page.limit, compare);
        rows.truncate(page.limit);
    }
    rows.sort_unstable_by(compare);
    Ok(rows.into_iter().cloned().collect())
}

#[async_trait]
impl OpsReader for MemoryBackend {
    async fn list_job_steps(&self, job_id: &str) -> Result<crate::JobSteps> {
        self.require_steps()?;
        let state = self.lock()?;
        let rows = state.jobs.contains_key(job_id).then(|| {
            state
                .steps
                .get(job_id)
                .into_iter()
                .flatten()
                .map(|r| r.metadata.clone())
                .collect()
        });
        crate::JobSteps::new(job_id, rows)
    }

    fn dispatch_reader(&self) -> Option<&dyn crate::DispatchReader> {
        Some(self)
    }
    fn run_finish_store(&self) -> Option<&dyn crate::RunFinishStore> {
        Some(self)
    }
    async fn get_job(&self, job_id: &str) -> Result<Job> {
        self.lock()?.job(job_id).cloned()
    }

    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>> {
        let state = self.lock()?;
        let matching = state.jobs.values().filter(|job| {
            filter.queue.as_ref().is_none_or(|q| q == &job.queue)
                && filter.job_type.as_ref().is_none_or(|t| t == &job.job_type)
                && filter.status.is_none_or(|s| s == job.status)
                && filter
                    .run_id
                    .as_ref()
                    .is_none_or(|r| Some(r) == job.run_id.as_ref())
        });
        page(matching, filter.page, |j| (j.created_at, &j.id))
    }

    async fn list_queue_pauses(&self, filter: QueuePauseFilter) -> Result<Vec<QueuePause>> {
        filter.validate()?;
        let state = self.lock()?;
        let matching = state
            .pauses
            .values()
            .filter(|row| filter.queue.as_ref().is_none_or(|q| q == &row.queue));
        page(matching, filter.page, |p| (p.paused_at, &p.id))
    }

    async fn preview_dead_jobs(&self, filter: DeadJobFilter) -> Result<Vec<Job>> {
        filter.validate()?;
        let state = self.lock()?;
        let matching = state.jobs.values().filter(|j| {
            j.status == JobStatus::Dead
                && j.run_id.is_none()
                && filter.queue.as_ref().is_none_or(|q| q == &j.queue)
                && filter.job_type.as_ref().is_none_or(|t| t == &j.job_type)
                && filter
                    .error_code
                    .as_ref()
                    .is_none_or(|c| Some(c) == j.last_error_code.as_ref())
                && j.finished_at.is_some_and(|at| {
                    filter.finished_from.is_none_or(|from| at >= from)
                        && filter.finished_before.is_none_or(|before| at < before)
                })
        });
        page(matching, filter.page, |j| {
            (j.finished_at.expect("dead"), &j.id)
        })
    }

    async fn list_attempts(&self, job_id: &str, cursor: Page) -> Result<Vec<Attempt>> {
        let state = self.lock()?;
        state.job(job_id)?;
        let rows = state.attempts.get(job_id).into_iter().flatten();
        page(rows, cursor, |a| (a.started_at, &a.id))
    }

    async fn queue_stats(&self) -> Result<Vec<QueueStats>> {
        let state = self.lock()?;
        let mut by_queue = BTreeMap::new();
        for j in state.jobs.values() {
            let row = by_queue.entry(&j.queue).or_insert_with(|| QueueStats {
                queue: j.queue.clone(),
                pending: 0,
                running: 0,
                retry_wait: 0,
                completed: 0,
                dead: 0,
                cancelled: 0,
            });
            match j.status {
                JobStatus::Pending => row.pending += 1,
                JobStatus::Running => row.running += 1,
                JobStatus::RetryWait => row.retry_wait += 1,
                JobStatus::Completed => row.completed += 1,
                JobStatus::Dead => row.dead += 1,
                JobStatus::Cancelled => row.cancelled += 1,
            }
        }
        Ok(by_queue.into_values().collect())
    }

    async fn get_run(&self, run_id: &str) -> Result<Run> {
        self.lock()?.run(run_id).cloned()
    }

    async fn list_runs(&self, filter: RunFilter) -> Result<Vec<Run>> {
        let state = self.lock()?;
        let rows = state
            .runs
            .values()
            .filter(|r| filter.status.is_none_or(|s| r.status == s));
        page(rows, filter.page, |r| (r.created_at, &r.id))
    }

    async fn get_schedule(&self, schedule_id: &str) -> Result<ScheduleState> {
        self.lock()?
            .schedules
            .get(schedule_id)
            .filter(|s| !s.deleted)
            .map(crate::ScheduleRecord::public_state)
            .ok_or_else(|| missing(schedule_id))
    }

    async fn list_schedules(&self) -> Result<Vec<ScheduleState>> {
        let mut rows: Vec<_> = self
            .lock()?
            .schedules
            .values()
            .filter(|s| !s.deleted)
            .map(crate::ScheduleRecord::public_state)
            .collect();
        rows.sort_by(|a, b| a.def.id.cmp(&b.def.id));
        Ok(rows)
    }

    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        cursor: Page,
    ) -> Result<Vec<ScheduleRun>> {
        let state = self.lock()?;
        if !state.schedules.contains_key(schedule_id) {
            return Err(missing(schedule_id));
        }
        let rows = state
            .schedule_runs
            .get(schedule_id)
            .into_iter()
            .flat_map(|runs| runs.values());
        page(rows, cursor, |r| (r.started_at, &r.id))
    }

    async fn list_workers(&self, filter: WorkerFilter) -> Result<Vec<Worker>> {
        filter.validate()?;
        let state = self.lock()?;
        let now = self.current_time();
        let mut rows: Vec<Worker> = state
            .workers
            .values()
            .cloned()
            .filter_map(|w| w.project(now, &filter))
            .collect();
        rows.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        Ok(rows)
    }

    async fn list_configs(&self, filter: crate::ConfigFilter) -> Result<Vec<crate::ConfigEntry>> {
        if let Some(ref ns) = filter.namespace {
            crate::config::validate_config_namespace(ns)?;
        }
        if let Some(ref sid) = filter.scope_id {
            crate::config::validate_text(sid)?;
        }
        let state = self.lock()?;
        let mut rows: Vec<_> = state
            .configs
            .values()
            .filter(|e| {
                filter.namespace.as_ref().is_none_or(|n| &e.namespace == n)
                    && filter.scope_type.is_none_or(|st| e.scope_type == st)
                    && filter.scope_id.as_ref().is_none_or(|s| &e.scope_id == s)
            })
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            a.namespace
                .cmp(&b.namespace)
                .then_with(|| a.scope_type.as_str().cmp(b.scope_type.as_str()))
                .then_with(|| a.scope_id.cmp(&b.scope_id))
        });
        Ok(rows)
    }

    async fn list_config_schemas(&self) -> Result<Vec<crate::ConfigSchema>> {
        let state = self.lock()?;
        let mut rows: Vec<_> = state.config_schemas.values().cloned().collect();
        rows.sort_by(|a, b| a.namespace.cmp(&b.namespace));
        Ok(rows)
    }
}
