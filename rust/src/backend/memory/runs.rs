use async_trait::async_trait;

use super::{Instant, MemoryBackend, MemoryState, missing, new_id, transition};
use crate::backend::{EnqueueRequest, RunStore, SubmitRunItem, SubmitRunRequest};
use crate::{Job, JobStatus, RerunKind, Result, Run, RunControlStatus, RunStatus};

impl MemoryState {
    pub(super) fn run(&self, id: &str) -> Result<&Run> {
        self.runs.get(id).ok_or_else(|| missing(id))
    }

    fn create_run(
        &mut self,
        req: SubmitRunRequest,
        now: Instant,
        parent: Option<(String, RerunKind)>,
        reason: Option<String>,
    ) -> Result<Run> {
        req.validate()?;
        let id = new_id();
        let jobs = req
            .items
            .into_iter()
            .map(|item| {
                let request = EnqueueRequest {
                    queue: req.queue.clone(),
                    job_type: req.task_type.clone(),
                    item_key: item.item_key,
                    dedup_key: item.dedup_key,
                    concurrency_key: item.concurrency_key,
                    payload_json: item.payload_json,
                    priority: item.priority.unwrap_or_default(),
                    cache_key: item.cache_key,
                    trace_parent: item.trace_parent,
                    execution_timeout_ms: item.execution_timeout_ms,
                    expires_at: item.expires_at,
                    max_attempts: req.max_attempts.unwrap_or(3),
                    ..Default::default()
                }
                .normalized()?;
                let job = Job::pending(request, Some(id.clone()), now);
                job.validate_start(now, parent.is_some())?;
                Ok(job)
            })
            .collect::<Result<Vec<_>>>()?;
        self.preflight(&jobs)?;
        let (parent_run_id, rerun_kind) = parent.unzip();
        let run = Run {
            terminal_generation: 0,
            id: id.clone(),
            task_type: req.task_type,
            queue: req.queue,
            status: RunStatus::Pending,
            control_status: RunControlStatus::Active,
            parent_run_id,
            rerun_kind,
            rerun_reason: reason,
            run_concurrency: req.run_concurrency,
            total_items: jobs.len() as u64,
            running_items: 0,
            completed_items: 0,
            failed_items: 0,
            cancelled_items: 0,
            metadata_json: req.metadata_json,
            created_at: now,
            updated_at: now,
            started_at: None,
            finished_at: None,
        };
        if let Some(policy) = req.on_finish {
            let input = policy.input()?;
            self.finish_policies.insert(id.clone(), (policy, input));
        }
        self.runs.insert(id, run.clone());
        for job in jobs {
            self.put_job(job);
        }
        Ok(run)
    }

    fn copy_run(
        &mut self,
        source: &str,
        kind: RerunKind,
        reason: Option<String>,
        now: Instant,
    ) -> Result<Run> {
        let original = self.run(source)?;
        let members = &self.members[source];
        let items = members
            .iter()
            .map(|id| &self.jobs[id])
            .filter(|j| kind == RerunKind::Clone || j.status == JobStatus::Dead)
            .map(|j| SubmitRunItem {
                execution_timeout_ms: j.execution_timeout_ms,
                expires_at: j.expires_at,
                item_key: j.item_key.clone(),
                dedup_key: j.dedup_key.clone(),
                concurrency_key: j.concurrency_key.clone(),
                payload_json: j.payload_json.clone(),
                priority: Some(j.priority),
                cache_key: j.cache_key.clone(),
                trace_parent: j.trace_parent.clone(),
            })
            .collect();
        let request = SubmitRunRequest {
            on_finish: None,
            task_type: original.task_type.clone(),
            queue: original.queue.clone(),
            run_concurrency: original.run_concurrency,
            // A Run has a single immutable admission budget.
            max_attempts: Some(self.jobs[&members[0]].max_attempts),
            metadata_json: original.metadata_json.clone(),
            items,
        };
        self.create_run(request, now, Some((source.into(), kind)), reason)
    }

    fn set_control(&mut self, id: &str, next: RunControlStatus, now: Instant) -> Result<Run> {
        let run = self.runs.get_mut(id).ok_or_else(|| missing(id))?;
        if run.status.terminal() || run.control_status == next {
            return Err(transition("invalid Run control transition"));
        }
        run.control_status = next;
        run.updated_at = now;
        Ok(run.clone())
    }
}

#[async_trait]
impl RunStore for MemoryBackend {
    async fn submit_run(&self, req: SubmitRunRequest) -> Result<Run> {
        let mut state = self.lock()?;
        state.create_run(req, self.current_time(), None, None)
    }

    async fn pause_run(&self, run_id: &str) -> Result<Run> {
        self.lock()?
            .set_control(run_id, RunControlStatus::Paused, self.current_time())
    }

    async fn resume_run(&self, run_id: &str) -> Result<Run> {
        self.lock()?
            .set_control(run_id, RunControlStatus::Active, self.current_time())
    }

    async fn cancel_run(&self, run_id: &str) -> Result<Run> {
        let mut state = self.lock()?;
        let now = self.current_time();
        if state.run(run_id)?.status.terminal() {
            return Err(transition("cannot cancel a terminal Run"));
        }
        let active: Vec<_> = state.members[run_id]
            .iter()
            .map(|id| &state.jobs[id])
            .filter(|job| job.status.active())
            .cloned()
            .collect();
        state.set_control(run_id, RunControlStatus::Cancelled, now)?;
        for job in active {
            state.cancel(job, now);
        }
        Ok(state.runs[run_id].clone())
    }

    async fn rerun_failed(&self, source_run_id: &str, reason: Option<String>) -> Result<Run> {
        self.lock()?.copy_run(
            source_run_id,
            RerunKind::Failed,
            reason,
            self.current_time(),
        )
    }

    async fn clone_run(&self, source_run_id: &str, reason: Option<String>) -> Result<Run> {
        self.lock()?
            .copy_run(source_run_id, RerunKind::Clone, reason, self.current_time())
    }
}
