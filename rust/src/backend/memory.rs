use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::backend::{
    Backend, ClaimRequest, ClaimedJob, EnqueueOutcome, EnqueueRequest, JobFilter, SubmitRunRequest,
};
use crate::error::{JobLoomError, Result};
use crate::types::{
    Attempt, AttemptStatus, BackendMode, Job, JobStatus, Priority, QueueStats, RerunKind, Run,
    RunControlStatus, RunStatus, ScheduleDef, ScheduleRun, ScheduleRunStatus, ScheduleState,
    TriggerSource,
};

#[derive(Default)]
struct MemoryState {
    runs: HashMap<String, Run>,
    jobs: HashMap<String, Job>,
    attempts: HashMap<String, Vec<Attempt>>,
    schedules: HashMap<String, ScheduleState>,
    schedule_runs: HashMap<String, Vec<ScheduleRun>>,
    cache: HashMap<String, (Value, Option<DateTime<Utc>>)>,
}

/// Zero-dependency in-memory reference backend implementing the full `spec/v1` contract.
/// Also serves as the local fallback delegate for `Redis` when `FallbackPolicy::FallbackMemory` is enabled.
#[derive(Default)]
pub struct MemoryBackend {
    state: Mutex<MemoryState>,
    mode_override: Option<BackendMode>,
    degraded_reason: Option<String>,
}

impl MemoryBackend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a fallback instance that advertises `redis_memory_fallback` in health checks.
    pub fn as_redis_fallback(reason: impl Into<String>) -> Self {
        Self {
            state: Mutex::new(MemoryState::default()),
            mode_override: Some(BackendMode::RedisMemoryFallback),
            degraded_reason: Some(reason.into()),
        }
    }

    fn recompute_run_counters(state: &mut MemoryState, run_id: &str, now: DateTime<Utc>) {
        let mut total = 0u64;
        let mut completed = 0u64;
        let mut failed = 0u64;
        let mut cancelled = 0u64;
        let mut running = 0u64;
        let mut pending = 0u64;

        for job in state.jobs.values() {
            if job.run_id.as_deref() != Some(run_id) {
                continue;
            }
            total += 1;
            match job.status {
                JobStatus::Completed => completed += 1,
                JobStatus::Dead => failed += 1,
                JobStatus::Cancelled => cancelled += 1,
                JobStatus::Running => running += 1,
                JobStatus::Pending | JobStatus::RetryWait => pending += 1,
            }
        }

        if let Some(run) = state.runs.get_mut(run_id) {
            run.total_items = total;
            run.completed_items = completed;
            run.failed_items = failed;
            run.cancelled_items = cancelled;
            run.updated_at = now;

            if run.control_status == RunControlStatus::Cancelled {
                run.status = RunStatus::Cancelled;
                if run.finished_at.is_none() {
                    run.finished_at = Some(now);
                }
                return;
            }

            if running > 0 {
                run.status = RunStatus::Running;
                if run.started_at.is_none() {
                    run.started_at = Some(now);
                }
            } else if pending == 0 && total > 0 {
                run.finished_at = Some(now);
                run.status = if failed == 0 && cancelled == 0 {
                    RunStatus::Completed
                } else if completed == 0 {
                    RunStatus::Failed
                } else {
                    RunStatus::PartialFailed
                };
            }
        }
    }
}

#[async_trait]
impl Backend for MemoryBackend {
    fn mode(&self) -> BackendMode {
        self.mode_override.unwrap_or(BackendMode::Memory)
    }

    fn degraded_reason(&self) -> Option<String> {
        self.degraded_reason.clone()
    }

    async fn enqueue(&self, req: EnqueueRequest) -> Result<EnqueueOutcome> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let now = Utc::now();
        let run_at = req.run_at.unwrap_or(now);

        if let Some(dedup_key) = req.dedup_key.as_deref().filter(|s| !s.is_empty()) {
            let existing_id = state
                .jobs
                .values()
                .find(|j| {
                    j.queue == req.queue
                        && j.dedup_key.as_deref() == Some(dedup_key)
                        && matches!(
                            j.status,
                            JobStatus::Pending | JobStatus::RetryWait | JobStatus::Running
                        )
                })
                .map(|j| j.id.clone());

            if let Some(existing_id) = existing_id {
                let job = state.jobs.get_mut(&existing_id).expect("job exists");
                let mut priority_bumped = false;
                if matches!(job.status, JobStatus::Pending | JobStatus::RetryWait)
                    && req.priority > job.priority
                {
                    job.priority = req.priority;
                    if run_at < job.run_at {
                        job.run_at = run_at;
                    }
                    job.updated_at = now;
                    priority_bumped = true;
                }
                return Ok(EnqueueOutcome {
                    job: job.clone(),
                    deduplicated: true,
                    priority_bumped,
                });
            }
        }

        let job = Job {
            id: Uuid::new_v4().to_string(),
            run_id: req.run_id.clone(),
            queue: req.queue,
            job_type: req.job_type,
            item_key: req.item_key,
            dedup_key: req.dedup_key,
            priority: req.priority,
            status: JobStatus::Pending,
            payload_json: req.payload_json,
            result_json: None,
            phase: None,
            attempts: 0,
            max_attempts: req.max_attempts.max(1),
            fencing_token: 0,
            active_attempt_id: None,
            locked_by: None,
            locked_until: None,
            run_at,
            last_error_code: None,
            last_error_message: None,
            created_at: now,
            started_at: None,
            finished_at: None,
            updated_at: now,
        };
        let run_id = job.run_id.clone();
        state.jobs.insert(job.id.clone(), job.clone());
        if let Some(rid) = run_id.as_deref() {
            Self::recompute_run_counters(&mut state, rid, now);
        }

        Ok(EnqueueOutcome {
            job,
            deduplicated: false,
            priority_bumped: false,
        })
    }

    async fn claim(&self, req: ClaimRequest) -> Result<Vec<ClaimedJob>> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let mut candidates: Vec<(Priority, DateTime<Utc>, String)> = state
            .jobs
            .values()
            .filter(|j| {
                if j.queue != req.queue
                    || !matches!(j.status, JobStatus::Pending | JobStatus::RetryWait)
                    || j.run_at > req.now
                {
                    return false;
                }
                if let Some(rid) = j.run_id.as_deref()
                    && let Some(run) = state.runs.get(rid)
                    && run.control_status != RunControlStatus::Active
                {
                    return false;
                }
                true
            })
            .map(|j| (j.priority, j.run_at, j.id.clone()))
            .collect();

        // Highest priority first, then earliest run_at.
        candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

        let mut claimed = Vec::new();
        for (_, _, job_id) in candidates.into_iter().take(req.limit) {
            let attempt_id = Uuid::new_v4().to_string();
            let locked_until = req.now + Duration::milliseconds(req.lease_duration_ms.max(1));

            let (job_clone, attempt, run_id) = {
                let job = state.jobs.get_mut(&job_id).expect("candidate exists");
                job.status = JobStatus::Running;
                job.attempts += 1;
                job.fencing_token += 1;
                job.active_attempt_id = Some(attempt_id.clone());
                job.locked_by = Some(req.worker_id.clone());
                job.locked_until = Some(locked_until);
                if job.started_at.is_none() {
                    job.started_at = Some(req.now);
                }
                job.updated_at = req.now;

                let attempt = Attempt {
                    id: attempt_id,
                    job_id: job.id.clone(),
                    attempt_no: job.attempts,
                    fencing_token: job.fencing_token,
                    worker_id: req.worker_id.clone(),
                    status: AttemptStatus::Running,
                    phase: None,
                    error_code: None,
                    error_message: None,
                    result_json: None,
                    started_at: req.now,
                    finished_at: None,
                };
                (job.clone(), attempt, job.run_id.clone())
            };

            state
                .attempts
                .entry(job_id.clone())
                .or_default()
                .push(attempt.clone());
            if let Some(rid) = run_id.as_deref() {
                Self::recompute_run_counters(&mut state, rid, req.now);
            }
            claimed.push(ClaimedJob {
                job: job_clone,
                attempt,
            });
        }

        Ok(claimed)
    }

    async fn heartbeat(
        &self,
        job_id: &str,
        attempt_id: &str,
        fencing_token: i64,
        lease_duration_ms: i64,
        phase: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let job = state
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| JobLoomError::NotFound(job_id.to_string()))?;

        if job.status != JobStatus::Running
            || job.fencing_token != fencing_token
            || job.active_attempt_id.as_deref() != Some(attempt_id)
        {
            return Err(JobLoomError::FencingMismatch {
                job_id: job_id.to_string(),
            });
        }

        job.locked_until = Some(now + Duration::milliseconds(lease_duration_ms.max(1)));
        if let Some(p) = &phase {
            job.phase = Some(p.clone());
        }
        job.updated_at = now;

        if let Some(list) = state.attempts.get_mut(job_id)
            && let Some(att) = list.iter_mut().find(|a| a.id == attempt_id)
            && let Some(p) = phase
        {
            att.phase = Some(p);
        }
        Ok(())
    }

    async fn complete(
        &self,
        job_id: &str,
        attempt_id: &str,
        fencing_token: i64,
        result_json: Option<Value>,
        now: DateTime<Utc>,
    ) -> Result<Job> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let (job_clone, run_id) = {
            let job = state
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| JobLoomError::NotFound(job_id.to_string()))?;

            if job.status != JobStatus::Running
                || job.fencing_token != fencing_token
                || job.active_attempt_id.as_deref() != Some(attempt_id)
            {
                return Err(JobLoomError::FencingMismatch {
                    job_id: job_id.to_string(),
                });
            }

            job.status = JobStatus::Completed;
            job.result_json = result_json.clone();
            job.active_attempt_id = None;
            job.locked_by = None;
            job.locked_until = None;
            job.finished_at = Some(now);
            job.updated_at = now;
            (job.clone(), job.run_id.clone())
        };

        if let Some(list) = state.attempts.get_mut(job_id)
            && let Some(att) = list.iter_mut().find(|a| a.id == attempt_id)
        {
            att.status = AttemptStatus::Completed;
            att.result_json = result_json;
            att.finished_at = Some(now);
        }
        if let Some(rid) = run_id.as_deref() {
            Self::recompute_run_counters(&mut state, rid, now);
        }
        Ok(job_clone)
    }

    async fn fail_or_retry(
        &self,
        job_id: &str,
        attempt_id: &str,
        fencing_token: i64,
        error_code: Option<String>,
        error_message: String,
        retry_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Job> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let (job_clone, run_id, will_retry) = {
            let job = state
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| JobLoomError::NotFound(job_id.to_string()))?;

            if job.status != JobStatus::Running
                || job.fencing_token != fencing_token
                || job.active_attempt_id.as_deref() != Some(attempt_id)
            {
                return Err(JobLoomError::FencingMismatch {
                    job_id: job_id.to_string(),
                });
            }

            let will_retry = retry_at.is_some() && job.attempts < job.max_attempts;
            job.last_error_code = error_code.clone();
            job.last_error_message = Some(error_message.clone());
            job.active_attempt_id = None;
            job.locked_by = None;
            job.locked_until = None;
            job.updated_at = now;

            if let Some(next_at) = retry_at
                && will_retry
            {
                job.status = JobStatus::RetryWait;
                job.run_at = next_at;
            } else {
                job.status = JobStatus::Dead;
                job.finished_at = Some(now);
            }
            (job.clone(), job.run_id.clone(), will_retry)
        };

        if let Some(list) = state.attempts.get_mut(job_id)
            && let Some(att) = list.iter_mut().find(|a| a.id == attempt_id)
        {
            att.status = if will_retry {
                AttemptStatus::Retry
            } else {
                AttemptStatus::Failed
            };
            att.error_code = error_code;
            att.error_message = Some(error_message);
            att.finished_at = Some(now);
        }
        if let Some(rid) = run_id.as_deref() {
            Self::recompute_run_counters(&mut state, rid, now);
        }
        Ok(job_clone)
    }

    async fn rescue_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<String>> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let expired: Vec<(String, Option<String>, Option<String>)> = state
            .jobs
            .values()
            .filter(|j| {
                j.status == JobStatus::Running
                    && j.locked_until.is_some_and(|until| until <= now)
            })
            .map(|j| (j.id.clone(), j.active_attempt_id.clone(), j.run_id.clone()))
            .collect();

        let mut rescued_ids = Vec::with_capacity(expired.len());
        for (job_id, stale_attempt_id, run_id) in expired {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                job.active_attempt_id = None;
                job.locked_by = None;
                job.locked_until = None;
                job.last_error_code = Some("lease_expired".to_string());
                job.last_error_message = Some("worker lease expired before completion".to_string());
                job.updated_at = now;
                if job.attempts < job.max_attempts {
                    job.status = JobStatus::RetryWait;
                    job.run_at = now;
                } else {
                    job.status = JobStatus::Dead;
                    job.finished_at = Some(now);
                }
            }
            if let Some(att_id) = stale_attempt_id
                && let Some(list) = state.attempts.get_mut(&job_id)
                && let Some(att) = list.iter_mut().find(|a| a.id == att_id)
            {
                att.status = AttemptStatus::Lost;
                att.finished_at = Some(now);
            }
            if let Some(rid) = run_id.as_deref() {
                Self::recompute_run_counters(&mut state, rid, now);
            }
            rescued_ids.push(job_id);
        }
        Ok(rescued_ids)
    }

    async fn retry_dead_job(&self, job_id: &str, now: DateTime<Utc>) -> Result<Job> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let (job_clone, run_id) = {
            let job = state
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| JobLoomError::NotFound(job_id.to_string()))?;
            if job.status != JobStatus::Dead {
                return Err(JobLoomError::InvalidStateTransition(format!(
                    "job {job_id} is {:?}, expected dead",
                    job.status
                )));
            }
            job.status = JobStatus::Pending;
            job.attempts = 0;
            job.run_at = now;
            job.finished_at = None;
            job.last_error_code = None;
            job.last_error_message = None;
            job.updated_at = now;
            (job.clone(), job.run_id.clone())
        };
        if let Some(rid) = run_id.as_deref() {
            Self::recompute_run_counters(&mut state, rid, now);
        }
        Ok(job_clone)
    }

    async fn cancel_job(&self, job_id: &str, now: DateTime<Utc>) -> Result<Job> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let (job_clone, stale_attempt, run_id) = {
            let job = state
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| JobLoomError::NotFound(job_id.to_string()))?;
            if matches!(job.status, JobStatus::Completed | JobStatus::Cancelled) {
                return Err(JobLoomError::InvalidStateTransition(format!(
                    "job {job_id} already terminal ({:?})",
                    job.status
                )));
            }
            let stale_attempt = job.active_attempt_id.take();
            job.status = JobStatus::Cancelled;
            job.fencing_token += 1;
            job.locked_by = None;
            job.locked_until = None;
            job.finished_at = Some(now);
            job.updated_at = now;
            (job.clone(), stale_attempt, job.run_id.clone())
        };
        if let Some(att_id) = stale_attempt
            && let Some(list) = state.attempts.get_mut(job_id)
            && let Some(att) = list.iter_mut().find(|a| a.id == att_id)
        {
            att.status = AttemptStatus::Lost;
            att.finished_at = Some(now);
        }
        if let Some(rid) = run_id.as_deref() {
            Self::recompute_run_counters(&mut state, rid, now);
        }
        Ok(job_clone)
    }

    async fn get_job(&self, job_id: &str) -> Result<Job> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        state
            .jobs
            .get(job_id)
            .cloned()
            .ok_or_else(|| JobLoomError::NotFound(job_id.to_string()))
    }

    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        let mut items: Vec<Job> = state
            .jobs
            .values()
            .filter(|j| {
                filter.queue.as_deref().is_none_or(|q| j.queue == q)
                    && filter.status.is_none_or(|s| j.status == s)
                    && filter
                        .run_id
                        .as_deref()
                        .is_none_or(|r| j.run_id.as_deref() == Some(r))
            })
            .cloned()
            .collect();
        items.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        items.truncate(filter.limit.max(1));
        Ok(items)
    }

    async fn list_attempts(&self, job_id: &str) -> Result<Vec<Attempt>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        Ok(state.attempts.get(job_id).cloned().unwrap_or_default())
    }

    async fn queue_stats(&self) -> Result<Vec<QueueStats>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        let mut by_queue: HashMap<String, QueueStats> = HashMap::new();
        for job in state.jobs.values() {
            let entry = by_queue
                .entry(job.queue.clone())
                .or_insert_with(|| QueueStats {
                    queue: job.queue.clone(),
                    pending: 0,
                    running: 0,
                    retry_wait: 0,
                    completed: 0,
                    dead: 0,
                    cancelled: 0,
                });
            match job.status {
                JobStatus::Pending => entry.pending += 1,
                JobStatus::Running => entry.running += 1,
                JobStatus::RetryWait => entry.retry_wait += 1,
                JobStatus::Completed => entry.completed += 1,
                JobStatus::Dead => entry.dead += 1,
                JobStatus::Cancelled => entry.cancelled += 1,
            }
        }
        let mut out: Vec<QueueStats> = by_queue.into_values().collect();
        out.sort_by(|a, b| a.queue.cmp(&b.queue));
        Ok(out)
    }

    async fn submit_run(&self, req: SubmitRunRequest, now: DateTime<Utc>) -> Result<Run> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let run_id = Uuid::new_v4().to_string();
        let run = Run {
            id: run_id.clone(),
            task_type: req.task_type.clone(),
            queue: req.queue.clone(),
            status: RunStatus::Pending,
            control_status: RunControlStatus::Active,
            parent_run_id: None,
            rerun_kind: None,
            rerun_reason: None,
            run_concurrency: req.run_concurrency.max(1),
            total_items: req.items.len() as u64,
            completed_items: 0,
            failed_items: 0,
            cancelled_items: 0,
            metadata_json: req.metadata_json,
            created_at: now,
            started_at: None,
            finished_at: None,
            updated_at: now,
        };
        state.runs.insert(run_id.clone(), run.clone());

        for item in req.items {
            let job = Job {
                id: Uuid::new_v4().to_string(),
                run_id: Some(run_id.clone()),
                queue: req.queue.clone(),
                job_type: req.task_type.clone(),
                item_key: item.item_key,
                dedup_key: item.dedup_key,
                priority: item.priority.unwrap_or_default(),
                status: JobStatus::Pending,
                payload_json: item.payload_json,
                result_json: None,
                phase: None,
                attempts: 0,
                max_attempts: req.max_attempts.max(1),
                fencing_token: 0,
                active_attempt_id: None,
                locked_by: None,
                locked_until: None,
                run_at: now,
                last_error_code: None,
                last_error_message: None,
                created_at: now,
                started_at: None,
                finished_at: None,
                updated_at: now,
            };
            state.jobs.insert(job.id.clone(), job);
        }

        Self::recompute_run_counters(&mut state, &run_id, now);
        Ok(state.runs.get(&run_id).expect("run exists").clone())
    }

    async fn get_run(&self, run_id: &str) -> Result<Run> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        state
            .runs
            .get(run_id)
            .cloned()
            .ok_or_else(|| JobLoomError::NotFound(run_id.to_string()))
    }

    async fn list_runs(&self, limit: usize) -> Result<Vec<Run>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        let mut runs: Vec<Run> = state.runs.values().cloned().collect();
        runs.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        runs.truncate(limit.max(1));
        Ok(runs)
    }

    async fn pause_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<Run> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let run = state
            .runs
            .get_mut(run_id)
            .ok_or_else(|| JobLoomError::NotFound(run_id.to_string()))?;
        if run.control_status != RunControlStatus::Active {
            return Err(JobLoomError::InvalidStateTransition(format!(
                "run {run_id} is {:?}",
                run.control_status
            )));
        }
        run.control_status = RunControlStatus::Paused;
        run.updated_at = now;
        Ok(run.clone())
    }

    async fn resume_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<Run> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let run = state
            .runs
            .get_mut(run_id)
            .ok_or_else(|| JobLoomError::NotFound(run_id.to_string()))?;
        if run.control_status != RunControlStatus::Paused {
            return Err(JobLoomError::InvalidStateTransition(format!(
                "run {run_id} is {:?}, expected paused",
                run.control_status
            )));
        }
        run.control_status = RunControlStatus::Active;
        run.updated_at = now;
        Ok(run.clone())
    }

    async fn cancel_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<Run> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        {
            let run = state
                .runs
                .get_mut(run_id)
                .ok_or_else(|| JobLoomError::NotFound(run_id.to_string()))?;
            run.control_status = RunControlStatus::Cancelled;
            run.status = RunStatus::Cancelled;
            run.finished_at = Some(now);
            run.updated_at = now;
        }

        let job_ids: Vec<(String, Option<String>)> = state
            .jobs
            .values()
            .filter(|j| {
                j.run_id.as_deref() == Some(run_id)
                    && !matches!(j.status, JobStatus::Completed | JobStatus::Cancelled)
            })
            .map(|j| (j.id.clone(), j.active_attempt_id.clone()))
            .collect();

        for (job_id, stale_attempt) in job_ids {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                job.status = JobStatus::Cancelled;
                job.fencing_token += 1;
                job.active_attempt_id = None;
                job.locked_by = None;
                job.locked_until = None;
                job.finished_at = Some(now);
                job.updated_at = now;
            }
            if let Some(att_id) = stale_attempt
                && let Some(list) = state.attempts.get_mut(&job_id)
                && let Some(att) = list.iter_mut().find(|a| a.id == att_id)
            {
                att.status = AttemptStatus::Lost;
                att.finished_at = Some(now);
            }
        }
        Self::recompute_run_counters(&mut state, run_id, now);
        Ok(state.runs.get(run_id).expect("run exists").clone())
    }

    async fn rerun_failed(
        &self,
        source_run_id: &str,
        reason: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Run> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let source = state
            .runs
            .get(source_run_id)
            .cloned()
            .ok_or_else(|| JobLoomError::NotFound(source_run_id.to_string()))?;

        let failed_jobs: Vec<Job> = state
            .jobs
            .values()
            .filter(|j| j.run_id.as_deref() == Some(source_run_id) && j.status == JobStatus::Dead)
            .cloned()
            .collect();

        let child_id = Uuid::new_v4().to_string();
        let child = Run {
            id: child_id.clone(),
            task_type: source.task_type.clone(),
            queue: source.queue.clone(),
            status: RunStatus::Pending,
            control_status: RunControlStatus::Active,
            parent_run_id: Some(source.id),
            rerun_kind: Some(RerunKind::Failed),
            rerun_reason: reason,
            run_concurrency: source.run_concurrency,
            total_items: failed_jobs.len() as u64,
            completed_items: 0,
            failed_items: 0,
            cancelled_items: 0,
            metadata_json: source.metadata_json,
            created_at: now,
            started_at: None,
            finished_at: None,
            updated_at: now,
        };
        state.runs.insert(child_id.clone(), child);

        for src_job in failed_jobs {
            let job = Job {
                id: Uuid::new_v4().to_string(),
                run_id: Some(child_id.clone()),
                queue: src_job.queue,
                job_type: src_job.job_type,
                item_key: src_job.item_key,
                dedup_key: src_job.dedup_key,
                priority: src_job.priority,
                status: JobStatus::Pending,
                payload_json: src_job.payload_json,
                result_json: None,
                phase: None,
                attempts: 0,
                max_attempts: src_job.max_attempts,
                fencing_token: 0,
                active_attempt_id: None,
                locked_by: None,
                locked_until: None,
                run_at: now,
                last_error_code: None,
                last_error_message: None,
                created_at: now,
                started_at: None,
                finished_at: None,
                updated_at: now,
            };
            state.jobs.insert(job.id.clone(), job);
        }
        Self::recompute_run_counters(&mut state, &child_id, now);
        Ok(state.runs.get(&child_id).expect("child exists").clone())
    }

    async fn clone_run(
        &self,
        source_run_id: &str,
        reason: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Run> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let source = state
            .runs
            .get(source_run_id)
            .cloned()
            .ok_or_else(|| JobLoomError::NotFound(source_run_id.to_string()))?;

        let all_jobs: Vec<Job> = state
            .jobs
            .values()
            .filter(|j| j.run_id.as_deref() == Some(source_run_id))
            .cloned()
            .collect();

        let child_id = Uuid::new_v4().to_string();
        let child = Run {
            id: child_id.clone(),
            task_type: source.task_type.clone(),
            queue: source.queue.clone(),
            status: RunStatus::Pending,
            control_status: RunControlStatus::Active,
            parent_run_id: Some(source.id),
            rerun_kind: Some(RerunKind::Clone),
            rerun_reason: reason,
            run_concurrency: source.run_concurrency,
            total_items: all_jobs.len() as u64,
            completed_items: 0,
            failed_items: 0,
            cancelled_items: 0,
            metadata_json: source.metadata_json,
            created_at: now,
            started_at: None,
            finished_at: None,
            updated_at: now,
        };
        state.runs.insert(child_id.clone(), child);

        for src_job in all_jobs {
            let job = Job {
                id: Uuid::new_v4().to_string(),
                run_id: Some(child_id.clone()),
                queue: src_job.queue,
                job_type: src_job.job_type,
                item_key: src_job.item_key,
                dedup_key: src_job.dedup_key,
                priority: src_job.priority,
                status: JobStatus::Pending,
                payload_json: src_job.payload_json,
                result_json: None,
                phase: None,
                attempts: 0,
                max_attempts: src_job.max_attempts,
                fencing_token: 0,
                active_attempt_id: None,
                locked_by: None,
                locked_until: None,
                run_at: now,
                last_error_code: None,
                last_error_message: None,
                created_at: now,
                started_at: None,
                finished_at: None,
                updated_at: now,
            };
            state.jobs.insert(job.id.clone(), job);
        }
        Self::recompute_run_counters(&mut state, &child_id, now);
        Ok(state.runs.get(&child_id).expect("child exists").clone())
    }

    async fn upsert_schedule(
        &self,
        def: ScheduleDef,
        initial_next_run_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleState> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let entry = state
            .schedules
            .entry(def.id.clone())
            .or_insert_with(|| ScheduleState {
                def: def.clone(),
                enabled: true,
                paused: false,
                running_run_id: None,
                next_run_at: initial_next_run_at,
                last_run_at: None,
                last_status: None,
                last_duration_ms: None,
                last_summary: None,
                last_error: None,
                consecutive_failures: 0,
                updated_at: now,
            });
        entry.def = def;
        if entry.next_run_at.is_none() {
            entry.next_run_at = initial_next_run_at;
        }
        entry.updated_at = now;
        Ok(entry.clone())
    }

    async fn list_schedules(&self) -> Result<Vec<ScheduleState>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        let mut list: Vec<ScheduleState> = state.schedules.values().cloned().collect();
        list.sort_by(|a, b| a.def.id.cmp(&b.def.id));
        Ok(list)
    }

    async fn pause_schedule(&self, schedule_id: &str, now: DateTime<Utc>) -> Result<ScheduleState> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let sched = state
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| JobLoomError::NotFound(schedule_id.to_string()))?;
        sched.paused = true;
        sched.updated_at = now;
        Ok(sched.clone())
    }

    async fn resume_schedule(&self, schedule_id: &str, now: DateTime<Utc>) -> Result<ScheduleState> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let sched = state
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| JobLoomError::NotFound(schedule_id.to_string()))?;
        sched.paused = false;
        sched.updated_at = now;
        Ok(sched.clone())
    }

    async fn claim_schedule_run(
        &self,
        schedule_id: &str,
        trigger: TriggerSource,
        instance_id: &str,
        next_run_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRun> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let sched = state
            .schedules
            .get_mut(schedule_id)
            .ok_or_else(|| JobLoomError::NotFound(schedule_id.to_string()))?;

        if trigger == TriggerSource::Schedule {
            if !sched.enabled || sched.paused {
                return Err(JobLoomError::InvalidStateTransition(format!(
                    "schedule {schedule_id} is disabled or paused"
                )));
            }
            if sched.next_run_at.is_some_and(|next| next > now) {
                return Err(JobLoomError::InvalidStateTransition(format!(
                    "schedule {schedule_id} is not due yet"
                )));
            }
        }

        if !sched.def.allow_concurrent && sched.running_run_id.is_some() {
            return Err(JobLoomError::ScheduleAlreadyRunning(
                schedule_id.to_string(),
            ));
        }

        let run_id = Uuid::new_v4().to_string();
        sched.running_run_id = Some(run_id.clone());
        if let Some(next) = next_run_at {
            sched.next_run_at = Some(next);
        }
        sched.updated_at = now;

        let run = ScheduleRun {
            id: run_id,
            schedule_id: schedule_id.to_string(),
            trigger_source: trigger,
            instance_id: instance_id.to_string(),
            status: ScheduleRunStatus::Running,
            summary: None,
            error_message: None,
            started_at: now,
            finished_at: None,
            duration_ms: None,
        };
        state
            .schedule_runs
            .entry(schedule_id.to_string())
            .or_default()
            .push(run.clone());
        Ok(run)
    }

    async fn finish_schedule_run(
        &self,
        schedule_id: &str,
        schedule_run_id: &str,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error_message: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRun> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        let finished_run = {
            let runs = state
                .schedule_runs
                .get_mut(schedule_id)
                .ok_or_else(|| JobLoomError::NotFound(schedule_id.to_string()))?;
            let run = runs
                .iter_mut()
                .find(|r| r.id == schedule_run_id)
                .ok_or_else(|| JobLoomError::NotFound(schedule_run_id.to_string()))?;
            let duration_ms = (now - run.started_at).num_milliseconds().max(0);
            run.status = status;
            run.summary = summary.clone();
            run.error_message = error_message.clone();
            run.finished_at = Some(now);
            run.duration_ms = Some(duration_ms);
            run.clone()
        };

        if let Some(sched) = state.schedules.get_mut(schedule_id) {
            if sched.running_run_id.as_deref() == Some(schedule_run_id) {
                sched.running_run_id = None;
            }
            sched.last_run_at = Some(now);
            sched.last_status = Some(status);
            sched.last_duration_ms = finished_run.duration_ms;
            sched.last_summary = summary;
            sched.last_error = error_message;
            if status == ScheduleRunStatus::Failed {
                sched.consecutive_failures += 1;
            } else if status == ScheduleRunStatus::Completed {
                sched.consecutive_failures = 0;
            }
            sched.updated_at = now;
        }

        Ok(finished_run)
    }

    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        limit: usize,
    ) -> Result<Vec<ScheduleRun>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        let mut runs = state
            .schedule_runs
            .get(schedule_id)
            .cloned()
            .unwrap_or_default();
        runs.reverse();
        runs.truncate(limit.max(1));
        Ok(runs)
    }

    async fn cache_get(&self, key: &str, now: DateTime<Utc>) -> Result<Option<Value>> {
        let state = self.state.lock().expect("memory backend lock poisoned");
        Ok(state.cache.get(key).and_then(|(val, exp)| {
            if exp.is_some_and(|e| e <= now) {
                None
            } else {
                Some(val.clone())
            }
        }))
    }

    async fn cache_set(
        &self,
        key: &str,
        value: Value,
        expires_at: Option<DateTime<Utc>>,
        _now: DateTime<Utc>,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("memory backend lock poisoned");
        state.cache.insert(key.to_string(), (value, expires_at));
        Ok(())
    }
}
