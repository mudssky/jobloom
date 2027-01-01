use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use serde_json::Value;

use super::{
    Instant, MemoryBackend, MemoryState, OrderKey, Reverse, conflict, missing, new_id, stale,
    transition,
};
use crate::backend::{
    ClaimRequest, ClaimedJob, EnqueueOutcome, EnqueueRequest, JobLease, QueueStore, add_ms,
    deadline, instant, invalid, optional,
};
use crate::{Attempt, AttemptStatus, Job, JobStatus, Result, RunControlStatus};

impl Job {
    pub(crate) fn pending(req: EnqueueRequest, run_id: Option<String>, now: Instant) -> Self {
        Self {
            id: new_id(),
            run_id,
            queue: req.queue,
            job_type: req.job_type,
            item_key: req.item_key,
            dedup_key: req.dedup_key,
            concurrency_key: req.concurrency_key,
            submission_id: req.submission_id,
            cache_key: req.cache_key,
            trace_parent: req.trace_parent,
            priority: req.priority,
            status: JobStatus::Pending,
            payload_json: req.payload_json,
            result_json: None,
            phase: None,
            attempts: 0,
            max_attempts: req.max_attempts,
            fencing_token: 0,
            active_attempt_id: None,
            locked_by: None,
            locked_until: None,
            run_at: req.run_at.unwrap_or(now),
            last_error_code: None,
            last_error_message: None,
            created_at: now,
            started_at: None,
            finished_at: None,
            updated_at: now,
        }
    }

    fn order(&self) -> OrderKey {
        (Reverse(self.priority), self.run_at, self.id.clone())
    }

    pub(super) fn key(&self) -> Option<(String, String)> {
        self.dedup_key
            .as_ref()
            .map(|k| (self.queue.clone(), k.clone()))
    }

    pub(super) fn receipt(&self) -> Option<(String, String)> {
        self.submission_id
            .as_ref()
            .map(|k| (self.queue.clone(), k.clone()))
    }

    pub(crate) fn check_lease(&self, lease: &JobLease, now: Instant) -> Result<()> {
        if self.id != lease.job_id
            || self.status != JobStatus::Running
            || self.fencing_token != lease.fencing_token
            || self.active_attempt_id.as_deref() != Some(&lease.attempt_id)
            || self.locked_until.is_none_or(|until| until <= now)
        {
            return Err(stale(&lease.job_id));
        }
        Ok(())
    }

    pub(crate) fn clear_owner(&mut self) {
        self.active_attempt_id = None;
        self.locked_by = None;
        self.locked_until = None;
    }
}

impl MemoryState {
    pub(super) fn job(&self, job_id: &str) -> Result<&Job> {
        self.jobs.get(job_id).ok_or_else(|| missing(job_id))
    }

    fn current(&self, lease: &JobLease, now: Instant) -> Result<Job> {
        let job = self.job(&lease.job_id)?;
        job.check_lease(lease, now)?;
        Ok(job.clone())
    }

    // Active Attempt is always the last inserted one, including after a DLQ replay.
    fn attempt(&mut self, id: &str) -> &mut Attempt {
        self.attempts
            .get_mut(id)
            .and_then(|v| v.last_mut())
            .expect("running job has an attempt")
    }

    /// All mutations finish here, under the same lock. Receipt lifetime is
    /// independent of active-key lifetime. No O(total jobs) Run recount.
    pub(super) fn put_job(&mut self, job: Job) {
        let id = job.id.clone();
        let old = self.jobs.get(&id);
        if let Some(previous) = old {
            if previous.status.waiting() {
                self.waiting
                    .get_mut(&previous.queue)
                    .expect("waiting queue")
                    .remove(&previous.order());
            }
            if let Some(until) = previous.locked_until {
                self.leases.remove(&(until, id.clone()));
            }
            if previous.status != job.status {
                if let Some(ck) = &job.concurrency_key {
                    if previous.status == JobStatus::Running && job.status != JobStatus::Running {
                        if let Some(n) = self.conc_running.get_mut(ck) {
                            *n = n.saturating_sub(1);
                            if *n == 0 {
                                self.conc_running.remove(ck);
                            }
                        }
                    } else if previous.status != JobStatus::Running
                        && job.status == JobStatus::Running
                    {
                        *self.conc_running.entry(ck.clone()).or_insert(0) += 1;
                    }
                }
                if let Some(rid) = &job.run_id {
                    let run = self.runs.get_mut(rid).expect("Run member");
                    let terminal = run.status.terminal();
                    run.record_transition(previous.status, job.status, job.updated_at);
                    if terminal != run.status.terminal() {
                        self.terminal.runs.set(rid, !terminal);
                    }
                } else if previous.status.active() != job.status.active() {
                    self.terminal.jobs.set(&id, !job.status.active());
                }
            }
        } else {
            if let Some(key) = job.receipt() {
                self.receipts.insert(key, id.clone());
            }
            if let Some(rid) = &job.run_id {
                self.members
                    .entry(rid.clone())
                    .or_default()
                    .push(id.clone());
            }
        }
        if job.status.waiting() {
            self.waiting
                .entry(job.queue.clone())
                .or_default()
                .insert(job.order());
        }
        if let Some(until) = job.locked_until {
            self.leases.insert((until, id.clone()));
        }
        if let Some(key) = job.key() {
            if job.status.active() {
                self.active_keys.insert(key, id.clone());
            } else if self.active_keys.get(&key) == Some(&id) {
                self.active_keys.remove(&key);
            }
        }
        self.jobs.insert(id, job);
    }

    /// A single preflight protects both standalone and parent/child batches.
    pub(super) fn preflight(&self, batch: &[Job]) -> Result<()> {
        if batch.is_empty() {
            return Err(invalid("empty batch"));
        }
        let mut active = HashSet::new();
        let mut receipts = HashSet::new();
        for job in batch {
            if let Some(key) = job.key()
                && (self.active_keys.contains_key(&key) || !active.insert(key))
            {
                return Err(conflict("active dedup key"));
            }
            if let Some(key) = job.receipt()
                && (self.receipts.contains_key(&key) || !receipts.insert(key))
            {
                return Err(conflict("submission receipt"));
            }
        }
        Ok(())
    }

    fn select(
        &self,
        req: &ClaimRequest,
        now: Instant,
    ) -> Result<(Vec<String>, HashMap<String, Instant>)> {
        let mut effective_limit = req.limit;
        if let Some(q_cfg) = self.configs.get(&(
            crate::config::RUNTIME_NAMESPACE.to_owned(),
            crate::ConfigScopeType::Queue,
            req.queue.clone(),
        )) && let Some(cap) = crate::config::extract_runtime_global_limit(&q_cfg.config_json)
        {
            let running = self
                .jobs
                .values()
                .filter(|j| j.status == JobStatus::Running && j.queue == req.queue)
                .count();
            let rem = cap.saturating_sub(running);
            if rem == 0 {
                return Ok((Vec::new(), HashMap::new()));
            }
            effective_limit = effective_limit.min(rem);
        }
        if let Some(g_cfg) = self.configs.get(&(
            crate::config::RUNTIME_NAMESPACE.to_owned(),
            crate::ConfigScopeType::Global,
            crate::config::GLOBAL_SCOPE_ID.to_owned(),
        )) && let Some(cap) = crate::config::extract_runtime_global_limit(&g_cfg.config_json)
        {
            let running = self
                .jobs
                .values()
                .filter(|j| j.status == JobStatus::Running)
                .count();
            let rem = cap.saturating_sub(running);
            if rem == 0 {
                return Ok((Vec::new(), HashMap::new()));
            }
            effective_limit = effective_limit.min(rem);
        }
        let mut selected = Vec::new();
        let mut remaining: HashMap<&str, u64> = HashMap::new();
        let mut key_picked: HashMap<&str, u32> = HashMap::new();
        let mut key_next: HashMap<String, Instant> = HashMap::new();
        for (_, at, id) in self.waiting.get(&req.queue).into_iter().flatten() {
            let job = &self.jobs[id];
            if *at > now
                || req
                    .accepted_job_types
                    .as_ref()
                    .is_some_and(|types| !types.contains(&job.job_type))
            {
                continue;
            }
            if let Some(rid) = job.run_id.as_deref() {
                let run = &self.runs[rid];
                if run.control_status != RunControlStatus::Active {
                    continue;
                }
                let free = remaining
                    .entry(rid)
                    .or_insert(run.run_concurrency as u64 - run.running_items);
                if *free == 0 {
                    continue;
                }
            }
            if let Some(ck) = job.concurrency_key.as_deref()
                && let Some(rl) = self.resource_limits.get(ck)
            {
                if let Some(max) = rl.max_concurrency {
                    let running = self.conc_running.get(ck).copied().unwrap_or(0);
                    let picked = key_picked.get(ck).copied().unwrap_or(0);
                    if running.saturating_add(picked) >= max {
                        continue;
                    }
                }
                if rl.min_interval_ms.is_some() {
                    let gate = key_next.get(ck).copied().or(rl.next_allowed_at);
                    if gate.is_some_and(|t| t > now) {
                        continue;
                    }
                }
            }
            if job.fencing_token == i64::MAX {
                return Err(transition("fencing token exhausted"));
            }
            if let Some(rid) = job.run_id.as_deref() {
                *remaining.get_mut(rid).expect("run capacity") -= 1;
            }
            if let Some(ck) = job.concurrency_key.as_deref()
                && let Some(rl) = self.resource_limits.get(ck)
            {
                *key_picked.entry(ck).or_insert(0) += 1;
                if let Some(ms) = rl.min_interval_ms {
                    key_next.insert(ck.to_owned(), add_ms(now, ms as i64)?);
                }
            }
            selected.push(id.clone());
            if selected.len() == effective_limit {
                break;
            }
        }
        Ok((selected, key_next))
    }

    fn finish_failed(
        &mut self,
        mut job: Job,
        now: Instant,
        code: Option<String>,
        message: String,
        retry_at: Option<Instant>,
        lost: bool,
    ) -> Job {
        let retry = retry_at.filter(|_| job.attempts < job.max_attempts);
        let attempt = self.attempt(&job.id);
        attempt.status = if lost {
            AttemptStatus::Lost
        } else if retry.is_some() {
            AttemptStatus::Retry
        } else {
            AttemptStatus::Failed
        };
        attempt.error_code = code.clone();
        attempt.error_message = Some(message.clone());
        attempt.finished_at = Some(now);
        job.clear_owner();
        job.last_error_code = code;
        job.last_error_message = Some(message);
        job.updated_at = now;
        if let Some(next) = retry {
            job.status = JobStatus::RetryWait;
            job.run_at = next;
        } else {
            job.status = JobStatus::Dead;
            job.finished_at = Some(now);
        }
        self.put_job(job.clone());
        job
    }

    // Even at the last token, clearing the running proof revokes ownership.
    pub(super) fn cancel(&mut self, mut job: Job, now: Instant) -> Job {
        if job.status == JobStatus::Running {
            let attempt = self.attempt(&job.id);
            attempt.status = AttemptStatus::Lost;
            attempt.finished_at = Some(now);
        }
        job.status = JobStatus::Cancelled;
        job.fencing_token = job.fencing_token.saturating_add(1);
        job.clear_owner();
        job.updated_at = now;
        job.finished_at = Some(now);
        self.put_job(job.clone());
        job
    }
}

#[async_trait]
impl QueueStore for MemoryBackend {
    async fn enqueue(&self, req: EnqueueRequest) -> Result<EnqueueOutcome> {
        let req = req.normalized()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let job = Job::pending(req, None, now);
        if let Some(receipt) = job.receipt()
            && let Some(id) = state.receipts.get(&receipt)
        {
            return Ok(EnqueueOutcome {
                job: state.jobs[id].clone(),
                deduplicated: true,
                priority_bumped: false,
            });
        }
        if let Some(key) = job.key()
            && let Some(id) = state.active_keys.get(&key)
        {
            if job.submission_id.is_some() {
                return Err(conflict("active dedup key"));
            }
            let mut existing = state.jobs[id].clone();
            let bump = existing.status.waiting() && job.priority > existing.priority;
            if bump {
                existing.priority = job.priority;
                if existing.status == JobStatus::Pending {
                    existing.run_at = existing.run_at.min(job.run_at);
                }
                existing.updated_at = now;
                state.put_job(existing.clone());
            }
            return Ok(EnqueueOutcome {
                job: existing,
                deduplicated: true,
                priority_bumped: bump,
            });
        }
        state.put_job(job.clone());
        Ok(EnqueueOutcome {
            job,
            deduplicated: false,
            priority_bumped: false,
        })
    }

    async fn enqueue_batch(&self, items: Vec<EnqueueRequest>) -> Result<Vec<Job>> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let jobs: Vec<Job> = items
            .into_iter()
            .map(|item| item.normalized().map(|req| Job::pending(req, None, now)))
            .collect::<Result<_>>()?;
        state.preflight(&jobs)?;
        for job in &jobs {
            state.put_job(job.clone());
        }
        Ok(jobs)
    }

    async fn claim(&self, req: ClaimRequest) -> Result<Vec<ClaimedJob>> {
        req.validate()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let until = deadline(now, req.lease_duration_ms)?;
        let (selected, key_next) = state.select(&req, now)?;
        let mut claims = Vec::with_capacity(selected.len());
        for id in selected {
            let mut job = state.jobs[&id].clone();
            job.status = JobStatus::Running;
            job.attempts += 1;
            job.fencing_token += 1;
            job.phase = None;
            job.active_attempt_id = Some(new_id());
            job.locked_by = Some(req.worker_id.clone());
            job.locked_until = Some(until);
            job.started_at.get_or_insert(now);
            job.updated_at = now;
            let attempt = Attempt {
                id: job.active_attempt_id.clone().expect("new attempt"),
                job_id: id.clone(),
                attempt_no: job.fencing_token,
                fencing_token: job.fencing_token,
                worker_id: req.worker_id.clone(),
                status: AttemptStatus::Running,
                phase: None,
                error_code: None,
                error_message: None,
                result_json: None,
                started_at: now,
                finished_at: None,
            };
            state.attempts.entry(id).or_default().push(attempt.clone());
            state.put_job(job.clone());
            claims.push(ClaimedJob { job, attempt });
        }
        for (ck, next_at) in key_next {
            if let Some(rl) = state.resource_limits.get_mut(&ck) {
                rl.next_allowed_at = Some(next_at);
                rl.updated_at = now;
            }
        }
        Ok(claims)
    }

    async fn heartbeat(
        &self,
        lease: &JobLease,
        lease_duration_ms: i64,
        phase: Option<String>,
    ) -> Result<()> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let mut job = state.current(lease, now)?;
        job.locked_until = job
            .locked_until
            .max(Some(deadline(now, lease_duration_ms)?));
        if let Some(phase) = optional(phase) {
            state.attempt(&job.id).phase = Some(phase.clone());
            job.phase = Some(phase);
        }
        job.updated_at = now;
        state.put_job(job);
        Ok(())
    }

    async fn complete(&self, lease: &JobLease, result_json: Option<Value>) -> Result<Job> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let mut job = state.current(lease, now)?;
        let attempt = state.attempt(&job.id);
        attempt.status = AttemptStatus::Completed;
        attempt.result_json = result_json.clone();
        attempt.finished_at = Some(now);
        job.status = JobStatus::Completed;
        job.result_json = result_json;
        job.clear_owner();
        job.finished_at = Some(now);
        job.updated_at = now;
        state.put_job(job.clone());
        Ok(job)
    }

    async fn fail_or_retry(
        &self,
        lease: &JobLease,
        error_code: Option<String>,
        error_message: String,
        retry_at: Option<Instant>,
    ) -> Result<Job> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let job = state.current(lease, now)?;
        if error_message.is_empty() {
            return Err(invalid("empty error message"));
        }
        Ok(state.finish_failed(
            job,
            now,
            optional(error_code),
            error_message,
            retry_at.map(instant).transpose()?,
            false,
        ))
    }

    async fn rescue_expired_leases(&self) -> Result<Vec<String>> {
        let mut state = self.lock()?;
        let now = self.current_time();
        let expired: Vec<_> = state
            .leases
            .iter()
            .take_while(|(until, _)| *until <= now)
            .map(|(_, id)| id.clone())
            .collect();
        for id in &expired {
            let job = state.jobs[id].clone();
            state.finish_failed(
                job,
                now,
                Some("lease_expired".into()),
                "worker lease expired before completion".into(),
                Some(now),
                true,
            );
        }
        Ok(expired)
    }

    async fn retry_dead_job(&self, job_id: &str) -> Result<Job> {
        let mut state = self.lock()?;
        let mut job = state.job(job_id)?.clone();
        if job.status != JobStatus::Dead
            || job
                .run_id
                .as_ref()
                .is_some_and(|id| state.runs[id].control_status == RunControlStatus::Cancelled)
        {
            return Err(transition("job is not replayable"));
        }
        if job
            .key()
            .is_some_and(|k| state.active_keys.contains_key(&k))
        {
            return Err(conflict("active dedup key"));
        }
        let now = self.current_time();
        job.status = JobStatus::Pending;
        job.attempts = 0;
        job.run_at = now;
        job.finished_at = None;
        job.phase = None;
        job.last_error_code = None;
        job.last_error_message = None;
        job.updated_at = now;
        state.put_job(job.clone());
        Ok(job)
    }

    async fn cancel_job(&self, job_id: &str) -> Result<Job> {
        let mut state = self.lock()?;
        let job = state.job(job_id)?.clone();
        if !job.status.active() {
            return Err(transition("job is not cancellable"));
        }
        Ok(state.cancel(job, self.current_time()))
    }
}
