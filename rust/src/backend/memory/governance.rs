use async_trait::async_trait;

use super::{Instant, MemoryBackend, MemoryState, conflict, missing, new_id, transition};
use crate::backend::{add_ms, governance::*};
use crate::{Job, Result, RunControlStatus};

impl MemoryState {
    pub(super) fn replay(&mut self, id: &str, token: Option<i64>, now: Instant) -> Result<Job> {
        let mut job = self.job(id)?.clone();
        job.reopen(token, now)?;
        if job.run_id.as_ref().is_some_and(|id| {
            self.runs[id].control_status == RunControlStatus::Cancelled
                || self.runs[id].terminal_generation == i64::MAX
        }) {
            return Err(transition("cancelled Run"));
        }
        if job
            .key()
            .is_some_and(|key| self.active_keys.contains_key(&key))
        {
            return Err(conflict("active dedup key"));
        }
        self.put_job(job.clone());
        Ok(job)
    }
}

#[async_trait]
impl GovernanceStore for MemoryBackend {
    async fn set_pause(
        &self,
        queue: &str,
        job_type: Option<&str>,
        paused: bool,
    ) -> Result<QueuePauseState> {
        check_scope(queue, job_type)?;
        let mut state = self.lock()?;
        let key = (queue.to_owned(), job_type.map(str::to_owned));
        if paused {
            state
                .pauses
                .entry(key.clone())
                .or_insert_with(|| QueuePause {
                    id: new_id(),
                    queue: key.0.clone(),
                    job_type: key.1.clone(),
                    paused_at: self.current_time(),
                });
        } else {
            state.pauses.remove(&key);
        }
        Ok(QueuePauseState {
            queue: key.0,
            job_type: key.1,
            paused,
        })
    }

    async fn cooldown_resource(&self, key: &str, delay_ms: i64) -> Result<Instant> {
        check_cooldown(key, delay_ms)?;
        let mut state = self.lock()?;
        let row = state
            .resource_limits
            .get_mut(key)
            .ok_or_else(|| missing("resource"))?;
        let now = self.current_time();
        let target = add_ms(now, delay_ms)?;
        if let Some(until) = row.cooldown_until
            && until >= target
        {
            return Ok(until);
        }
        row.cooldown_until = Some(target);
        row.updated_at = now;
        Ok(target)
    }

    async fn get_job_by_dedup_key(&self, queue: &str, key: &str) -> Result<Option<Job>> {
        check_key(queue, key)?;
        let state = self.lock()?;
        Ok(state
            .active_keys
            .get(&(queue.into(), key.into()))
            .map(|id| state.jobs[id].clone()))
    }

    async fn cancel_by_dedup_key(
        &self,
        queue: &str,
        key: &str,
        id: &str,
        token: i64,
    ) -> Result<Job> {
        check_key(queue, key)?;
        check_proof(id, token)?;
        let mut state = self.lock()?;
        let owner = state
            .active_keys
            .get(&(queue.into(), key.into()))
            .ok_or_else(|| missing("dedup binding"))?;
        let job = state.job(owner)?.clone();
        if owner != id || job.fencing_token != token || !job.status.active() {
            return Err(transition("dedup binding changed"));
        }
        Ok(state.cancel(job, self.current_time()))
    }

    async fn retry_confirmed(&self, target: &ReplayTarget) -> Result<Job> {
        check_proof(&target.id, target.fencing_token)?;
        self.lock()?
            .replay(&target.id, Some(target.fencing_token), self.current_time())
    }

    async fn expire_jobs(&self, limit: usize) -> Result<usize> {
        check_limit(limit)?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let mut count = 0;
        for _ in 0..limit {
            let Some((at, id)) = state.expiries.first() else {
                break;
            };
            if *at > now {
                break;
            }
            let mut job = state.jobs[id].clone();
            if !job.status.waiting() || !job.expired(now) {
                return Err(transition("invalid expiry index"));
            }
            job.expire(now);
            state.put_job(job);
            count += 1;
        }
        Ok(count)
    }
}
