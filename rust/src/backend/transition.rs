//! Shared authoritative transitions for Memory and SQL. Redis applies the
//! same decisions inside its script, never in the transport.
use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{ClaimRequest, ClaimedJob, add_ms, deadline, invalid};
use crate::{Attempt, AttemptStatus, Job, JobLoomError, JobStatus, ResourceLimit, Result};

type Time = DateTime<Utc>;

impl Job {
    pub(crate) fn expired(&self, now: Time) -> bool {
        self.expires_at.is_some_and(|at| at <= now)
    }

    pub(crate) fn validate_start(&self, now: Time, copy: bool) -> Result<()> {
        if self.expired(now.max(self.run_at)) {
            return Err(if copy {
                JobLoomError::InvalidStateTransition("cannot copy expired work".into())
            } else {
                invalid("expiry must be after admission and scheduled start")
            });
        }
        Ok(())
    }

    pub(crate) fn expire(&mut self, now: Time) {
        self.status = JobStatus::Cancelled;
        self.last_error_code = Some("job_expired".into());
        self.last_error_message = None;
        self.finished_at = Some(now);
        self.updated_at = now;
    }

    /// Build claims before mutating any indexes; the last item can still
    /// overflow its immutable cutoff or exhaust its lifetime token.
    pub(crate) fn reserve(mut self, req: &ClaimRequest, now: Time) -> Result<ClaimedJob> {
        let execution_deadline = self
            .execution_timeout_ms
            .map(|ms| add_ms(now, ms))
            .transpose()?;
        let until = deadline(now, req.lease_duration_ms)?;
        self.fencing_token = self.fencing_token.checked_add(1).ok_or_else(|| {
            JobLoomError::InvalidStateTransition("fencing token exhausted".into())
        })?;
        self.status = JobStatus::Running;
        self.attempts += 1;
        self.phase = None;
        self.locked_by = Some(req.worker_id.clone());
        self.locked_until = Some(execution_deadline.map_or(until, |at| until.min(at)));
        self.started_at.get_or_insert(now);
        self.updated_at = now;
        let attempt = Attempt {
            id: Uuid::new_v4().to_string(),
            job_id: self.id.clone(),
            attempt_no: self.fencing_token,
            fencing_token: self.fencing_token,
            worker_id: req.worker_id.clone(),
            status: AttemptStatus::Running,
            phase: None,
            error_code: None,
            error_message: None,
            result_json: None,
            started_at: now,
            execution_deadline,
            finished_at: None,
        };
        self.active_attempt_id = Some(attempt.id.clone());
        Ok(ClaimedJob { job: self, attempt })
    }

    pub(crate) fn renew(&mut self, attempt: &Attempt, now: Time, ms: i64) -> Result<()> {
        let until = self.locked_until.expect("owned").max(deadline(now, ms)?);
        self.locked_until = Some(attempt.execution_deadline.map_or(until, |at| until.min(at)));
        self.updated_at = now;
        Ok(())
    }

    pub(super) fn fail(&mut self, attempt: &mut Attempt, now: Time, cause: Failure) {
        let lost = matches!(cause, Failure::Lost);
        let (code, message, retry) = match cause {
            Failure::Reported(code, message, retry) => (code, message, retry),
            // Compare cutoffs, not sweep time. A late rescue might see both
            // boundaries elapsed even though the shorter lease won.
            Failure::Lost if attempt.execution_deadline == self.locked_until => (
                Some("execution_timeout".into()),
                "execution timed out".into(),
                Some(now),
            ),
            Failure::Lost => (
                Some("lease_expired".into()),
                "worker lease expired".into(),
                Some(now),
            ),
        };
        self.last_error_code = code.clone();
        self.last_error_message = Some(message.clone());
        self.clear_owner();
        self.updated_at = now;
        match retry.filter(|_| self.attempts < self.max_attempts) {
            None => {
                self.status = JobStatus::Dead;
                self.finished_at = Some(now);
            }
            Some(_) if self.expired(now) => self.expire(now),
            Some(at) => {
                self.status = JobStatus::RetryWait;
                self.run_at = at;
            }
        }
        attempt.status = if lost {
            AttemptStatus::Lost
        } else if self.status.waiting() {
            AttemptStatus::Retry
        } else {
            AttemptStatus::Failed
        };
        attempt.error_code = code;
        attempt.error_message = Some(message);
        attempt.finished_at = Some(now);
    }

    pub(crate) fn reopen(&mut self, expected: Option<i64>, now: Time) -> Result<()> {
        if self.status != JobStatus::Dead
            || self.expired(now)
            || expected.is_some_and(|token| self.run_id.is_some() || self.fencing_token != token)
        {
            return Err(JobLoomError::InvalidStateTransition(
                "job not replayable".into(),
            ));
        }
        self.status = JobStatus::Pending;
        self.attempts = 0;
        self.run_at = now;
        self.updated_at = now;
        self.finished_at = None;
        self.phase = None;
        self.last_error_code = None;
        self.last_error_message = None;
        Ok(())
    }
}

pub(super) enum Failure {
    Reported(Option<String>, String, Option<Time>),
    Lost,
}

impl ResourceLimit {
    pub(crate) fn blocked(&self, now: Time, running: u64, picked: u64) -> bool {
        self.max_concurrency
            .is_some_and(|max| running.saturating_add(picked) >= u64::from(max))
            || self.cooldown_until.is_some_and(|at| at > now)
            || self.next_allowed_at.is_some_and(|at| at > now)
            || (picked > 0 && self.min_interval_ms.unwrap_or(0) > 0)
    }
}
