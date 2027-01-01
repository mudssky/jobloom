use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{FinishOutcome, RunFinish};
use crate::backend::{invalid, validate_nonempty};
use crate::{EnqueueRequest, Job, JobLoomError, Result, Run, RunStatus};

fn empty_object() -> String {
    "{}".into()
}

fn validate_target(queue: &str, kind: &str, json: &str, resource: Option<&str>) -> Result<()> {
    validate_nonempty(queue, "invalid target queue")?;
    validate_nonempty(kind, "invalid target type")?;
    if let Some(resource) = resource {
        validate_nonempty(resource, "invalid target resource")?;
    }
    if json.len() > 16_384 || serde_json::from_str::<Value>(json).is_err() {
        return Err(invalid("target requires valid JSON up to 16 KiB"));
    }
    Ok(())
}

/// A private, immediate standalone Job target. Preserve the supplied JSON
/// text across language boundaries instead of formatting it at dispatch.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnqueueTarget {
    pub queue: String,
    pub job_type: String,
    #[serde(default = "empty_object")]
    pub payload_json: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedup_key: Option<String>,
}

impl std::fmt::Debug for EnqueueTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnqueueTarget").finish_non_exhaustive()
    }
}

impl EnqueueTarget {
    /// New target with an empty object payload and no shared keys.
    pub fn new(queue: impl Into<String>, job_type: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            job_type: job_type.into(),
            payload_json: empty_object(),
            dedup_key: None,
            concurrency_key: None,
        }
    }

    /// Validate all declaration fields, including the exact input bytes.
    pub fn validate(&self) -> Result<()> {
        validate_target(
            &self.queue,
            &self.job_type,
            &self.payload_json,
            self.concurrency_key.as_deref(),
        )?;
        if let Some(key) = &self.dedup_key {
            validate_nonempty(key, "invalid target dedup key")?;
        }
        Ok(())
    }

    pub(crate) fn pending(&self, now: DateTime<Utc>) -> Result<Job> {
        let payload = serde_json::from_str(&self.payload_json).map_err(|_| super::corrupt())?;
        Ok(self.new_job(now, payload))
    }

    pub(crate) fn new_job(&self, now: DateTime<Utc>, payload: Value) -> Job {
        let req = EnqueueRequest {
            queue: self.queue.clone(),
            job_type: self.job_type.clone(),
            payload_json: payload,
            concurrency_key: self.concurrency_key.clone(),
            dedup_key: self.dedup_key.clone(),
            ..Default::default()
        };
        Job::pending(req, None, now)
    }

    pub(crate) fn check_owner(&self, job: &Job, now: DateTime<Utc>) -> Result<()> {
        if job.run_id.is_some()
            || job.job_type != self.job_type
            || job.queue != self.queue
            || job.dedup_key != self.dedup_key
            || !job.status.active()
            || job.expired(now)
        {
            return Err(JobLoomError::AlreadyExists(
                "incompatible active target".into(),
            ));
        }
        Ok(())
    }
}

/// An immutable, private finish policy. No deduplication or receipt can
/// couple the parent's final settlement to an unrelated active Job.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunFinishPolicy {
    pub queue: String,
    pub job_type: String,
    #[serde(default = "empty_object")]
    pub payload_json: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    /// None selects all four terminal outcomes, never an empty set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub when: Option<Vec<RunStatus>>,
}

impl std::fmt::Debug for RunFinishPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunFinishPolicy").finish_non_exhaustive()
    }
}

impl RunFinishPolicy {
    /// Create a policy selecting every terminal generation.
    pub fn new(queue: impl Into<String>, job_type: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            job_type: job_type.into(),
            payload_json: empty_object(),
            concurrency_key: None,
            when: None,
        }
    }

    /// Validate the original target before admitting any Run members.
    pub fn validate(&self) -> Result<()> {
        validate_target(
            &self.queue,
            &self.job_type,
            &self.payload_json,
            self.concurrency_key.as_deref(),
        )?;
        if let Some(states) = &self.when
            && (!(1..=4).contains(&states.len())
                || states
                    .iter()
                    .enumerate()
                    .any(|(i, s)| !s.terminal() || states[..i].contains(s)))
        {
            return Err(invalid("expected distinct terminal Run conditions"));
        }
        Ok(())
    }

    pub(crate) fn input(&self) -> Result<Value> {
        serde_json::from_str(&self.payload_json).map_err(|_| super::corrupt())
    }

    /// Called only at a terminal edge under the Run guard. The random Job
    /// namespace cannot overlap the reserved generation-specific finish ID.
    pub(crate) fn seal(&self, run: &mut Run, input: &Value) -> (RunFinish, Option<Job>) {
        debug_assert!(run.status.terminal() && run.running_items == 0);
        let at = run.finished_at.expect("terminal Run has a finish time");
        run.terminal_generation = run
            .terminal_generation
            .checked_add(1)
            .expect("reopen is fenced");
        let selected = self
            .when
            .as_ref()
            .is_none_or(|states| states.contains(&run.status));
        let job = selected.then(|| {
            let payload = json!({
                "input": input,
                "run": {
                    "run_id": run.id, "terminal_generation":run.terminal_generation.to_string(),
                    "status":run.status, "total_items":run.total_items, "completed_items":run.completed_items,
                    "failed_items":run.failed_items, "cancelled_items":run.cancelled_items,
                    "finished_at_ms":at.timestamp_millis()
                }
            });
            let req = EnqueueRequest {
                queue:self.queue.clone(),job_type:self.job_type.clone(),payload_json:payload,
                concurrency_key:self.concurrency_key.clone(), ..Default::default()
            };
            let mut job = Job::pending(req,None,at);
            job.id = format!("fin_{}_{}",run.id,run.terminal_generation);
            job
        });
        let summary = RunFinish {
            run_id: run.id.clone(),
            terminal_generation: run.terminal_generation,
            status: run.status,
            total_items: run.total_items,
            completed_items: run.completed_items,
            failed_items: run.failed_items,
            cancelled_items: run.cancelled_items,
            finished_at: at,
            outcome: if selected {
                FinishOutcome::Enqueued
            } else {
                FinishOutcome::Skipped
            },
            job_id: job.as_ref().map(|j| j.id.clone()),
            job_status: job.as_ref().map(|j| j.status),
        };
        (summary, job)
    }
}
