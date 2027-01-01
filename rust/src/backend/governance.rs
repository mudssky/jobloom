//! Optional governance commands. Never synthesize a guarded write from a
//! lookup followed by an unconditional mutation on a legacy adapter.
use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep_until};

use super::{Page, instant, invalid, validate_nonempty};
use crate::{Job, JobLoom, JobLoomError, Result};

/// One active restriction. A missing type means the whole queue.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueuePause {
    pub id: String,
    pub queue: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_type: Option<String>,
    #[serde(serialize_with = "crate::types::timestamp")]
    pub paused_at: DateTime<Utc>,
}

/// Result for this scope only, not a prediction about a future claim.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueuePauseState {
    pub queue: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_type: Option<String>,
    pub paused: bool,
}

/// Exact queue and optional exclusive (paused_at, id) cursor.
#[derive(Clone, Debug, Default)]
pub struct QueuePauseFilter {
    pub queue: Option<String>,
    pub page: Page,
}

impl QueuePauseFilter {
    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(queue) = &self.queue {
            check_scope(queue, None)?;
        }
        self.page.validate()
    }
}

/// Exact filters on standalone dead Jobs; time range is half-open.
#[derive(Clone, Debug, Default)]
pub struct DeadJobFilter {
    pub queue: Option<String>,
    pub job_type: Option<String>,
    pub error_code: Option<String>,
    pub finished_from: Option<DateTime<Utc>>,
    pub finished_before: Option<DateTime<Utc>>,
    pub page: Page,
}

impl DeadJobFilter {
    pub(crate) fn validate(&self) -> Result<()> {
        self.page.validate()?;
        if self.page.limit > 101
            || self.queue.as_ref().is_some_and(String::is_empty)
            || self.job_type.as_ref().is_some_and(String::is_empty)
            || matches!((self.finished_from, self.finished_before), (Some(a), Some(b)) if a >= b)
        {
            return Err(invalid("invalid dead-letter filter or page"));
        }
        for bound in [self.finished_from, self.finished_before]
            .into_iter()
            .flatten()
        {
            if instant(bound)? != bound {
                return Err(invalid("expected integral milliseconds"));
            }
        }
        if let Some(code) = &self.error_code {
            crate::types::validate_error_code(code)?;
        }
        Ok(())
    }
}

/// Confirmation of one observed death. Tokens are never JSON numbers.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ReplayTarget {
    pub id: String,
    #[serde(with = "crate::types::ordinal")]
    pub fencing_token: i64,
}

// Serde accepts a positional sequence for an ordinary struct. Require
// an object at every nested target while preserving duplicate-field checks.
impl<'de> Deserialize<'de> for ReplayTarget {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        struct Target;
        impl<'de> serde::de::Visitor<'de> for Target {
            type Value = ReplayTarget;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an exact ID/token object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Proof {
                    id: String,
                    #[serde(with = "crate::types::ordinal")]
                    fencing_token: i64,
                }
                let proof = Proof::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                Ok(ReplayTarget {
                    id: proof.id,
                    fencing_token: proof.fencing_token,
                })
            }
        }
        decoder.deserialize_map(Target)
    }
}

/// A successful result means requeued, not executed. An unknown outcome
/// must be reconciled on the same authority, never automatically replayed.
#[derive(Debug)]
pub struct ReplayOutcome {
    pub id: String,
    pub result: Result<()>,
}

pub(super) fn check_scope(queue: &str, job_type: Option<&str>) -> Result<()> {
    if queue.is_empty() || job_type.is_some_and(str::is_empty) {
        return Err(invalid("empty queue or job type"));
    }
    Ok(())
}

pub(super) fn check_cooldown(key: &str, delay_ms: i64) -> Result<()> {
    validate_nonempty(key, "invalid resource key")?;
    check_duration(delay_ms)
}

pub(super) fn check_duration(ms: i64) -> Result<()> {
    if !(1..=86_400_000).contains(&ms) {
        return Err(invalid("duration must be in 1..=86400000 ms"));
    }
    Ok(())
}

pub(super) fn check_key(queue: &str, key: &str) -> Result<()> {
    if queue.is_empty() || key.is_empty() {
        return Err(invalid("empty queue or dedup key"));
    }
    Ok(())
}

pub(super) fn check_proof(id: &str, token: i64) -> Result<()> {
    if id.is_empty() || id.chars().count() > 255 || token < 0 {
        return Err(invalid("invalid job proof"));
    }
    Ok(())
}

pub(super) fn check_limit(limit: usize) -> Result<()> {
    if !(1..=64).contains(&limit) {
        return Err(invalid("limit must be in 1..=64"));
    }
    Ok(())
}

/// Atomic operations available only on governance-aware writable stores.
#[async_trait]
pub trait GovernanceStore: Send + Sync {
    /// Set exactly one restriction; repeated pauses retain their identity.
    async fn set_pause(
        &self,
        queue: &str,
        job_type: Option<&str>,
        paused: bool,
    ) -> Result<QueuePauseState>;

    /// Stop new reservations without interrupting existing owners.
    async fn pause_queue(&self, queue: &str) -> Result<QueuePauseState> {
        self.set_pause(queue, None, true).await
    }

    /// Remove only the whole-queue restriction.
    async fn resume_queue(&self, queue: &str) -> Result<QueuePauseState> {
        self.set_pause(queue, None, false).await
    }

    /// Stop new reservations of this type on this queue.
    async fn pause_job_type(&self, queue: &str, job_type: &str) -> Result<QueuePauseState> {
        self.set_pause(queue, Some(job_type), true).await
    }

    /// Remove only this queue-local type restriction.
    async fn resume_job_type(&self, queue: &str, job_type: &str) -> Result<QueuePauseState> {
        self.set_pause(queue, Some(job_type), false).await
    }

    /// Atomically extend the independent start gate for a configured resource.
    async fn cooldown_resource(&self, key: &str, delay_ms: i64) -> Result<DateTime<Utc>>;

    /// Look up the current active owner, including an unsettled expired Job.
    async fn get_job_by_dedup_key(&self, queue: &str, key: &str) -> Result<Option<Job>>;

    /// Cancel only if the exact binding and lifetime token are still current.
    async fn cancel_by_dedup_key(
        &self,
        queue: &str,
        key: &str,
        expected_job_id: &str,
        expected_fencing_token: i64,
    ) -> Result<Job>;

    /// Requeue a single confirmed standalone death, not a subsequent one.
    async fn retry_confirmed(&self, target: &ReplayTarget) -> Result<Job>;

    /// Validate everything before the first write. Space operation starts on
    /// the monotonic clock, outside transactions and without a catch-up burst.
    async fn replay_dead_jobs(
        &self,
        targets: Vec<ReplayTarget>,
        max_per_second: u32,
    ) -> Result<Vec<ReplayOutcome>> {
        replay(self, targets, max_per_second).await
    }

    /// Settle at most 1–64 elapsed waiting Jobs across all queues.
    async fn expire_jobs(&self, limit: usize) -> Result<usize>;
}

pub(crate) fn validate_selection(targets: &[ReplayTarget], max_per_second: u32) -> Result<()> {
    if !(1..=100).contains(&targets.len()) || !(1..=100).contains(&max_per_second) {
        return Err(invalid("invalid replay size or rate"));
    }
    let mut seen = HashSet::new();
    for target in targets {
        check_proof(&target.id, target.fencing_token)?;
        if !seen.insert(&target.id) {
            return Err(invalid("duplicate replay target"));
        }
    }
    Ok(())
}

pub(super) async fn replay<S: GovernanceStore + ?Sized>(
    store: &S,
    targets: Vec<ReplayTarget>,
    max_per_second: u32,
) -> Result<Vec<ReplayOutcome>> {
    validate_selection(&targets, max_per_second)?;
    let gap = Duration::from_millis(1000_u64.div_ceil(max_per_second.into()));
    let mut next = None;
    let mut outcomes = Vec::with_capacity(targets.len());
    for target in targets {
        if let Some(at) = next {
            sleep_until(at).await;
        }
        next = Some(Instant::now() + gap);
        let result = store.retry_confirmed(&target).await.map(|_| ());
        outcomes.push(ReplayOutcome {
            id: target.id,
            result,
        });
    }
    Ok(outcomes)
}

pub(super) fn unsupported() -> JobLoomError {
    JobLoomError::BackendUnavailable("governance not supported".into())
}

impl JobLoom {
    fn governance(&self) -> Result<&dyn GovernanceStore> {
        self.backend.governance_store().ok_or_else(unsupported)
    }

    /// Stop new reservations on this queue.
    pub async fn pause_queue(&self, queue: &str) -> Result<QueuePauseState> {
        self.governance()?.pause_queue(queue).await
    }

    /// Resume this queue, leaving any type restrictions in place.
    pub async fn resume_queue(&self, queue: &str) -> Result<QueuePauseState> {
        self.governance()?.resume_queue(queue).await
    }

    /// Stop new reservations of this type on this queue.
    pub async fn pause_job_type(&self, queue: &str, job_type: &str) -> Result<QueuePauseState> {
        self.governance()?.pause_job_type(queue, job_type).await
    }

    /// Remove only this queue-local type restriction.
    pub async fn resume_job_type(&self, queue: &str, job_type: &str) -> Result<QueuePauseState> {
        self.governance()?.resume_job_type(queue, job_type).await
    }

    /// List active pauses newest first.
    pub async fn list_queue_pauses(&self, filter: QueuePauseFilter) -> Result<Vec<QueuePause>> {
        self.backend.list_queue_pauses(filter).await
    }

    /// Extend, never shorten, the resource's shared start gate.
    pub async fn cooldown_resource(&self, key: &str, delay_ms: i64) -> Result<DateTime<Utc>> {
        self.governance()?.cooldown_resource(key, delay_ms).await
    }

    /// Read the active Job behind a dedup key (never exposed by Ops).
    pub async fn get_job_by_dedup_key(&self, queue: &str, key: &str) -> Result<Option<Job>> {
        self.governance()?.get_job_by_dedup_key(queue, key).await
    }

    /// Cancel only the observed Job, not a replacement or a later claim.
    pub async fn cancel_by_dedup_key(
        &self,
        queue: &str,
        key: &str,
        expected_job_id: &str,
        expected_fencing_token: i64,
    ) -> Result<Job> {
        self.governance()?
            .cancel_by_dedup_key(queue, key, expected_job_id, expected_fencing_token)
            .await
    }

    /// Read standalone deaths ordered by finish time and ID, newest first.
    pub async fn preview_dead_jobs(&self, filter: DeadJobFilter) -> Result<Vec<Job>> {
        if filter.page.limit > 100 {
            return Err(invalid("dead-letter page limit exceeds 100"));
        }
        self.backend.preview_dead_jobs(filter).await
    }

    /// Requeue only this confirmed selection; inspect each independent result.
    pub async fn replay_dead_jobs(
        &self,
        targets: Vec<ReplayTarget>,
        max_per_second: u32,
    ) -> Result<Vec<ReplayOutcome>> {
        self.governance()?
            .replay_dead_jobs(targets, max_per_second)
            .await
    }

    /// Settle a bounded page of expired waiting Jobs, without deleting them.
    pub async fn expire_jobs(&self, limit: usize) -> Result<usize> {
        self.governance()?.expire_jobs(limit).await
    }
}
