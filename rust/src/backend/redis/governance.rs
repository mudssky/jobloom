//! Governed work belongs to one Redis authority, even before the first
//! send. A local delegate cannot enforce a remote pause or a shared gate.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;

use super::{RedisBackend, transport::Remote, wire};
use crate::backend::governance::*;
use crate::{FallbackPolicy, Job, JobLoomError, RedisConfig, Result};

/// Progress of one explicit offline 0001 → 0002 → 0003 → 0004 migration page.
#[derive(Clone, Debug, Deserialize)]
pub struct RedisUpgrade {
    /// Current marker. Intermediate barriers are not completion.
    pub version: String,
    /// Only this flag, not a short or empty page, signals completion.
    pub done: bool,
    /// Entries inspected on this page.
    pub inspected: usize,
}

fn require_remote(fallback: bool) -> Result<()> {
    if fallback {
        return Err(JobLoomError::InvalidStateTransition(
            "governance requires FailClosed".into(),
        ));
    }
    Ok(())
}

impl RedisBackend {
    /// Run one offline migration page. Fence every old writer and take a
    /// backup first. Never resume an uncertain page without reconciliation.
    pub async fn upgrade_storage(config: &RedisConfig, limit: usize) -> Result<RedisUpgrade> {
        require_remote(config.fallback != FallbackPolicy::FailClosed)?;
        check_limit(limit)?;
        Remote::upgrade(config, limit).await
    }

    pub(super) fn require_governance(&self) -> Result<()> {
        require_remote(self.local.is_some())
    }
}

#[async_trait]
impl GovernanceStore for RedisBackend {
    async fn set_pause(
        &self,
        queue: &str,
        kind: Option<&str>,
        paused: bool,
    ) -> Result<QueuePauseState> {
        self.require_governance()?;
        check_scope(queue, kind)?;
        let op = match (kind, paused) {
            (None, true) => "pause_queue",
            (None, false) => "resume_queue",
            (Some(_), true) => "pause_job_type",
            (Some(_), false) => "resume_job_type",
        };
        self.remote
            .write(
                op,
                json!({"queue": queue, "job_type": kind, "id": paused.then(wire::id)}),
            )
            .await
    }

    async fn cooldown_resource(&self, key: &str, delay_ms: i64) -> Result<DateTime<Utc>> {
        self.require_governance()?;
        check_cooldown(key, delay_ms)?;
        self.remote
            .write(
                "cooldown_resource",
                json!({"resource_key":key,"delay_ms":delay_ms}),
            )
            .await
    }

    async fn get_job_by_dedup_key(&self, queue: &str, key: &str) -> Result<Option<Job>> {
        self.require_governance()?;
        check_key(queue, key)?;
        self.remote
            .read(
                "get_job_by_dedup_key",
                json!({"queue":queue,"dedup_key":key}),
            )
            .await
    }

    async fn cancel_by_dedup_key(
        &self,
        queue: &str,
        key: &str,
        id: &str,
        token: i64,
    ) -> Result<Job> {
        self.require_governance()?;
        check_key(queue, key)?;
        check_proof(id, token)?;
        self.remote
            .write(
                "cancel_by_dedup_key",
                json!({
                    "queue":queue, "dedup_key":key, "expected_job_id":id,
                    "expected_fencing_token":token.to_string()
                }),
            )
            .await
    }

    async fn retry_confirmed(&self, target: &ReplayTarget) -> Result<Job> {
        self.require_governance()?;
        check_proof(&target.id, target.fencing_token)?;
        self.remote
            .write(
                "retry_dead_job",
                json!({
                    "job_id":target.id, "expected_fencing_token":target.fencing_token.to_string()
                }),
            )
            .await
    }

    async fn replay_dead_jobs(
        &self,
        targets: Vec<ReplayTarget>,
        max_per_second: u32,
    ) -> Result<Vec<ReplayOutcome>> {
        self.require_governance()?;
        replay(self, targets, max_per_second).await
    }

    async fn expire_jobs(&self, limit: usize) -> Result<usize> {
        self.require_governance()?;
        check_limit(limit)?;
        self.remote
            .write("expire_jobs", json!({"limit": limit}))
            .await
    }
}
