//! Retention is a separate store capability; it never starts a background sweep.
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use super::invalid;
use crate::{JobLoomError, JobStatus, LeaderGuard, Result};

/// Integral retention windows in milliseconds. Zero means keep indefinitely.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionPolicy {
    /// Completed and cancelled Jobs, plus the replay window of every Run.
    pub jobs_ms: i64,
    /// Separate dead-letter window; never implied by jobs_ms.
    pub dead_ms: i64,
    /// Additional protection for a nonempty submission receipt.
    pub receipts_ms: i64,
    /// Finished schedule executions, not the definition or active leases.
    pub schedule_runs_ms: i64,
    /// Offline registrations, counted from the worker's recorded expiry.
    pub workers_ms: i64,
    /// Per-class deletion limit for standalone Jobs, Runs and ScheduleRuns.
    pub limit: usize,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            jobs_ms: 0,
            dead_ms: 0,
            receipts_ms: 0,
            schedule_runs_ms: 0,
            workers_ms: 0,
            limit: 16,
        }
    }
}

impl RetentionPolicy {
    /// Validate all windows and the limit, including on otherwise disabled passes.
    pub fn validate(&self) -> Result<()> {
        if !(1..=64).contains(&self.limit)
            || [
                self.jobs_ms,
                self.dead_ms,
                self.receipts_ms,
                self.schedule_runs_ms,
                self.workers_ms,
            ]
            .into_iter()
            .any(|ms| !(0..=315_360_000_000).contains(&ms))
        {
            return Err(invalid("invalid retention window or limit"));
        }
        Ok(())
    }

    pub(super) fn disabled(self) -> bool {
        self.jobs_ms == 0 && self.dead_ms == 0 && self.schedule_runs_ms == 0 && self.workers_ms == 0
    }

    pub(super) fn cutoffs(self, now: DateTime<Utc>) -> Cutoffs {
        let before = |ms| {
            if ms == 0 {
                None
            } else {
                now.checked_sub_signed(Duration::milliseconds(ms))
            }
        };
        Cutoffs {
            jobs: before(self.jobs_ms),
            dead: before(self.dead_ms),
            receipts: before(self.receipts_ms),
            history: before(self.schedule_runs_ms),
            workers: before(self.workers_ms),
        }
    }
}

pub(super) struct Cutoffs {
    pub jobs: Option<DateTime<Utc>>,
    pub dead: Option<DateTime<Utc>>,
    pub receipts: Option<DateTime<Utc>>,
    pub history: Option<DateTime<Utc>>,
    pub workers: Option<DateTime<Utc>>,
}

impl Cutoffs {
    pub fn eligible(
        &self,
        status: JobStatus,
        finished: Option<DateTime<Utc>>,
        receipt: bool,
        group_finish: Option<DateTime<Utc>>,
    ) -> bool {
        let Some(finish) = finished else { return false };
        let floor = group_finish.map_or(finish, |group| group.max(finish));
        let limit = match status {
            JobStatus::Completed | JobStatus::Cancelled => self.jobs,
            JobStatus::Dead => self.dead,
            _ => return false,
        };
        limit.is_some_and(|t| floor <= t) && (!receipt || self.receipts.is_some_and(|t| floor <= t))
    }
}

/// Counts of confirmed removals, not inspected or skipped candidates.
#[derive(Default, Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CleanupReport {
    /// Includes all members of removed Runs.
    pub jobs: usize,
    /// Whole Runs only; a pass removes at most 1024 members across them.
    pub runs: usize,
    /// Completed, failed or skipped schedule executions.
    pub schedule_runs: usize,
    /// Offline Worker registrations only, never their active Jobs.
    #[serde(default)]
    pub workers: usize,
}

/// Optional bounded maintenance on one storage authority.
#[async_trait]
pub trait RetentionStore: Send + Sync {
    /// Perform one explicit pass. A short result does not imply an empty store.
    /// Never retry an unconfirmed mutation on a different authority.
    async fn cleanup(&self, policy: RetentionPolicy) -> Result<CleanupReport>;

    /// One automatic pass, fenced by the independent maintenance term.
    async fn cleanup_guarded(
        &self,
        _policy: RetentionPolicy,
        _guard: &LeaderGuard,
    ) -> Result<CleanupReport> {
        Err(super::governance::unsupported())
    }
}

pub(super) fn verify_maintenance(
    current: Option<&LeaderGuard>,
    expected: Option<&LeaderGuard>,
    now: DateTime<Utc>,
) -> Result<()> {
    match (current.filter(|guard| guard.expires_at > now), expected) {
        (None, None) => Ok(()),
        (Some(guard), Some(proof))
            if proof.lock_name == "maintenance"
                && guard.holder_id == proof.holder_id
                && guard.generation == proof.generation =>
        {
            Ok(())
        }
        _ => Err(JobLoomError::FencingMismatch {
            job_id: "maintenance".into(),
        }),
    }
}
