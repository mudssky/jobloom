//! Closed read projections shared by the SDK and Ops. No private target,
//! result, relationship key, metadata or raw error is serialized here.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{ScheduleKind, ScheduleRecord, corrupt};
use crate::types::{optional_time, ordinal, timestamp};
use crate::{
    JobStatus, Result, RunStatus, ScheduleMode, ScheduleRunStatus, ScheduleState, TriggerSource,
};

/// The original closed Schedule projection, without the private destination.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScheduleView {
    pub id: String,
    pub name: String,
    pub cron_expr: Option<String>,
    pub interval_seconds: Option<u64>,
    #[serde(deserialize_with = "crate::timezone::stored")]
    pub timezone: String,
    pub mode: ScheduleMode,
    pub allow_concurrent: bool,
    pub enabled: bool,
    pub paused: bool,
    pub running_run_id: Option<String>,
    #[serde(serialize_with = "optional_time")]
    pub next_run_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_time")]
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_status: Option<ScheduleRunStatus>,
    pub last_duration_ms: Option<i64>,
    pub consecutive_failures: u32,
}

impl From<&ScheduleState> for ScheduleView {
    fn from(s: &ScheduleState) -> Self {
        let d = &s.def;
        Self {
            id: d.id.clone(),
            name: d.name.clone(),
            cron_expr: d.cron_expr.clone(),
            interval_seconds: d.interval_seconds,
            timezone: crate::canonical_timezone(&d.timezone)
                .unwrap_or(&d.timezone)
                .to_owned(),
            mode: d.mode,
            allow_concurrent: d.allow_concurrent,
            enabled: s.enabled,
            paused: s.paused,
            running_run_id: s.running_run_id.clone(),
            next_run_at: s.next_run_at,
            last_run_at: s.last_run_at,
            last_status: s.last_status,
            last_duration_ms: s.last_duration_ms,
            consecutive_failures: s.consecutive_failures,
        }
    }
}

/// A public definition or a minimal tombstone.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScheduleDefinition {
    pub id: String,
    pub revision: i64,
    pub kind: ScheduleKind,
    pub deleted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_type: Option<String>,
}

impl From<&ScheduleRecord> for ScheduleDefinition {
    fn from(row: &ScheduleRecord) -> Self {
        Self {
            id: row.def.id.clone(),
            revision: row.revision,
            kind: row.target_kind,
            deleted: row.deleted,
            schedule: (!row.deleted).then(|| ScheduleView::from(&row.state)),
            queue: row.target.as_ref().map(|t| t.queue.clone()),
            job_type: row.target.as_ref().map(|t| t.job_type.clone()),
        }
    }
}

impl ScheduleDefinition {
    pub(crate) fn check(&self) -> Result<()> {
        let enqueue = self.kind == ScheduleKind::Enqueue && !self.deleted;
        if self.id.is_empty()
            || !(1..=i32::MAX as i64).contains(&self.revision)
            || self.schedule.is_some() == self.deleted
            || self.schedule.as_ref().is_some_and(|s| {
                s.id != self.id || (enqueue && (s.allow_concurrent || s.running_run_id.is_some()))
            })
            || self.queue.is_some() != enqueue
            || self.job_type.is_some() != enqueue
            || self.queue.as_ref().is_some_and(|s| s.trim().is_empty())
            || self.job_type.as_ref().is_some_and(|s| s.trim().is_empty())
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

/// Decision taken at admission, not the execution result of the target.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOutcome {
    Enqueued,
    Deduplicated,
}

/// A retained, immutable ScheduleRun association plus the target's current status.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScheduleDelivery {
    pub id: String,
    pub schedule_id: String,
    pub revision: i64,
    pub trigger_source: TriggerSource,
    #[serde(serialize_with = "optional_time")]
    pub scheduled_for: Option<DateTime<Utc>>,
    #[serde(serialize_with = "timestamp")]
    pub started_at: DateTime<Utc>,
    pub outcome: DeliveryOutcome,
    pub job_id: String,
    pub job_status: Option<JobStatus>,
}

impl ScheduleDelivery {
    pub(crate) fn check(&self, parent: &str) -> Result<()> {
        let valid = match self.trigger_source {
            TriggerSource::Schedule => self.scheduled_for.is_some_and(|at| at <= self.started_at),
            TriggerSource::Manual => {
                self.scheduled_for.is_none()
                    && self
                        .id
                        .strip_prefix("srun_")
                        .is_some_and(super::valid_intent)
            }
            TriggerSource::Event => false,
        };
        if !valid
            || self.id.is_empty()
            || self.job_id.is_empty()
            || self.schedule_id != parent
            || !(1..=i32::MAX as i64).contains(&self.revision)
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

/// Whether the selected Run outcome admitted an independent Job.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishOutcome {
    Enqueued,
    Skipped,
}

/// One frozen generation. The target may have been removed independently.
#[derive(Clone, Debug, Deserialize)]
pub struct RunFinish {
    pub run_id: String,
    #[serde(with = "ordinal")]
    pub terminal_generation: i64,
    pub status: RunStatus,
    pub total_items: u64,
    pub completed_items: u64,
    pub failed_items: u64,
    pub cancelled_items: u64,
    pub finished_at: DateTime<Utc>,
    pub outcome: FinishOutcome,
    pub job_id: Option<String>,
    pub job_status: Option<JobStatus>,
}

impl Serialize for RunFinish {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut row = serializer.serialize_map(None)?;
        row.serialize_entry("run_id", &self.run_id)?;
        row.serialize_entry("terminal_generation", &self.terminal_generation.to_string())?;
        row.serialize_entry("status", &self.status)?;
        row.serialize_entry("total_items", &self.total_items)?;
        row.serialize_entry("completed_items", &self.completed_items)?;
        row.serialize_entry("failed_items", &self.failed_items)?;
        row.serialize_entry("cancelled_items", &self.cancelled_items)?;
        row.serialize_entry(
            "finished_at",
            &self
                .finished_at
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        )?;
        row.serialize_entry("outcome", &self.outcome)?;
        if let Some(job) = &self.job_id {
            row.serialize_entry("job_id", job)?;
            row.serialize_entry("job_status", &self.job_status)?;
        }
        row.end()
    }
}

/// At most 16 most-recent Run terminal summaries, by exact descending ordinal.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunFinishHistory {
    pub finishes: Vec<RunFinish>,
    pub truncated: bool,
}

impl RunFinishHistory {
    pub(crate) fn new(run_id: &str, finishes: Vec<RunFinish>) -> Result<Self> {
        let truncated = finishes.first().is_some_and(|r| r.terminal_generation > 16);
        let history = Self {
            finishes,
            truncated,
        };
        history.check(run_id)?;
        Ok(history)
    }

    pub(crate) fn check(&self, run_id: &str) -> Result<()> {
        let latest = self
            .finishes
            .first()
            .map_or(0, |row| row.terminal_generation);
        if self.truncated != (latest > 16) || self.finishes.len() as i64 != latest.min(16) {
            return Err(corrupt());
        }
        for (offset, row) in self.finishes.iter().enumerate() {
            let counts = row
                .completed_items
                .checked_add(row.failed_items)
                .and_then(|n| n.checked_add(row.cancelled_items));
            let state = match row.status {
                RunStatus::Completed => row.completed_items == row.total_items,
                RunStatus::Failed => row.completed_items == 0,
                RunStatus::PartialFailed => {
                    row.completed_items > 0 && row.completed_items < row.total_items
                }
                RunStatus::Cancelled => row.cancelled_items > 0,
                _ => false,
            };
            if row.run_id != run_id
                || row.terminal_generation <= 0
                || row.terminal_generation != latest - offset as i64
                || !state
                || row.total_items == 0
                || counts != Some(row.total_items)
                || row.job_id.is_some() != (row.outcome == FinishOutcome::Enqueued)
                || row.job_id.as_ref().is_some_and(String::is_empty)
                || row.job_id.is_none() && row.job_status.is_some()
            {
                return Err(corrupt());
            }
        }
        Ok(())
    }
}
