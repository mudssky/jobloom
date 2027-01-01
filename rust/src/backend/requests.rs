//! Request types and input normalization shared by native store adapters.
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Attempt, Job, JobLoomError, JobStatus, Priority, Result, RunStatus, ScheduleRun, ScheduleState,
    TriggerSource, WorkerStatus,
};

pub(crate) fn invalid(reason: &str) -> JobLoomError {
    JobLoomError::InvalidArgument(reason.into())
}

/// All stores make ordering and lease comparisons at millisecond precision.
pub(crate) fn millis(time: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(time.timestamp_millis()).expect("existing instant")
}

pub(crate) fn instant(time: DateTime<Utc>) -> Result<DateTime<Utc>> {
    if !(0..=99_999_999_999_999).contains(&time.timestamp_millis()) {
        return Err(invalid("instant outside storage range"));
    }
    Ok(millis(time))
}

pub(crate) fn add_ms(now: DateTime<Utc>, delay: i64) -> Result<DateTime<Utc>> {
    Duration::try_milliseconds(delay)
        .filter(|d| *d >= Duration::zero())
        .and_then(|d| now.checked_add_signed(d))
        .ok_or_else(|| invalid("invalid delay"))
        .and_then(instant)
}

pub(crate) fn deadline(now: DateTime<Utc>, lease_duration_ms: i64) -> Result<DateTime<Utc>> {
    if lease_duration_ms <= 0 {
        return Err(invalid("lease duration must be positive"));
    }
    add_ms(now, lease_duration_ms)
}

pub(crate) fn optional(s: Option<String>) -> Option<String> {
    s.filter(|value| !value.is_empty())
}

fn validate_budget(max_attempts: u32) -> Result<()> {
    if !(1..=i32::MAX as u32).contains(&max_attempts) {
        return Err(invalid("max_attempts must be between 1 and 2147483647"));
    }
    Ok(())
}

/// A standalone job. Use SubmitRunRequest to create Run membership.
#[derive(Debug, Clone)]
pub struct EnqueueRequest {
    pub queue: String,
    pub job_type: String,
    pub payload_json: Value,
    pub item_key: Option<String>,
    pub dedup_key: Option<String>,
    pub concurrency_key: Option<String>,
    pub submission_id: Option<String>,
    pub cache_key: Option<String>,
    pub trace_parent: Option<String>,
    /// Hard duration per Attempt in milliseconds, independent of lease renewal.
    pub execution_timeout_ms: Option<i64>,
    /// Absolute deadline for new starts only.
    pub expires_at: Option<DateTime<Utc>>,
    /// Explicitly eligible for a configured lossy local fallback **before send**.
    pub disposable: bool,
    pub priority: Priority,
    pub max_attempts: u32,
    pub run_at: Option<DateTime<Utc>>,
}

impl Default for EnqueueRequest {
    fn default() -> Self {
        Self {
            queue: "default".into(),
            job_type: String::new(),
            payload_json: serde_json::json!({}),
            item_key: None,
            dedup_key: None,
            concurrency_key: None,
            submission_id: None,
            cache_key: None,
            trace_parent: None,
            execution_timeout_ms: None,
            expires_at: None,
            disposable: false,
            priority: Priority::NORMAL,
            max_attempts: 3,
            run_at: None,
        }
    }
}

impl EnqueueRequest {
    /// Build an immediate, non-disposable Job on the default queue.
    pub fn new(job_type: impl Into<String>, payload_json: Value) -> Self {
        Self {
            job_type: job_type.into(),
            payload_json,
            ..Default::default()
        }
    }

    /// Apply the wire contract before conflict detection, including SQL NULL semantics.
    pub fn normalized(mut self) -> Result<Self> {
        if self.job_type.is_empty() || self.queue.is_empty() {
            return Err(invalid("job_type and queue must be nonempty"));
        }
        validate_budget(self.max_attempts)?;
        self.item_key = optional(self.item_key);
        self.dedup_key = optional(self.dedup_key);
        self.concurrency_key = optional(self.concurrency_key);
        self.submission_id = optional(self.submission_id);
        self.cache_key = optional(self.cache_key);
        self.trace_parent = optional(self.trace_parent);
        self.run_at = self.run_at.map(instant).transpose()?;
        validate_time_bounds(self.execution_timeout_ms, self.expires_at)?;
        Ok(self)
    }
}

fn validate_time_bounds(timeout: Option<i64>, expiry: Option<DateTime<Utc>>) -> Result<()> {
    if let Some(ms) = timeout {
        super::governance::check_duration(ms)?;
    }
    if let Some(at) = expiry
        && instant(at)? != at
    {
        return Err(invalid("expected integral expiry milliseconds"));
    }
    Ok(())
}

/// Result of submitting one Job; a duplicate returns the original row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueOutcome {
    pub job: Job,
    pub deduplicated: bool,
    pub priority_bumped: bool,
}

/// Input preserved by clone and rerun operations.
#[derive(Debug, Clone)]
pub struct SubmitRunItem {
    pub item_key: Option<String>,
    pub dedup_key: Option<String>,
    pub concurrency_key: Option<String>,
    pub payload_json: Value,
    pub priority: Option<Priority>,
    pub cache_key: Option<String>,
    pub trace_parent: Option<String>,
    /// Hard duration per Attempt in milliseconds, independent of lease renewal.
    pub execution_timeout_ms: Option<i64>,
    /// Absolute deadline for new starts only.
    pub expires_at: Option<DateTime<Utc>>,
}

impl SubmitRunItem {
    /// An unkeyed item inheriting its Run's type and retry budget.
    pub fn new(payload_json: Value) -> Self {
        Self {
            item_key: None,
            dedup_key: None,
            concurrency_key: None,
            payload_json,
            priority: None,
            cache_key: None,
            trace_parent: None,
            execution_timeout_ms: None,
            expires_at: None,
        }
    }
}

/// An indivisible batch, never a request to attach already-active jobs.
#[derive(Debug, Clone)]
pub struct SubmitRunRequest {
    pub task_type: String,
    pub queue: String,
    pub run_concurrency: usize,
    /// None: use the registered budget via JobLoom, or three via a raw store.
    pub max_attempts: Option<u32>,
    pub items: Vec<SubmitRunItem>,
    /// Optional, immutable target for each selected terminal generation.
    pub on_finish: Option<crate::RunFinishPolicy>,
    pub metadata_json: Option<Value>,
}

impl SubmitRunRequest {
    /// New Run with the default queue and a single concurrent slot.
    pub fn new(task_type: impl Into<String>, items: Vec<SubmitRunItem>) -> Self {
        Self {
            task_type: task_type.into(),
            items,
            on_finish: None,
            queue: "default".into(),
            run_concurrency: 1,
            max_attempts: None,
            metadata_json: None,
        }
    }

    /// Verify batch size, concurrency and retry budget.
    pub fn validate(&self) -> Result<()> {
        if self.task_type.is_empty()
            || self.queue.is_empty()
            || self.items.is_empty()
            || self.items.len() > i32::MAX as usize
            || !(1..=i32::MAX as usize).contains(&self.run_concurrency)
        {
            return Err(invalid("invalid Run type, queue, size or concurrency"));
        }
        if let Some(finish) = &self.on_finish {
            finish.validate()?;
        }
        for item in &self.items {
            validate_time_bounds(item.execution_timeout_ms, item.expires_at)?;
        }
        validate_budget(self.max_attempts.unwrap_or(3))
    }
}

/// Typed eligibility filter and the maximum number of free worker slots.
#[derive(Debug, Clone)]
pub struct ClaimRequest {
    pub queue: String,
    pub worker_id: String,
    pub limit: usize,
    pub lease_duration_ms: i64,
    /// None is unrestricted (raw store only), Some(empty) accepts nothing.
    pub accepted_job_types: Option<Vec<String>>,
}

impl Default for ClaimRequest {
    fn default() -> Self {
        Self {
            queue: "default".into(),
            worker_id: String::new(),
            limit: 1,
            lease_duration_ms: 30_000,
            accepted_job_types: None,
        }
    }
}

impl ClaimRequest {
    /// Administrative claim for a single item of any type.
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            ..Default::default()
        }
    }

    pub(crate) fn candidate_budget(&self) -> usize {
        self.limit.saturating_mul(16).clamp(256, 4096)
    }

    /// Reject invalid worker capability, capacity or deadline inputs.
    pub fn validate(&self) -> Result<()> {
        if self.worker_id.is_empty()
            || self.queue.is_empty()
            || self.limit == 0
            || self.lease_duration_ms <= 0
            || self
                .accepted_job_types
                .as_ref()
                .is_some_and(|types| types.iter().any(String::is_empty))
        {
            return Err(invalid(
                "invalid worker, queue, claim limit, lease or job type",
            ));
        }
        Ok(())
    }
}

/// Always retain the original owner tuple, never re-read the current token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobLease {
    pub job_id: String,
    pub attempt_id: String,
    #[serde(with = "crate::types::ordinal")]
    pub fencing_token: i64,
}

/// The claimed row and the precise attempt created for this lease.
#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub job: Job,
    pub attempt: Attempt,
}

impl ClaimedJob {
    /// Capture the owner proof before handing control to user code.
    pub fn lease(&self) -> JobLease {
        JobLease {
            job_id: self.job.id.clone(),
            attempt_id: self.attempt.id.clone(),
            fencing_token: self.attempt.fencing_token,
        }
    }
}

/// Exclusive cursor for (created_at, id) or (started_at, id), both descending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor {
    pub before_ms: i64,
    pub before_id: String,
}

/// Store pages allow one lookahead row above the HTTP limit of 200.
#[derive(Debug, Clone)]
pub struct Page {
    pub limit: usize,
    pub before: Option<Cursor>,
}

impl Default for Page {
    fn default() -> Self {
        Self {
            limit: 50,
            before: None,
        }
    }
}

impl Page {
    /// Check the storage page bound and cursor representation.
    pub fn validate(&self) -> Result<()> {
        if !(1..=201).contains(&self.limit)
            || self.before.as_ref().is_some_and(|c| {
                c.before_id.is_empty() || DateTime::from_timestamp_millis(c.before_ms).is_none()
            })
        {
            return Err(invalid("invalid page limit or boundary"));
        }
        Ok(())
    }
}

/// All populated fields must match before cursor and limit are applied.
#[derive(Debug, Clone, Default)]
pub struct JobFilter {
    pub queue: Option<String>,
    pub job_type: Option<String>,
    pub status: Option<JobStatus>,
    pub run_id: Option<String>,
    pub page: Page,
}

/// Optional lifecycle filter with an exclusive cursor.
#[derive(Debug, Clone, Default)]
pub struct RunFilter {
    pub status: Option<RunStatus>,
    pub page: Page,
}

/// Compare the observed revision and due instant, not just wall time.
#[derive(Debug, Clone)]
pub struct ScheduleClaim {
    pub schedule_id: String,
    pub trigger_source: TriggerSource,
    pub instance_id: String,
    pub lease_duration_ms: i64,
    pub expected_revision: Option<i64>,
    pub scheduled_for: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub generation: Option<i64>,
}

impl ScheduleClaim {
    /// Construct a manual dispatch that never advances the automatic cursor.
    pub fn manual(schedule_id: impl Into<String>, instance_id: impl Into<String>) -> Self {
        Self {
            schedule_id: schedule_id.into(),
            trigger_source: TriggerSource::Manual,
            instance_id: instance_id.into(),
            lease_duration_ms: 30_000,
            expected_revision: None,
            scheduled_for: None,
            next_run_at: None,
            generation: None,
        }
    }

    /// For Leader schedules also set generation from the current guard.
    pub fn automatic(
        observed: &ScheduleState,
        instance_id: impl Into<String>,
        next_run_at: DateTime<Utc>,
    ) -> Self {
        Self {
            trigger_source: TriggerSource::Schedule,
            expected_revision: Some(observed.revision),
            scheduled_for: observed.next_run_at,
            next_run_at: Some(next_run_at),
            ..Self::manual(&observed.def.id, instance_id)
        }
    }
}

/// A ScheduleRun has a unique execution identity and cannot be reclaimed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleLease {
    pub schedule_id: String,
    pub run_id: String,
    pub instance_id: String,
}

impl ScheduleRun {
    /// Capture the owner proof before handing control to user code.
    pub fn lease(&self) -> ScheduleLease {
        ScheduleLease {
            schedule_id: self.schedule_id.clone(),
            run_id: self.id.clone(),
            instance_id: self.instance_id.clone(),
        }
    }
}

/// Immutable proof to renew, release or validate in a dispatch transaction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaderGuard {
    pub lock_name: String,
    pub holder_id: String,
    #[serde(with = "crate::types::ordinal")]
    pub generation: i64,
    #[serde(serialize_with = "crate::types::timestamp")]
    pub expires_at: DateTime<Utc>,
}

pub(crate) fn validate_nonempty(s: &str, name: &str) -> Result<()> {
    if s.trim().is_empty() || s.chars().any(char::is_control) {
        return Err(invalid(name));
    }
    Ok(())
}

fn validate_string_list(values: &[String], max: usize, name: &str) -> Result<()> {
    if values.len() > max
        || values
            .iter()
            .any(|v| v.trim().is_empty() || v.chars().any(char::is_control))
    {
        return Err(invalid(name));
    }
    Ok(())
}

/// Register or update durable worker presence and advertised capabilities.
#[derive(Debug, Clone)]
pub struct WorkerUpsertRequest {
    pub worker_id: String,
    pub service_name: String,
    pub queues: Vec<String>,
    pub job_types: Vec<String>,
    pub concurrency: u32,
    pub metadata_json: Option<Value>,
    pub status: WorkerStatus,
    pub ttl_ms: i64,
}

impl WorkerUpsertRequest {
    /// Construct an online worker registration with default service `"default"` and 30s TTL.
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            service_name: "default".into(),
            queues: Vec::new(),
            job_types: Vec::new(),
            concurrency: 1,
            metadata_json: None,
            status: WorkerStatus::Online,
            ttl_ms: 30_000,
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_nonempty(&self.worker_id, "invalid worker_id")?;
        validate_nonempty(&self.service_name, "invalid service_name")?;
        validate_string_list(&self.queues, 64, "invalid worker queues")?;
        validate_string_list(&self.job_types, 1024, "invalid worker job_types")?;
        if !(1..=4096).contains(&self.concurrency) || self.ttl_ms <= 0 {
            return Err(invalid("invalid worker concurrency or ttl_ms"));
        }
        Ok(())
    }
}

/// Refresh an existing worker registration's TTL and optional capability fields.
#[derive(Debug, Clone)]
pub struct WorkerHeartbeatRequest {
    pub worker_id: String,
    pub status: Option<WorkerStatus>,
    pub ttl_ms: i64,
    pub queues: Option<Vec<String>>,
    pub job_types: Option<Vec<String>>,
    pub concurrency: Option<u32>,
    /// `None` preserves metadata; `Some(None)` or `Some(Some(Value::Null))`
    /// clears it. Other values replace the previous metadata.
    pub metadata_json: Option<Option<Value>>,
}

impl WorkerHeartbeatRequest {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            status: None,
            ttl_ms: 30_000,
            queues: None,
            job_types: None,
            concurrency: None,
            metadata_json: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_nonempty(&self.worker_id, "invalid worker_id")?;
        if self.ttl_ms <= 0 {
            return Err(invalid("ttl_ms must be positive"));
        }
        if let Some(queues) = &self.queues {
            validate_string_list(queues, 64, "invalid worker queues")?;
        }
        if let Some(job_types) = &self.job_types {
            validate_string_list(job_types, 1024, "invalid worker job_types")?;
        }
        if let Some(conc) = self.concurrency
            && !(1..=4096).contains(&conc)
        {
            return Err(invalid("invalid worker concurrency"));
        }
        Ok(())
    }
}

/// Exact conjunctive filters for listing workers (`GET /api/v1/workers`).
#[derive(Debug, Clone, Default)]
pub struct WorkerFilter {
    pub status: Option<WorkerStatus>,
    pub queue: Option<String>,
    pub job_type: Option<String>,
}

impl WorkerFilter {
    pub fn validate(&self) -> Result<()> {
        if let Some(q) = &self.queue {
            validate_nonempty(q, "invalid queue filter")?;
        }
        if let Some(t) = &self.job_type {
            validate_nonempty(t, "invalid job_type filter")?;
        }
        Ok(())
    }
}

/// Configure a durable shared concurrency cap and/or minimum start interval.
#[derive(Debug, Clone)]
pub struct ResourceLimitRequest {
    pub resource_key: String,
    pub max_concurrency: Option<u32>,
    pub min_interval_ms: Option<u64>,
}

impl ResourceLimitRequest {
    pub fn new(resource_key: impl Into<String>) -> Self {
        Self {
            resource_key: resource_key.into(),
            max_concurrency: None,
            min_interval_ms: None,
        }
    }

    pub fn max_concurrency(mut self, max: u32) -> Self {
        self.max_concurrency = Some(max);
        self
    }

    pub fn min_interval_ms(mut self, ms: u64) -> Self {
        self.min_interval_ms = Some(ms);
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_nonempty(&self.resource_key, "invalid resource_key")?;
        if self.max_concurrency.is_none() && self.min_interval_ms.is_none() {
            return Err(invalid(
                "at least one of max_concurrency or min_interval_ms is required",
            ));
        }
        if let Some(mc) = self.max_concurrency
            && (mc == 0 || mc > i32::MAX as u32)
        {
            return Err(invalid("max_concurrency must be between 1 and 2147483647"));
        }
        if let Some(mi) = self.min_interval_ms
            && mi > 99_999_999_999_999
        {
            return Err(invalid("min_interval_ms out of range"));
        }
        Ok(())
    }
}
