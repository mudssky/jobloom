use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{JobLoomError, Result};

/// Always include milliseconds, even on an exact second.
pub(crate) fn timestamp<S: serde::Serializer>(
    at: &DateTime<Utc>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

pub(crate) fn optional_time<S: serde::Serializer>(
    at: &Option<DateTime<Utc>>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match at {
        Some(at) => timestamp(at, serializer),
        None => serializer.serialize_none(),
    }
}

/// Keep integer ownership identities exact in JavaScript and Redis Lua.
pub(crate) mod ordinal {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        let text = String::deserialize(deserializer)?;
        let value = text.parse::<i64>().map_err(D::Error::custom)?;
        if value < 0 || value.to_string() != text {
            return Err(D::Error::custom("expected a nonnegative decimal string"));
        }
        Ok(value)
    }
}

/// Higher integer value means higher scheduling priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Priority(pub i32);

impl Priority {
    pub const LOW: Self = Self(-10);
    pub const NORMAL: Self = Self(0);
    pub const HIGH: Self = Self(10);
    pub const URGENT: Self = Self(100);
}

impl Default for Priority {
    fn default() -> Self {
        Self::NORMAL
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Pending,
    Running,
    RetryWait,
    Completed,
    Dead,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    Running,
    Completed,
    Retry,
    Failed,
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Pending,
    Running,
    Completed,
    Failed,
    PartialFailed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerStatus {
    Online,
    Draining,
    Offline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunControlStatus {
    Active,
    Paused,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RerunKind {
    Failed,
    Clone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleMode {
    Cas,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerSource {
    Schedule,
    Manual,
    Event,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleRunStatus {
    Running,
    Completed,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackendMode {
    Memory,
    Sqlite,
    Postgres,
    Redis,
    RedisMemoryFallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeadershipState {
    Single,
    Leader,
    Standby,
    Unavailable,
}

/// Fallback policy for external backends (e.g. Redis).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FallbackPolicy {
    /// Default: surface `BackendUnavailable` rather than silently degrading.
    #[default]
    FailClosed,
    /// Opt-in: degrade to local in-memory queue and report `degraded: true` in health.
    FallbackMemory,
}

/// Host database namespace isolation (`spec/v1/README.md` §2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DatabaseNamingConfig {
    /// Optional PostgreSQL schema name (ignored on SQLite).
    pub schema: Option<String>,
    /// Table prefix (default `"jobloom_"`).
    pub table_prefix: String,
}

impl Default for DatabaseNamingConfig {
    fn default() -> Self {
        Self {
            schema: None,
            table_prefix: "jobloom_".to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackoffMode {
    Fixed,
    Exponential,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff_mode: BackoffMode,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
    pub jitter_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            backoff_mode: BackoffMode::Exponential,
            base_delay_ms: 1_000,
            max_delay_ms: 60_000,
            jitter_ms: 250,
        }
    }
}

impl RetryPolicy {
    /// Only delays representable by a v1 store are accepted.
    pub fn validate(&self) -> Result<()> {
        if !(1..=i32::MAX as u32).contains(&self.max_attempts)
            || [self.base_delay_ms, self.max_delay_ms, self.jitter_ms]
                .into_iter()
                .any(|ms| ms > 99_999_999_999_999)
        {
            return Err(JobLoomError::InvalidArgument("invalid retry policy".into()));
        }
        Ok(())
    }

    /// Bounded backoff with independent jitter. Explicit RetryAfter bypasses this method.
    pub fn compute_delay_ms(&self, attempt_no: u32) -> u64 {
        let multiplier = match self.backoff_mode {
            BackoffMode::Fixed => 1,
            BackoffMode::Exponential => 1_u64
                .checked_shl(attempt_no.saturating_sub(1))
                .unwrap_or(u64::MAX),
        };
        self.base_delay_ms
            .saturating_mul(multiplier)
            .saturating_add(fastrand::u64(0..=self.jitter_ms))
            .min(self.max_delay_ms)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateLimitPolicy {
    pub resource: String,
    pub max_concurrency: Option<usize>,
    pub min_start_interval_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CachePolicy {
    pub enabled: bool,
    pub ttl_seconds: Option<u64>,
}

/// Outcome returned by a job handler.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ExecutionResult {
    Completed {
        result_json: Option<Value>,
    },
    Retry {
        error_code: Option<String>,
        error_message: String,
        /// Explicit delay (e.g. HTTP 429 Retry-After) takes precedence over policy backoff.
        retry_after_ms: Option<u64>,
    },
    Failed {
        error_code: Option<String>,
        error_message: String,
    },
}

/// Validate a low-cardinality custom error code (`^[a-z][a-z0-9_.-]{0,63}$`).
pub(crate) fn validate_error_code(code: &str) -> Result<()> {
    let bytes = code.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !bytes[0].is_ascii_lowercase()
        || !bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
    {
        return Err(JobLoomError::InvalidArgument(
            "invalid custom error code".into(),
        ));
    }
    Ok(())
}

/// Validate an observable attempt phase label (nonempty safe label <= 64 chars).
pub(crate) fn validate_phase(phase: &str) -> Result<()> {
    if phase.is_empty()
        || phase.trim() != phase
        || phase.chars().count() > 64
        || phase.chars().any(char::is_control)
    {
        return Err(JobLoomError::InvalidArgument("invalid phase label".into()));
    }
    Ok(())
}

impl From<ExecutionResult> for crate::Result<ExecutionResult> {
    fn from(value: ExecutionResult) -> Self {
        Ok(value)
    }
}

impl ExecutionResult {
    /// Acknowledge the job with an optional JSON result.
    pub fn completed(result_json: Option<Value>) -> Self {
        Self::Completed { result_json }
    }

    /// Request a retry, with an optional explicit delay overriding policy.
    pub fn retry(error_message: impl Into<String>, retry_after_ms: Option<u64>) -> Self {
        Self::Retry {
            error_code: None,
            error_message: error_message.into(),
            retry_after_ms,
        }
    }

    /// Fail permanently, even when a retry budget remains.
    pub fn failed(error_message: impl Into<String>) -> Self {
        Self::Failed {
            error_code: None,
            error_message: error_message.into(),
        }
    }

    /// Fail permanently with a validated low-cardinality machine error code.
    pub fn permanent_with_code(
        code: impl Into<String>,
        error_message: impl Into<String>,
    ) -> Result<Self> {
        let code = code.into();
        validate_error_code(&code)?;
        Ok(Self::Failed {
            error_code: Some(code),
            error_message: error_message.into(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    /// Last sealed terminal generation, zero on Runs without a policy.
    #[serde(default, with = "ordinal")]
    pub terminal_generation: i64,
    pub id: String,
    pub task_type: String,
    pub queue: String,
    pub status: RunStatus,
    pub control_status: RunControlStatus,
    pub parent_run_id: Option<String>,
    pub rerun_kind: Option<RerunKind>,
    pub rerun_reason: Option<String>,
    pub run_concurrency: usize,
    pub running_items: u64,
    pub total_items: u64,
    pub completed_items: u64,
    pub failed_items: u64,
    pub cancelled_items: u64,
    pub metadata_json: Option<Value>,
    #[serde(serialize_with = "timestamp")]
    pub created_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_time")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_time")]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "timestamp")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub run_id: Option<String>,
    pub queue: String,
    pub job_type: String,
    pub item_key: Option<String>,
    pub dedup_key: Option<String>,
    pub concurrency_key: Option<String>,
    pub submission_id: Option<String>,
    pub cache_key: Option<String>,
    pub trace_parent: Option<String>,
    pub priority: Priority,
    pub status: JobStatus,
    pub payload_json: Value,
    pub result_json: Option<Value>,
    pub phase: Option<String>,
    pub attempts: u32,
    pub max_attempts: u32,
    #[serde(with = "ordinal")]
    pub fencing_token: i64,
    pub active_attempt_id: Option<String>,
    pub locked_by: Option<String>,
    #[serde(serialize_with = "optional_time")]
    pub locked_until: Option<DateTime<Utc>>,
    #[serde(serialize_with = "timestamp")]
    pub run_at: DateTime<Utc>,
    /// Hard per-Attempt limit, never reset by a heartbeat.
    pub execution_timeout_ms: Option<i64>,
    /// Absolute bound on eligibility to start an Attempt.
    #[serde(serialize_with = "optional_time")]
    pub expires_at: Option<DateTime<Utc>>,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    #[serde(serialize_with = "timestamp")]
    pub created_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_time")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_time")]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "timestamp")]
    pub updated_at: DateTime<Utc>,
}

impl Job {
    /// Deserialize the input without giving the handler access to mutable store state.
    pub fn payload<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(T::deserialize(&self.payload_json)?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attempt {
    /// Immutable cutoff, even when an owner keeps renewing the lease.
    #[serde(serialize_with = "optional_time")]
    pub execution_deadline: Option<DateTime<Utc>>,
    pub id: String,
    pub job_id: String,
    #[serde(with = "ordinal")]
    pub attempt_no: i64,
    #[serde(with = "ordinal")]
    pub fencing_token: i64,
    pub worker_id: String,
    pub status: AttemptStatus,
    pub phase: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub result_json: Option<Value>,
    #[serde(serialize_with = "timestamp")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_time")]
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleDef {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub cron_expr: Option<String>,
    pub interval_seconds: Option<u64>,
    #[serde(deserialize_with = "crate::timezone::stored")]
    pub timezone: String,
    pub mode: ScheduleMode,
    pub allow_concurrent: bool,
}

impl ScheduleDef {
    /// Normalize before persistence and before presenting the definition
    /// to application policy. Never reinterpret an invalid name as UTC.
    pub(crate) fn normalized(mut self) -> Result<Self> {
        crate::timezone::normalize(&mut self.timezone)?;
        self.description = crate::backend::optional(self.description);
        self.validate()?;
        Ok(self)
    }

    /// For inventory and explicit repairs retain the actual unknown
    /// spelling for policy. Only successful normalization permits a fire.
    pub(crate) fn project_timezone(&mut self) {
        let _ = crate::timezone::normalize(&mut self.timezone);
    }

    pub(crate) fn normalize_stored(&mut self) -> Result<()> {
        crate::timezone::normalize(&mut self.timezone)
            .map_err(|_| JobLoomError::InvalidStateTransition("unsupported stored timezone".into()))
    }

    /// Validate both the portable grammar and the IANA time zone.
    pub fn validate(&self) -> Result<()> {
        let valid = match (&self.cron_expr, self.interval_seconds) {
            (None, Some(secs)) => (1..=i32::MAX as u64).contains(&secs),
            (Some(expr), None) => {
                matches!(expr.split_whitespace().count(), 5 | 6)
                    && expr
                        .bytes()
                        .all(|c| c.is_ascii_digit() || b"* /,-".contains(&c))
            }
            _ => false,
        };
        if !valid
            || self.id.trim().is_empty()
            || self.name.trim().is_empty()
            || self.timezone.is_empty()
            || matches!(self.id.as_str(), "." | "..")
            || self.id.contains(['/', '\\'])
            || self.id.chars().any(char::is_control)
        {
            return Err(JobLoomError::InvalidArgument(
                "invalid schedule definition".into(),
            ));
        }
        self.validate_calendar()
    }

    fn new(id: String, interval_seconds: Option<u64>, cron_expr: Option<String>) -> Self {
        Self {
            name: id.clone(),
            id,
            description: None,
            cron_expr,
            interval_seconds,
            timezone: "UTC".to_string(),
            mode: ScheduleMode::Cas,
            allow_concurrent: false,
        }
    }

    /// UTC fixed-rate interval from the scheduled instant.
    pub fn every(id: impl Into<String>, interval_seconds: u64) -> Self {
        Self::new(id.into(), Some(interval_seconds), None)
    }

    /// Common five- or six-field cron expression in UTC by default.
    pub fn cron(id: impl Into<String>, cron_expr: impl Into<String>) -> Self {
        Self::new(id.into(), None, Some(cron_expr.into()))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleState {
    #[serde(flatten)]
    pub def: ScheduleDef,
    pub revision: i64,
    pub enabled: bool,
    pub paused: bool,
    pub running_run_id: Option<String>,
    #[serde(serialize_with = "optional_time")]
    pub next_run_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_time")]
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_status: Option<ScheduleRunStatus>,
    pub last_duration_ms: Option<i64>,
    pub last_summary: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_failures: u32,
    #[serde(serialize_with = "timestamp")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRun {
    pub id: String,
    pub schedule_id: String,
    #[serde(serialize_with = "optional_time")]
    pub scheduled_for: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_time")]
    pub locked_until: Option<DateTime<Utc>>,
    pub trigger_source: TriggerSource,
    pub instance_id: String,
    pub status: ScheduleRunStatus,
    pub summary: Option<String>,
    pub error_message: Option<String>,
    #[serde(serialize_with = "timestamp")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_time")]
    pub finished_at: Option<DateTime<Utc>>,
    pub duration_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthSnapshot {
    pub service_name: String,
    pub instance_id: String,
    pub backend_mode: BackendMode,
    pub degraded: bool,
    pub degraded_reason: Option<String>,
    pub leadership: LeadershipState,
    pub spec_version: String,
    #[serde(serialize_with = "timestamp")]
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueStats {
    pub queue: String,
    pub pending: u64,
    pub running: u64,
    pub retry_wait: u64,
    pub completed: u64,
    pub dead: u64,
    pub cancelled: u64,
}

/// Durable worker presence and capability record (revision 0002).
/// Never serialize this directly through public Ops HTTP endpoints; use [WorkerView].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Worker {
    pub worker_id: String,
    pub service_name: String,
    pub queues: Vec<String>,
    pub job_types: Vec<String>,
    pub concurrency: u32,
    pub metadata_json: Option<Value>,
    pub status: WorkerStatus,
    #[serde(serialize_with = "timestamp")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "timestamp")]
    pub last_heartbeat_at: DateTime<Utc>,
    #[serde(serialize_with = "timestamp")]
    pub expires_at: DateTime<Utc>,
    #[serde(serialize_with = "timestamp")]
    pub updated_at: DateTime<Utc>,
}

/// Public sanitized projection of a registered worker without raw `metadata_json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerView {
    pub worker_id: String,
    pub service_name: String,
    pub queues: Vec<String>,
    pub job_types: Vec<String>,
    pub concurrency: u32,
    pub status: WorkerStatus,
    #[serde(serialize_with = "timestamp")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "timestamp")]
    pub last_heartbeat_at: DateTime<Utc>,
    #[serde(serialize_with = "timestamp")]
    pub expires_at: DateTime<Utc>,
}

impl From<&Worker> for WorkerView {
    fn from(w: &Worker) -> Self {
        Self {
            worker_id: w.worker_id.clone(),
            service_name: w.service_name.clone(),
            queues: w.queues.clone(),
            job_types: w.job_types.clone(),
            concurrency: w.concurrency,
            status: w.status,
            started_at: w.started_at,
            last_heartbeat_at: w.last_heartbeat_at,
            expires_at: w.expires_at,
        }
    }
}

/// Complete worker inventory response matching `GET /api/v1/workers`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerList {
    pub workers: Vec<WorkerView>,
}

/// Shared cross-worker concurrency and minimum-interval limit (revision 0002).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceLimit {
    pub resource_key: String,
    pub max_concurrency: Option<u32>,
    pub min_interval_ms: Option<u64>,
    #[serde(serialize_with = "optional_time")]
    pub next_allowed_at: Option<DateTime<Utc>>,
    /// Explicit backpressure, independent of ordinary pacing.
    #[serde(serialize_with = "optional_time")]
    pub cooldown_until: Option<DateTime<Utc>>,
    #[serde(serialize_with = "timestamp")]
    pub updated_at: DateTime<Utc>,
}

impl JobStatus {
    /// Membership of the pending/retry claim index.
    pub fn waiting(self) -> bool {
        matches!(self, Self::Pending | Self::RetryWait)
    }

    /// Membership of the active dedup key index.
    pub fn active(self) -> bool {
        self.waiting() || self == Self::Running
    }
}

impl RunStatus {
    /// Terminal runs cannot be paused, resumed, or cancelled again.
    pub fn terminal(self) -> bool {
        !matches!(self, Self::Pending | Self::Running)
    }
}

impl Run {
    /// Move exactly one member under the parent lock. Waiting jobs are the
    /// residual count, so retry/cancel cannot spend a slot twice.
    pub(crate) fn record_transition(&mut self, old: JobStatus, new: JobStatus, now: DateTime<Utc>) {
        for (status, counter) in [
            (JobStatus::Running, &mut self.running_items),
            (JobStatus::Completed, &mut self.completed_items),
            (JobStatus::Dead, &mut self.failed_items),
            (JobStatus::Cancelled, &mut self.cancelled_items),
        ] {
            if old == status {
                *counter -= 1;
            }
            if new == status {
                *counter += 1;
            }
        }
        if new == JobStatus::Running {
            self.started_at.get_or_insert(now);
        }
        self.updated_at = now;
        let terminal = self.completed_items + self.failed_items + self.cancelled_items;
        // Whole-Run cancellation applies member changes under a single
        // lock. Publish its terminal edge only after the very last member.
        self.status =
            if self.control_status == RunControlStatus::Cancelled && terminal == self.total_items {
                RunStatus::Cancelled
            } else if terminal < self.total_items {
                if self.started_at.is_some() {
                    RunStatus::Running
                } else {
                    RunStatus::Pending
                }
            } else if self.completed_items == self.total_items {
                RunStatus::Completed
            } else if self.completed_items == 0 {
                RunStatus::Failed
            } else {
                RunStatus::PartialFailed
            };
        if self.status.terminal() {
            self.finished_at.get_or_insert(now);
        } else {
            self.finished_at = None;
        }
    }
}
