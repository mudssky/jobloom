use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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

impl DatabaseNamingConfig {
    /// Returns the qualified table name for a logical suffix like `"jobs"`.
    pub fn table(&self, logical: &str) -> String {
        let base = format!("{}{}", self.table_prefix, logical);
        match &self.schema {
            Some(schema) if !schema.is_empty() => format!("{schema}.{base}"),
            _ => base,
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
    /// Compute retry delay in milliseconds for a given 1-based attempt number.
    pub fn compute_delay_ms(&self, attempt_no: u32) -> u64 {
        match self.backoff_mode {
            BackoffMode::Fixed => self.base_delay_ms.min(self.max_delay_ms),
            BackoffMode::Exponential => {
                let shift = attempt_no.saturating_sub(1).min(16);
                self.base_delay_ms
                    .saturating_mul(1u64 << shift)
                    .min(self.max_delay_ms)
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitPolicy {
    pub resource: String,
    pub max_concurrency: Option<usize>,
    pub min_start_interval_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachePolicy {
    pub enabled: bool,
    pub ttl_seconds: Option<u64>,
}

impl Default for CachePolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            ttl_seconds: None,
        }
    }
}

/// Outcome returned by a job handler.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

impl ExecutionResult {
    pub fn completed(result_json: Option<Value>) -> Self {
        Self::Completed { result_json }
    }

    pub fn retry(error_message: impl Into<String>, retry_after_ms: Option<u64>) -> Self {
        Self::Retry {
            error_code: None,
            error_message: error_message.into(),
            retry_after_ms,
        }
    }

    pub fn failed(error_message: impl Into<String>) -> Self {
        Self::Failed {
            error_code: None,
            error_message: error_message.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    pub id: String,
    pub task_type: String,
    pub queue: String,
    pub status: RunStatus,
    pub control_status: RunControlStatus,
    pub parent_run_id: Option<String>,
    pub rerun_kind: Option<RerunKind>,
    pub rerun_reason: Option<String>,
    pub run_concurrency: usize,
    pub total_items: u64,
    pub completed_items: u64,
    pub failed_items: u64,
    pub cancelled_items: u64,
    pub metadata_json: Option<Value>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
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
    pub priority: Priority,
    pub status: JobStatus,
    pub payload_json: Value,
    pub result_json: Option<Value>,
    pub phase: Option<String>,
    pub attempts: u32,
    pub max_attempts: u32,
    pub fencing_token: i64,
    pub active_attempt_id: Option<String>,
    pub locked_by: Option<String>,
    pub locked_until: Option<DateTime<Utc>>,
    pub run_at: DateTime<Utc>,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attempt {
    pub id: String,
    pub job_id: String,
    pub attempt_no: u32,
    pub fencing_token: i64,
    pub worker_id: String,
    pub status: AttemptStatus,
    pub phase: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub result_json: Option<Value>,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleDef {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub cron_expr: Option<String>,
    pub interval_seconds: Option<u64>,
    pub timezone: String,
    pub mode: ScheduleMode,
    pub allow_concurrent: bool,
}

impl ScheduleDef {
    pub fn every(id: impl Into<String>, interval_seconds: u64) -> Self {
        let id = id.into();
        Self {
            name: id.clone(),
            id,
            description: None,
            cron_expr: None,
            interval_seconds: Some(interval_seconds),
            timezone: "UTC".to_string(),
            mode: ScheduleMode::Cas,
            allow_concurrent: false,
        }
    }

    pub fn cron(id: impl Into<String>, cron_expr: impl Into<String>) -> Self {
        let id = id.into();
        Self {
            name: id.clone(),
            id,
            description: None,
            cron_expr: Some(cron_expr.into()),
            interval_seconds: None,
            timezone: "UTC".to_string(),
            mode: ScheduleMode::Cas,
            allow_concurrent: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleState {
    pub def: ScheduleDef,
    pub enabled: bool,
    pub paused: bool,
    pub running_run_id: Option<String>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_status: Option<ScheduleRunStatus>,
    pub last_duration_ms: Option<i64>,
    pub last_summary: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_failures: u32,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRun {
    pub id: String,
    pub schedule_id: String,
    pub trigger_source: TriggerSource,
    pub instance_id: String,
    pub status: ScheduleRunStatus,
    pub summary: Option<String>,
    pub error_message: Option<String>,
    pub started_at: DateTime<Utc>,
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
