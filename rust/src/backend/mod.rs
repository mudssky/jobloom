pub mod memory;
pub mod stubs;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Result;
use crate::types::{
    Attempt, BackendMode, Job, JobStatus, Priority, QueueStats, Run, ScheduleDef, ScheduleRun,
    ScheduleRunStatus, ScheduleState, TriggerSource,
};

#[derive(Debug, Clone)]
pub struct EnqueueRequest {
    pub queue: String,
    pub job_type: String,
    pub payload_json: Value,
    pub run_id: Option<String>,
    pub item_key: Option<String>,
    pub dedup_key: Option<String>,
    pub priority: Priority,
    pub max_attempts: u32,
    pub run_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueOutcome {
    pub job: Job,
    pub deduplicated: bool,
    pub priority_bumped: bool,
}

#[derive(Debug, Clone)]
pub struct SubmitRunItem {
    pub item_key: Option<String>,
    pub dedup_key: Option<String>,
    pub payload_json: Value,
    pub priority: Option<Priority>,
}

#[derive(Debug, Clone)]
pub struct SubmitRunRequest {
    pub task_type: String,
    pub queue: String,
    pub run_concurrency: usize,
    pub max_attempts: u32,
    pub items: Vec<SubmitRunItem>,
    pub metadata_json: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct ClaimRequest {
    pub queue: String,
    pub worker_id: String,
    pub limit: usize,
    pub lease_duration_ms: i64,
    pub now: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub job: Job,
    pub attempt: Attempt,
}

#[derive(Debug, Clone)]
pub struct JobFilter {
    pub queue: Option<String>,
    pub status: Option<JobStatus>,
    pub run_id: Option<String>,
    pub limit: usize,
}

impl Default for JobFilter {
    fn default() -> Self {
        Self {
            queue: None,
            status: None,
            run_id: None,
            limit: 50,
        }
    }
}

/// Unified pluggable persistence & dispatch backend (`Memory`, `SQLite`, `PostgreSQL`, `Redis`).
#[async_trait]
pub trait Backend: Send + Sync {
    fn mode(&self) -> BackendMode;

    fn degraded_reason(&self) -> Option<String> {
        None
    }

    // --- Jobs & Queue ---
    async fn enqueue(&self, req: EnqueueRequest) -> Result<EnqueueOutcome>;
    async fn claim(&self, req: ClaimRequest) -> Result<Vec<ClaimedJob>>;
    async fn heartbeat(
        &self,
        job_id: &str,
        attempt_id: &str,
        fencing_token: i64,
        lease_duration_ms: i64,
        phase: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<()>;
    async fn complete(
        &self,
        job_id: &str,
        attempt_id: &str,
        fencing_token: i64,
        result_json: Option<Value>,
        now: DateTime<Utc>,
    ) -> Result<Job>;
    async fn fail_or_retry(
        &self,
        job_id: &str,
        attempt_id: &str,
        fencing_token: i64,
        error_code: Option<String>,
        error_message: String,
        retry_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Job>;
    async fn rescue_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<String>>;
    async fn retry_dead_job(&self, job_id: &str, now: DateTime<Utc>) -> Result<Job>;
    async fn cancel_job(&self, job_id: &str, now: DateTime<Utc>) -> Result<Job>;
    async fn get_job(&self, job_id: &str) -> Result<Job>;
    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>>;
    async fn list_attempts(&self, job_id: &str) -> Result<Vec<Attempt>>;
    async fn queue_stats(&self) -> Result<Vec<QueueStats>>;

    // --- Batch Runs ---
    async fn submit_run(&self, req: SubmitRunRequest, now: DateTime<Utc>) -> Result<Run>;
    async fn get_run(&self, run_id: &str) -> Result<Run>;
    async fn list_runs(&self, limit: usize) -> Result<Vec<Run>>;
    async fn pause_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<Run>;
    async fn resume_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<Run>;
    async fn cancel_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<Run>;
    async fn rerun_failed(
        &self,
        source_run_id: &str,
        reason: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Run>;
    async fn clone_run(
        &self,
        source_run_id: &str,
        reason: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Run>;

    // --- Schedules ---
    async fn upsert_schedule(
        &self,
        def: ScheduleDef,
        initial_next_run_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleState>;
    async fn list_schedules(&self) -> Result<Vec<ScheduleState>>;
    async fn pause_schedule(&self, schedule_id: &str, now: DateTime<Utc>) -> Result<ScheduleState>;
    async fn resume_schedule(&self, schedule_id: &str, now: DateTime<Utc>) -> Result<ScheduleState>;
    async fn claim_schedule_run(
        &self,
        schedule_id: &str,
        trigger: TriggerSource,
        instance_id: &str,
        next_run_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRun>;
    async fn finish_schedule_run(
        &self,
        schedule_id: &str,
        schedule_run_id: &str,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error_message: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRun>;
    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        limit: usize,
    ) -> Result<Vec<ScheduleRun>>;

    // --- Optional Cache ---
    async fn cache_get(&self, key: &str, now: DateTime<Utc>) -> Result<Option<Value>>;
    async fn cache_set(
        &self,
        key: &str,
        value: Value,
        expires_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<()>;
}

/// Optional distributed leader lock interface for `ScheduleMode::Leader` tasks.
#[async_trait]
pub trait LeaderLock: Send + Sync {
    async fn try_acquire(&self, lock_name: &str, holder_id: &str, ttl_ms: i64) -> Result<bool>;
    async fn renew(&self, lock_name: &str, holder_id: &str, ttl_ms: i64) -> Result<bool>;
    async fn release(&self, lock_name: &str, holder_id: &str) -> Result<()>;
}
