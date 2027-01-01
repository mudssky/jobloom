//! Object-safe storage capabilities. Splitting traits must never split the
//! atomic Job + Attempt + Run transition owned by the underlying store.
#[cfg(test)]
mod calendar_tests;
pub mod config;
#[cfg(test)]
mod fencing_tests;
#[cfg(test)]
mod finish_tests;
mod governance;
pub use governance::*;
pub mod memory;
mod names;
#[cfg(feature = "redis")]
pub mod redis;
mod requests;
mod retention;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub mod sql;
mod transition;
mod workers;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::error::Result;
use crate::types::{
    Attempt, BackendMode, Job, QueueStats, ResourceLimit, Run, ScheduleDef, ScheduleRun,
    ScheduleRunStatus, ScheduleState, Worker,
};
pub use names::DatabaseNames;
pub use requests::*;
pub use retention::{CleanupReport, RetentionPolicy, RetentionStore};

/// Read-only queries never require a handler registry or write permission.
/// Pages are newest first, with a bytewise descending ID tiebreaker.
#[async_trait]
pub trait OpsReader: Send + Sync {
    /// Read a bounded timeline, including a distinct missing-Job state.
    /// A reader without this capability reports an absent route instead.
    async fn list_job_steps(&self, _job_id: &str) -> Result<crate::JobSteps> {
        Err(crate::JobLoomError::NotFound("step timeline".into()))
    }
    /// Optional definition and delivery reads, never a control capability.
    fn dispatch_reader(&self) -> Option<&dyn crate::DispatchReader> {
        None
    }
    /// Terminal summaries; implementing stores also seal on configured Run settlement.
    fn run_finish_store(&self) -> Option<&dyn crate::RunFinishStore> {
        None
    }
    /// Fetch a complete domain record. Never expose it as an Ops DTO.
    async fn get_job(&self, job_id: &str) -> Result<Job>;
    /// Apply all Job filters before the cursor and limit.
    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>>;
    /// Return the retained attempts, or not_found for an unknown parent.
    async fn list_attempts(&self, job_id: &str, page: Page) -> Result<Vec<Attempt>>;
    /// Count retained Job states per queue, in ascending queue order.
    async fn queue_stats(&self) -> Result<Vec<QueueStats>>;
    /// Look up a Run with its current counters.
    async fn get_run(&self, run_id: &str) -> Result<Run>;
    /// Read Runs by lifecycle state, newest first.
    async fn list_runs(&self, filter: RunFilter) -> Result<Vec<Run>>;
    /// Read a definition and its mutable execution cursor.
    async fn get_schedule(&self, schedule_id: &str) -> Result<ScheduleState>;
    /// List the registered inventory in ascending schedule ID order.
    async fn list_schedules(&self) -> Result<Vec<ScheduleState>>;
    /// Read a schedule’s retained execution history.
    async fn list_schedule_runs(&self, schedule_id: &str, page: Page) -> Result<Vec<ScheduleRun>>;
    /// List registered workers in ascending worker_id order, projecting expired rows as offline.
    async fn list_workers(&self, filter: WorkerFilter) -> Result<Vec<Worker>>;
    /// Active pause scopes, newest first. Custom readers need not support governance.
    async fn list_queue_pauses(&self, _filter: QueuePauseFilter) -> Result<Vec<QueuePause>> {
        Err(governance::unsupported())
    }
    /// Standalone dead Jobs by finish time and ID; never expose raw Jobs over HTTP.
    async fn preview_dead_jobs(&self, _filter: DeadJobFilter) -> Result<Vec<Job>> {
        Err(governance::unsupported())
    }
    /// List dynamic config entries ordered by (namespace, scope_type, scope_id) ascending.
    async fn list_configs(&self, _filter: crate::ConfigFilter) -> Result<Vec<crate::ConfigEntry>> {
        Err(crate::JobLoomError::BackendUnavailable(
            "dynamic config not supported".into(),
        ))
    }
    /// List registered custom config schemas ordered by namespace ascending.
    async fn list_config_schemas(&self) -> Result<Vec<crate::ConfigSchema>> {
        Err(crate::JobLoomError::BackendUnavailable(
            "dynamic config not supported".into(),
        ))
    }
}

/// Durable worker registration and heartbeat lifecycle (revision 0002).
#[async_trait]
pub trait WorkerStore: Send + Sync {
    /// Register or update a worker, preserving `started_at` on updates.
    async fn upsert_worker(&self, req: WorkerUpsertRequest) -> Result<Worker>;
    /// Refresh an existing worker's heartbeat and TTL; returns `NotFound` if missing.
    async fn heartbeat_worker(&self, req: WorkerHeartbeatRequest) -> Result<Worker>;
    /// Mark an existing worker `offline` with `expires_at = now`. Returns `false` if absent.
    async fn deregister_worker(&self, worker_id: &str) -> Result<bool>;
}

/// Durable shared resource limits enforced atomically during `claim` (revision 0002).
#[async_trait]
pub trait ResourceLimitStore: Send + Sync {
    /// Insert or update a resource limit, preserving cooldown and positive pacing.
    async fn set_resource_limit(&self, req: ResourceLimitRequest) -> Result<ResourceLimit>;
    /// Delete a resource limit by key. Returns `false` if absent.
    async fn delete_resource_limit(&self, resource_key: &str) -> Result<bool>;
    /// Fetch one resource limit if configured.
    async fn get_resource_limit(&self, resource_key: &str) -> Result<Option<ResourceLimit>>;
    /// List all configured resource limits ordered by `resource_key` ascending.
    async fn list_resource_limits(&self) -> Result<Vec<ResourceLimit>>;
}

/// Atomic Job operations. Every worker write checks ownership and expiry
/// against the authoritative clock *inside* the transition.
#[async_trait]
pub trait QueueStore: Send + Sync {
    /// Admit, deduplicate or raise priority without disturbing active ownership.
    async fn enqueue(&self, req: EnqueueRequest) -> Result<EnqueueOutcome>;
    /// Strict all-or-nothing insert. No receipt reuse or priority bumps.
    async fn enqueue_batch(&self, items: Vec<EnqueueRequest>) -> Result<Vec<Job>>;
    /// Reserve eligible jobs, Run slots and fresh Attempts atomically.
    async fn claim(&self, req: ClaimRequest) -> Result<Vec<ClaimedJob>>;
    /// Extend a live lease and optionally update the observable phase.
    async fn heartbeat(
        &self,
        lease: &JobLease,
        lease_duration_ms: i64,
        phase: Option<String>,
    ) -> Result<()>;
    /// Commit the result to the matching live Attempt and its Job.
    async fn complete(&self, lease: &JobLease, result_json: Option<Value>) -> Result<Job>;
    /// A missing retry_at indicates a permanent error, not a zero delay.
    async fn fail_or_retry(
        &self,
        lease: &JobLease,
        error_code: Option<String>,
        error_message: String,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<Job>;
    /// Mark expired Attempts lost, returning affected Job IDs.
    async fn rescue_expired_leases(&self) -> Result<Vec<String>>;
    /// Reopen a dead Job without resetting its lifetime token.
    async fn retry_dead_job(&self, job_id: &str) -> Result<Job>;
    /// Invalidate the current owner and cancel a nonterminal Job.
    async fn cancel_job(&self, job_id: &str) -> Result<Job>;
}

/// Batch membership and lifecycle commands.
#[async_trait]
pub trait RunStore: Send + Sync {
    /// Admit an entire Run or fail without publishing any members.
    async fn submit_run(&self, req: SubmitRunRequest) -> Result<Run>;
    /// Block new claims, allowing current attempts to finish.
    async fn pause_run(&self, run_id: &str) -> Result<Run>;
    /// Allow new claims on a paused Run.
    async fn resume_run(&self, run_id: &str) -> Result<Run>;
    /// Cancel a nonterminal Run and invalidate every live owner.
    async fn cancel_run(&self, run_id: &str) -> Result<Run>;
    /// Create a child from the dead members of the source Run.
    async fn rerun_failed(&self, source_run_id: &str, reason: Option<String>) -> Result<Run>;
    /// Copy all original inputs into an independent child Run.
    async fn clone_run(&self, source_run_id: &str, reason: Option<String>) -> Result<Run>;
}

/// Schedule definitions, occurrence CAS and leased executions.
#[async_trait]
pub trait ScheduleStore: Send + Sync {
    /// Keep the cursor unchanged unless the definition changes.
    async fn upsert_schedule(
        &self,
        def: ScheduleDef,
        initial_next_run_at: Option<DateTime<Utc>>,
    ) -> Result<ScheduleState>;
    /// Suppress automatic dispatch without cancelling an active execution.
    async fn pause_schedule(&self, schedule_id: &str) -> Result<ScheduleState>;
    /// Re-enable evaluation of the next scheduled occurrence.
    async fn resume_schedule(&self, schedule_id: &str) -> Result<ScheduleState>;
    /// Reserve an execution and atomically advance the automatic cursor.
    async fn claim_schedule_run(&self, req: ScheduleClaim) -> Result<ScheduleRun>;
    /// Extend only the matching, still-live execution.
    async fn heartbeat_schedule_run(
        &self,
        lease: &ScheduleLease,
        lease_duration_ms: i64,
    ) -> Result<()>;
    /// Apply an execution’s terminal result and statistics exactly once.
    async fn finish_schedule_run(
        &self,
        lease: &ScheduleLease,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error_message: Option<String>,
    ) -> Result<ScheduleRun>;
    /// Fail expired executions and release their own reentry guards.
    async fn rescue_schedule_leases(&self) -> Result<Vec<String>>;
}

/// Optional, explicit-key result cache. An expired entry behaves as absent.
#[async_trait]
pub trait CacheStore: Send + Sync {
    /// Look up a retained value by explicit cache identity.
    async fn cache_get(&self, key: &str) -> Result<Option<Value>>;
    /// Store until expiry, or indefinitely when expiry is absent.
    async fn cache_set(
        &self,
        key: &str,
        value: Value,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<()>;
}

/// Optional leader authority. A failed renewal invalidates dispatch
/// permission immediately, not just on the next scheduler tick.
#[async_trait]
pub trait LeaderLock: Send + Sync {
    /// None indicates contention; transport errors must not masquerade as contention.
    async fn try_acquire(
        &self,
        lock_name: &str,
        holder_id: &str,
        ttl_ms: i64,
    ) -> Result<Option<LeaderGuard>>;
    /// Return the renewed guard, or None when no longer the owner.
    async fn renew(&self, guard: &LeaderGuard, ttl_ms: i64) -> Result<Option<LeaderGuard>>;
    /// Release only the matching term; false if already lost.
    async fn release(&self, guard: &LeaderGuard) -> Result<bool>;
}

/// Optional dynamic configuration store (revision 0003).
#[async_trait]
pub trait ConfigStore: Send + Sync {
    async fn upsert_config(&self, req: crate::UpsertConfigRequest) -> Result<crate::ConfigEntry>;
    async fn delete_config(
        &self,
        scope_type: crate::ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<bool>;
    async fn get_config(
        &self,
        scope_type: crate::ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<Option<crate::ConfigEntry>>;
    async fn upsert_config_schema(
        &self,
        namespace: &str,
        schema: Value,
        description: Option<String>,
    ) -> Result<crate::ConfigSchema>;
    async fn get_config_schema(&self, namespace: &str) -> Result<Option<crate::ConfigSchema>>;
}

/// Pluggable storage facade for the worker and control plane.
#[async_trait]
pub trait Backend:
    QueueStore + RunStore + ScheduleStore + OpsReader + WorkerStore + ResourceLimitStore + ConfigStore
{
    /// Current local operating mode, including fallback/drain.
    fn mode(&self) -> BackendMode;

    /// Whether the original schedule authority may be contacted. Health can
    /// remain degraded after Redis recovers while local jobs are draining.
    /// This is only a routing hint; CAS and leadership are checked in storage.
    fn schedule_available(&self) -> bool {
        self.mode() != BackendMode::RedisMemoryFallback
    }

    /// Authoritative time for planning. Implementations must sample it
    /// again after obtaining their write lock, never trust a client timestamp.
    async fn now(&self) -> Result<DateTime<Utc>>;

    /// Compute a retry deadline against the authority that issued this claim.
    async fn job_now(&self, _lease: &JobLease) -> Result<DateTime<Utc>> {
        self.now().await
    }

    /// Fallback jobs must not read or populate the shared cache on recovery.
    fn job_cache(&self, _lease: &JobLease) -> Option<&dyn CacheStore> {
        self.cache_store()
    }

    /// Whether this handle listens for PostgreSQL notifications. Poll-only
    /// backends need not implement this hint.
    fn listen_notify_enabled(&self) -> bool {
        false
    }

    /// Notification is a latency optimization only. Implementations with
    /// LISTEN must also wake on a bounded timeout if the listener disconnects.
    async fn wait_for_work(&self, _queue: &str, timeout: std::time::Duration) {
        tokio::time::sleep(timeout).await;
    }

    /// Optional cancellation hint. Resolve only after verifying revocation in
    /// storage; a lost notification never replaces independent heartbeats.
    async fn wait_for_revocation(&self, _lease: &JobLease) {
        std::future::pending().await
    }

    /// Public, sanitized diagnostic for a degraded backend.
    fn degraded_reason(&self) -> Option<String> {
        None
    }
    /// Optional owner-only step operations. Ordinary execution never consults this.
    fn step_store(&self) -> Option<&dyn crate::StepStore> {
        None
    }
    /// Optional result cache, not required by read-only consumers.
    fn cache_store(&self) -> Option<&dyn CacheStore> {
        None
    }
    /// Optional private schedule reads and atomic delivery.
    fn dispatch_store(&self) -> Option<&dyn crate::DispatchStore> {
        None
    }
    /// Optional atomic governance capability. Readers never require it.
    fn governance_store(&self) -> Option<&dyn GovernanceStore> {
        None
    }
    /// Explicit bounded maintenance. A reader or custom store need not offer it.
    fn retention_store(&self) -> Option<&dyn RetentionStore> {
        None
    }
    /// Optional authority for leader-only schedules.
    fn leader_lock(&self) -> Option<&dyn LeaderLock> {
        None
    }
}
