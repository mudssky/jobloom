//! Lightweight, framework-independent JobLoom worker and storage API.
//!
//! ```
//! # async fn example() -> jobloom::Result<()> {
//! use jobloom::{ExecutionResult, JobLoom, Priority};
//! let loom = JobLoom::memory();
//! loom.register_job("fetch", |_ctx, job| async move {
//!     ExecutionResult::completed(Some(job.payload_json))
//! })?;
//! loom.enqueue("fetch", 42)?.priority(Priority::HIGH).send().await?;
//! assert_eq!(loom.run_once("default", 1).await?, 1);
//! # Ok(()) }
//! ```

pub mod backend;
pub mod config;
pub mod dispatch;
pub use dispatch::*;
pub mod error;
pub mod monitor;
pub use monitor::Monitor;
#[cfg(feature = "webhook")]
pub use monitor::{DeliveryStatus, Webhook, WebhookOptions};
mod runtime;
mod steps;
pub use steps::{JobStep, JobSteps, StepStore};
mod timezone;
pub use timezone::canonical_timezone;
pub mod types;
pub use runtime::{
    EnqueueChunks, JobOptions, MaintenanceOptions, Observation, QueuePolicy, QueueSelector,
    QueueStrategy, RuntimeOptions, ScheduleSweep, ScheduleTick,
};
pub use tokio_util::sync::CancellationToken;
#[cfg(feature = "http-service")]
pub mod ops;
#[cfg(feature = "webui")]
pub mod webui;
#[cfg(feature = "webui")]
pub use webui::WebUiService;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

pub use crate::backend::config::{PostgresConfig, RedisConfig, SqliteConfig};
pub use crate::backend::memory::MemoryBackend;
#[cfg(feature = "redis")]
pub use crate::backend::redis::{RedisBackend, RedisUpgrade};
#[cfg(feature = "sqlite")]
pub use crate::backend::sql::SqliteBackend;
#[cfg(feature = "postgres")]
pub use crate::backend::sql::{PostgresBackend, PostgresLeaderLock};
pub use crate::backend::{
    Backend, CacheStore, ClaimRequest, ClaimedJob, CleanupReport, ConfigStore, Cursor,
    DatabaseNames, DeadJobFilter, EnqueueOutcome, EnqueueRequest, GovernanceStore, JobFilter,
    JobLease, LeaderGuard, LeaderLock, OpsReader, Page, QueuePause, QueuePauseFilter,
    QueuePauseState, QueueStore, ReplayOutcome, ReplayTarget, ResourceLimitRequest,
    ResourceLimitStore, RetentionPolicy, RetentionStore, RunFilter, RunStore, ScheduleClaim,
    ScheduleLease, ScheduleStore, SubmitRunItem, SubmitRunRequest, WorkerFilter,
    WorkerHeartbeatRequest, WorkerStore, WorkerUpsertRequest,
};
use crate::backend::{invalid, millis};
pub use crate::config::{
    ConfigEntry, ConfigFilter, ConfigSchema, ConfigScopeType, EffectiveConfig, GLOBAL_SCOPE_ID,
    RUNTIME_NAMESPACE, UpsertConfigRequest, builtin_runtime_config_schema,
};
pub use crate::error::{JobLoomError, Result};
#[cfg(feature = "http-service")]
pub use crate::ops::{MonitorService, OpsService, Permission};
pub use crate::types::{
    Attempt, AttemptStatus, BackendMode, BackoffMode, CachePolicy, DatabaseNamingConfig,
    ExecutionResult, FallbackPolicy, HealthSnapshot, Job, JobStatus, LeadershipState, Priority,
    QueueStats, RateLimitPolicy, RerunKind, ResourceLimit, RetryPolicy, Run, RunControlStatus,
    RunStatus, ScheduleDef, ScheduleMode, ScheduleRun, ScheduleRunStatus, ScheduleState,
    TriggerSource, Worker, WorkerList, WorkerStatus, WorkerView,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Execution context passed to registered job handlers.
#[derive(Clone)]
pub struct JobContext {
    runtime: Arc<runtime::State>,
    backend: Arc<dyn Backend>,
    pub job_id: String,
    pub attempt_id: String,
    pub fencing_token: i64,
    /// Immutable storage cutoff for this Attempt, absent when unbounded.
    pub execution_deadline: Option<DateTime<Utc>>,
    /// Cancelled on lease loss, forced shutdown or the end of this execution.
    pub cancellation: CancellationToken,
    lease_duration_ms: i64,
    scope: Arc<steps::ExecutionScope>,
}

impl JobContext {
    /// Renew the original lease and report a safe phase without coalescing repeats.
    pub async fn report_phase(&self, phase: impl Into<String>) -> Result<()> {
        let phase = phase.into();
        self.check_phase(&phase)?;
        self.write_phase(phase).await
    }

    fn check_phase(&self, phase: &str) -> Result<()> {
        crate::types::validate_phase(phase)?;
        if self.scope.cancellation.is_cancelled() {
            return Err(JobLoomError::FencingMismatch {
                job_id: self.scope.lease.job_id.clone(),
            });
        }
        Ok(())
    }

    async fn write_phase(&self, phase: String) -> Result<()> {
        self.backend
            .heartbeat(&self.scope.lease, self.lease_duration_ms, Some(phase))
            .await
            .inspect_err(|e| self.runtime.emit(Observation::Error { code: e.code() }))
    }

    /// Update the active attempt phase via a fenced heartbeat (validated safe label <= 64 chars).
    pub async fn set_phase(&self, phase: impl Into<String>) -> Result<()> {
        let phase = phase.into();
        self.check_phase(&phase)?;
        {
            let guard = self
                .scope
                .last_phase
                .lock()
                .expect("phase throttle poisoned");
            let now = std::time::Instant::now();
            if let Some((prev, at)) = guard.as_ref()
                && prev == &phase
                && now.duration_since(*at) < std::time::Duration::from_millis(100)
            {
                return Ok(());
            }
        }
        self.write_phase(phase.clone()).await?;
        *self
            .scope
            .last_phase
            .lock()
            .expect("phase throttle poisoned") = Some((phase, std::time::Instant::now()));
        Ok(())
    }
}

type JobHandlerFn =
    Arc<dyn Fn(JobContext, Job) -> BoxFuture<'static, Result<ExecutionResult>> + Send + Sync>;
#[derive(Clone)]
struct RegisteredSchedule {
    revision: i64,
    mode: ScheduleMode,
    handler: ScheduleHandlerFn,
}

type ScheduleHandlerFn =
    Arc<dyn Fn() -> BoxFuture<'static, std::result::Result<Option<String>, String>> + Send + Sync>;

#[derive(Clone)]
struct RegisteredJob {
    handler: JobHandlerFn,
    retry: RetryPolicy,
    gate: Option<Arc<runtime::Gate>>,
    cache: CachePolicy,
    coalesce_cache: bool,
}

/// Fluent builder returned by [JobLoom::enqueue].
pub struct EnqueueBuilder<'a> {
    loom: &'a JobLoom,
    req: EnqueueRequest,
}

impl EnqueueBuilder<'_> {
    /// Choose a queue instead of the default.
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.req.queue = queue.into();
        self
    }

    /// Deduplicate among active jobs on this queue.
    pub fn dedup_key(mut self, key: impl Into<String>) -> Self {
        self.req.dedup_key = Some(key.into());
        self
    }

    /// Associate a shared cross-worker concurrency / pacing resource key.
    pub fn concurrency_key(mut self, key: impl Into<String>) -> Self {
        self.req.concurrency_key = Some(key.into());
        self
    }

    /// Attach a host-defined member key without enabling deduplication.
    pub fn item_key(mut self, key: impl Into<String>) -> Self {
        self.req.item_key = Some(key.into());
        self
    }

    /// A retry receipt scoped to the original store and queue.
    pub fn submission_id(mut self, id: impl Into<String>) -> Self {
        self.req.submission_id = Some(id.into());
        self
    }

    /// Allow local execution if and only if a lossy fallback was configured.
    pub fn disposable(mut self, disposable: bool) -> Self {
        self.req.disposable = disposable;
        self
    }

    /// Supply the versioned key for a registered cache policy.
    pub fn cache_key(mut self, key: impl Into<String>) -> Self {
        self.req.cache_key = Some(key.into());
        self
    }

    /// Propagate the caller’s W3C traceparent value.
    pub fn trace_parent(mut self, trace_parent: impl Into<String>) -> Self {
        self.req.trace_parent = Some(trace_parent.into());
        self
    }

    /// Set signed scheduling priority; higher goes first.
    pub fn priority(mut self, priority: Priority) -> Self {
        self.req.priority = priority;
        self
    }

    /// Override the registered policy’s total attempt budget.
    pub fn max_attempts(mut self, max_attempts: u32) -> Self {
        self.req.max_attempts = max_attempts;
        self
    }

    /// Defer eligibility until this instant.
    pub fn run_at(mut self, at: DateTime<Utc>) -> Self {
        self.req.run_at = Some(at);
        self
    }

    /// Bound each Attempt independently, starting at reservation.
    pub fn execution_timeout_ms(mut self, ms: i64) -> Self {
        self.req.execution_timeout_ms = Some(ms);
        self
    }

    /// Forbid starts at or after this instant; do not revoke a running owner.
    pub fn expires_at(mut self, at: DateTime<Utc>) -> Self {
        self.req.expires_at = Some(at);
        self
    }

    /// Build without sending, for an atomic batch or a caller-owned transaction.
    pub fn build(self) -> Result<EnqueueRequest> {
        self.req.normalized()
    }

    /// Submit using the configured backend.
    pub async fn send(self) -> Result<EnqueueOutcome> {
        let backend = &self.loom.backend;
        backend.enqueue(self.build()?).await
    }
}

type ConfigSubscriberFn = Arc<dyn Fn(EffectiveConfig) + Send + Sync>;

/// Cloneable facade over a store and this process's handler registrations.
#[derive(Clone)]
pub struct JobLoom {
    service_name: String,
    instance_id: String,
    backend: Arc<dyn Backend>,
    job_handlers: Arc<RwLock<HashMap<String, RegisteredJob>>>,
    schedule_handlers: Arc<RwLock<HashMap<String, RegisteredSchedule>>>,
    dispatch_policy: Option<Arc<dispatch::HostPolicy>>,
    config_subscribers: Arc<RwLock<HashMap<String, Vec<ConfigSubscriberFn>>>>,
    runtime: Arc<runtime::State>,
    lease_duration_ms: i64,
}

impl JobLoom {
    /// A local in-memory instance for development and tests.
    pub fn memory() -> Self {
        Self::with_backend("default", Arc::new(MemoryBackend::new()))
    }

    /// Create an independent handler registry over a shared store.
    pub fn with_backend(service_name: impl Into<String>, backend: Arc<dyn Backend>) -> Self {
        Self {
            service_name: service_name.into(),
            instance_id: format!("inst-{}", Uuid::new_v4().simple()),
            backend,
            job_handlers: Arc::new(RwLock::new(HashMap::new())),
            schedule_handlers: Arc::new(RwLock::new(HashMap::new())),
            dispatch_policy: None,
            config_subscribers: Arc::new(RwLock::new(HashMap::new())),
            runtime: Arc::default(),
            lease_duration_ms: 30_000,
        }
    }

    /// Return backend-aware recommended runtime defaults (SQLite vs Postgres vs Redis vs Memory).
    pub fn default_runtime_options(&self) -> RuntimeOptions {
        let mode = self.backend.mode();
        let mut options = RuntimeOptions::for_backend(mode);
        if mode == BackendMode::Postgres && !self.backend.listen_notify_enabled() {
            options.poll_interval = std::time::Duration::from_secs(1);
        }
        options
    }

    /// Access the underlying storage capabilities directly.
    pub fn backend(&self) -> &Arc<dyn Backend> {
        &self.backend
    }

    /// A snapshot does not poll the store or require a handler registry.
    pub fn health(&self) -> HealthSnapshot {
        let backend_mode = self.backend.mode();
        let degraded_reason = self.backend.degraded_reason();
        HealthSnapshot {
            service_name: self.service_name.clone(),
            instance_id: self.instance_id.clone(),
            backend_mode,
            degraded: backend_mode == BackendMode::RedisMemoryFallback || degraded_reason.is_some(),
            degraded_reason,
            leadership: self.runtime.leadership(),
            spec_version: "v1".to_string(),
            timestamp: millis(Utc::now()),
        }
    }

    /// Register exactly one handler per type. Existing handlers are never silently replaced.
    /// Return an [ExecutionResult] or propagate step errors with `?` from a
    /// `Result<ExecutionResult>`. Only a confirmed commit refusal is permanent;
    /// other step store errors surface without settlement.
    pub fn register_job<F, Fut>(&self, job_type: impl Into<String>, handler: F) -> Result<()>
    where
        F: Fn(JobContext, Job) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Into<Result<ExecutionResult>>,
    {
        self.register_job_with_policy(job_type, RetryPolicy::default(), handler)
    }

    /// Register a handler and its default retry policy.
    pub fn register_job_with_policy<F, Fut>(
        &self,
        job_type: impl Into<String>,
        retry: RetryPolicy,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(JobContext, Job) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Into<Result<ExecutionResult>>,
    {
        self.register_job_with_options(
            job_type,
            JobOptions {
                retry,
                ..Default::default()
            },
            handler,
        )
    }

    /// Register a job with shared resource limits and opt-in result caching.
    pub fn register_job_with_options<F, Fut>(
        &self,
        job_type: impl Into<String>,
        options: JobOptions,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(JobContext, Job) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Into<Result<ExecutionResult>>,
    {
        let key = job_type.into();
        if key.trim().is_empty() {
            return Err(invalid("empty job type"));
        }
        options.retry.validate()?;
        if options.cache.enabled
            && (self.backend.cache_store().is_none()
                || options
                    .cache
                    .ttl_seconds
                    .is_none_or(|s| s == 0 || s > i32::MAX as u64))
        {
            return Err(invalid("caching requires a cache store and positive TTL"));
        }
        let mut guard = self.job_handlers.write().expect("job registry poisoned");
        if guard.contains_key(&key) {
            return Err(JobLoomError::AlreadyExists(key));
        }
        let gate = options
            .rate_limit
            .map(|policy| runtime::Gate::shared(policy, &guard))
            .transpose()?;
        guard.insert(
            key,
            RegisteredJob {
                handler: Arc::new(move |ctx, job| {
                    let work = handler(ctx, job);
                    Box::pin(async move { work.await.into() })
                }),
                retry: options.retry,
                gate,
                cache: options.cache,
                coalesce_cache: options.coalesce_cache,
            },
        );
        Ok(())
    }

    fn budget(&self, job_type: &str) -> u32 {
        self.job_handlers
            .read()
            .expect("job registry poisoned")
            .get(job_type)
            .map_or_else(
                || RetryPolicy::default().max_attempts,
                |r| r.retry.max_attempts,
            )
    }

    /// Serialize before attempting admission. A producer needs no registered handler.
    pub fn enqueue<P: Serialize>(
        &self,
        job_type: impl Into<String>,
        payload: P,
    ) -> Result<EnqueueBuilder<'_>> {
        let mut req = EnqueueRequest::new(job_type, serde_json::to_value(payload)?);
        req.max_attempts = self.budget(&req.job_type);
        Ok(EnqueueBuilder { loom: self, req })
    }

    /// Submit a strict, atomic standalone batch. Use individual send calls
    /// when independent deduplication or per-item outcomes are required.
    pub async fn enqueue_batch(&self, items: Vec<EnqueueRequest>) -> Result<Vec<Job>> {
        self.backend.enqueue_batch(items).await
    }

    /// Atomically create a Run and all members with one effective retry budget.
    pub async fn submit_run(&self, mut req: SubmitRunRequest) -> Result<Run> {
        self.authorize_finish(&req)?;
        req.max_attempts
            .get_or_insert_with(|| self.budget(&req.task_type));
        self.backend.submit_run(req).await
    }

    /// Create a child without taking ownership of any existing Job.
    pub async fn rerun_failed(&self, source_run_id: &str) -> Result<Run> {
        self.backend.rerun_failed(source_run_id, None).await
    }

    /// List registered workers, projecting expired online/draining records as offline.
    pub async fn list_workers(&self, filter: WorkerFilter) -> Result<Vec<Worker>> {
        self.backend.list_workers(filter).await
    }

    /// Configure or update a shared cross-worker resource limit.
    pub async fn set_resource_limit(&self, req: ResourceLimitRequest) -> Result<ResourceLimit> {
        self.backend.set_resource_limit(req).await
    }

    /// Delete a shared cross-worker resource limit.
    pub async fn delete_resource_limit(&self, resource_key: &str) -> Result<bool> {
        self.backend.delete_resource_limit(resource_key).await
    }

    /// Fetch one shared cross-worker resource limit if configured.
    pub async fn get_resource_limit(&self, resource_key: &str) -> Result<Option<ResourceLimit>> {
        self.backend.get_resource_limit(resource_key).await
    }

    /// List all configured shared resource limits ordered by resource_key ascending.
    pub async fn list_resource_limits(&self) -> Result<Vec<ResourceLimit>> {
        self.backend.list_resource_limits().await
    }

    fn claim_request(&self, queue: &str, slots: usize) -> Result<ClaimRequest> {
        let guard = self.job_handlers.read().expect("job registry poisoned");
        if guard.is_empty() {
            return Err(JobLoomError::RegistryNotConfigured(queue.into()));
        }
        Ok(ClaimRequest {
            queue: queue.to_owned(),
            worker_id: self.instance_id.clone(),
            limit: slots,
            lease_duration_ms: self.lease_duration_ms,
            accepted_job_types: Some(guard.keys().cloned().collect()),
        })
    }

    /// One serial worker slot. Limit bounds work, not prefetch: later jobs
    /// receive a lease only after the previous attempt has been finalized.
    pub async fn run_once(&self, queue: &str, limit: usize) -> Result<usize> {
        // Observe errors at the shared entry point, including one-shot calls.
        // The background worker must not publish the same rejection twice.
        self.run_batch(queue, limit)
            .await
            .inspect_err(|e| self.observe_error(e))
    }

    async fn run_batch(&self, queue: &str, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Err(invalid("limit must be positive"));
        }
        let request = self.claim_request(queue, 1)?;
        let mut count = 0;
        while count < limit {
            let Some(item) = self.backend.claim(request.clone()).await?.pop() else {
                break;
            };
            self.execute(item).await?;
            count += 1;
        }
        Ok(count)
    }

    /// Require indexed due pages and store the definition before publishing
    /// its callback locally. A failed upsert cannot replace a working handler.
    pub async fn register_schedule<F, Fut>(
        &self,
        def: ScheduleDef,
        handler: F,
    ) -> Result<ScheduleState>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Option<String>, String>> + Send + 'static,
    {
        self.bind_schedule(def, None, Arc::new(move || Box::pin(handler())))
            .await
    }

    /// Recreate or rebind a callback using the exact observed revision.
    pub async fn register_schedule_with_revision<F, Fut>(
        &self,
        def: ScheduleDef,
        expected_revision: i64,
        handler: F,
    ) -> Result<ScheduleState>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Option<String>, String>> + Send + 'static,
    {
        self.bind_schedule(
            def,
            Some(expected_revision),
            Arc::new(move || Box::pin(handler())),
        )
        .await
    }

    async fn bind_schedule(
        &self,
        def: ScheduleDef,
        expected: Option<i64>,
        handler: ScheduleHandlerFn,
    ) -> Result<ScheduleState> {
        let def = def.normalized()?;
        // Callback discovery needs a due index, not Enqueue permission.
        self.callback_store("register", &def.id)?;
        let now = self.backend.now().await?;
        let next = def.next_after(now, now)?;
        let result = if let Some(expected) = expected {
            self.dispatcher()?
                .register_callback(def.clone(), expected, next)
                .await
        } else {
            self.backend.upsert_schedule(def.clone(), Some(next)).await
        };
        let mut state = match result {
            Ok(state) => state,
            Err(error) => {
                return Err(self
                    .callback_error("register", &def.id, expected, error)
                    .await);
            }
        };
        if state.def.normalize_stored().is_err() || state.def != def {
            return Err(JobLoomError::OutcomeUnknown);
        }
        let mut bindings = self
            .schedule_handlers
            .write()
            .expect("schedule registry poisoned");
        if bindings
            .get(&state.def.id)
            .is_none_or(|current| current.revision <= state.revision)
        {
            bindings.insert(
                state.def.id.clone(),
                RegisteredSchedule {
                    revision: state.revision,
                    mode: state.def.mode,
                    handler,
                },
            );
        }
        Ok(state)
    }

    /// Synchronous-in-the-caller manual dispatch. HTTP acceptance is a
    /// separate boundary and must return the initial admission, not this result.
    pub async fn trigger_schedule_now(&self, schedule_id: &str) -> Result<ScheduleRun> {
        let (run, handler) = self.admit_manual(schedule_id).await?;
        self.execute_schedule(run, handler)
            .await
            .inspect_err(|e| self.observe_error(e))
    }

    /// Validate against the secret guard and built-in/registered schema, then persist.
    pub async fn upsert_config(&self, req: UpsertConfigRequest) -> Result<ConfigEntry> {
        let req = req.normalized()?;
        if req.namespace != RUNTIME_NAMESPACE
            && let Some(schema) = self.backend.get_config_schema(&req.namespace).await?
        {
            req.validate_against(&schema)?;
        }
        self.backend.upsert_config(req).await
    }

    /// Delete a dynamic config entry.
    pub async fn delete_config(
        &self,
        scope_type: ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<bool> {
        self.backend
            .delete_config(scope_type, scope_id, namespace)
            .await
    }

    /// List matching dynamic config entries.
    pub async fn list_configs(&self, filter: ConfigFilter) -> Result<Vec<ConfigEntry>> {
        self.backend.list_configs(filter).await
    }

    /// Resolve global < service < queue < worker dynamic config using RFC 7396 merge.
    pub async fn get_effective_config(
        &self,
        namespace: &str,
        service_name: Option<&str>,
        queue: Option<&str>,
        worker_id: Option<&str>,
    ) -> Result<EffectiveConfig> {
        let ns = if namespace.is_empty() {
            RUNTIME_NAMESPACE
        } else {
            namespace
        };
        config::validate_config_namespace(ns)?;
        let svc = service_name.unwrap_or(&self.service_name);
        let q = queue.unwrap_or("default");
        let wid = worker_id.unwrap_or(&self.instance_id);
        let mut merged = serde_json::Value::Object(serde_json::Map::new());
        let mut rev_sum: i64 = 0;
        for (st, sid) in [
            (ConfigScopeType::Global, GLOBAL_SCOPE_ID),
            (ConfigScopeType::Service, svc),
            (ConfigScopeType::Queue, q),
            (ConfigScopeType::Worker, wid),
        ] {
            if sid.is_empty() {
                continue;
            }
            if let Some(entry) = self.backend.get_config(st, sid, ns).await? {
                merged = config::merge_config_patch(&merged, &entry.config_json);
                rev_sum += entry.revision;
            }
        }
        Ok(EffectiveConfig {
            namespace: ns.to_owned(),
            config: merged,
            revision: rev_sum,
        })
    }

    /// Register a JSON Schema for a custom dynamic config namespace.
    pub async fn register_config_schema(
        &self,
        namespace: &str,
        schema: serde_json::Value,
        description: Option<String>,
    ) -> Result<ConfigSchema> {
        config::validate_registration(namespace, &schema, description.as_deref())?;
        self.backend
            .upsert_config_schema(namespace, schema, description)
            .await
    }

    /// List the built-in runtime schema alongside all registered custom schemas.
    pub async fn list_config_schemas(&self) -> Result<Vec<ConfigSchema>> {
        let mut by_ns: HashMap<String, ConfigSchema> = self
            .backend
            .list_config_schemas()
            .await?
            .into_iter()
            .map(|s| (s.namespace.clone(), s))
            .collect();
        by_ns.insert(
            RUNTIME_NAMESPACE.to_owned(),
            builtin_runtime_config_schema(),
        );
        let mut out: Vec<ConfigSchema> = by_ns.into_values().collect();
        out.sort_by(|a, b| a.namespace.cmp(&b.namespace));
        Ok(out)
    }

    /// Subscribe to hot-reloaded effective config changes for a namespace.
    pub fn on_config_change<F>(&self, namespace: &str, callback: F) -> Result<()>
    where
        F: Fn(EffectiveConfig) + Send + Sync + 'static,
    {
        config::validate_config_namespace(namespace)?;
        self.config_subscribers
            .write()
            .expect("config subscribers poisoned")
            .entry(namespace.to_owned())
            .or_default()
            .push(Arc::new(callback));
        Ok(())
    }
}
