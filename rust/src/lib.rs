pub mod backend;
pub mod error;
pub mod types;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use uuid::Uuid;

pub use crate::backend::memory::MemoryBackend;
pub use crate::backend::stubs::{PostgresConfig, RedisConfig, SqliteConfig};
pub use crate::backend::{
    Backend, ClaimRequest, ClaimedJob, EnqueueOutcome, EnqueueRequest, JobFilter, LeaderLock,
    SubmitRunItem, SubmitRunRequest,
};
pub use crate::error::{JobLoomError, Result};
pub use crate::types::{
    Attempt, AttemptStatus, BackendMode, BackoffMode, CachePolicy, DatabaseNamingConfig,
    ExecutionResult, FallbackPolicy, HealthSnapshot, Job, JobStatus, LeadershipState, Priority,
    QueueStats, RateLimitPolicy, RerunKind, RetryPolicy, Run, RunControlStatus, RunStatus,
    ScheduleDef, ScheduleMode, ScheduleRun, ScheduleRunStatus, ScheduleState, TriggerSource,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Execution context passed to registered job handlers.
#[derive(Clone)]
pub struct JobContext {
    backend: Arc<dyn Backend>,
    pub job_id: String,
    pub attempt_id: String,
    pub fencing_token: i64,
    lease_duration_ms: i64,
}

impl JobContext {
    /// Renews the execution lease and records an observable phase label (e.g. `"downloading"`).
    pub async fn report_phase(&self, phase: impl Into<String>) -> Result<()> {
        self.backend
            .heartbeat(
                &self.job_id,
                &self.attempt_id,
                self.fencing_token,
                self.lease_duration_ms,
                Some(phase.into()),
                Utc::now(),
            )
            .await
    }
}

type JobHandlerFn = Arc<dyn Fn(JobContext, Job) -> BoxFuture<'static, ExecutionResult> + Send + Sync>;
type ScheduleHandlerFn =
    Arc<dyn Fn() -> BoxFuture<'static, std::result::Result<Option<String>, String>> + Send + Sync>;

struct RegisteredJob {
    handler: JobHandlerFn,
    retry: RetryPolicy,
}

/// Fluent builder returned by [`JobLoom::enqueue`].
pub struct EnqueueBuilder<'a> {
    loom: &'a JobLoom,
    req: EnqueueRequest,
}

impl<'a> EnqueueBuilder<'a> {
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.req.queue = queue.into();
        self
    }

    pub fn dedup_key(mut self, key: impl Into<String>) -> Self {
        self.req.dedup_key = Some(key.into());
        self
    }

    pub fn item_key(mut self, key: impl Into<String>) -> Self {
        self.req.item_key = Some(key.into());
        self
    }

    pub fn priority(mut self, priority: Priority) -> Self {
        self.req.priority = priority;
        self
    }

    pub fn max_attempts(mut self, max_attempts: u32) -> Self {
        self.req.max_attempts = max_attempts.max(1);
        self
    }

    pub fn run_at(mut self, at: DateTime<Utc>) -> Self {
        self.req.run_at = Some(at);
        self
    }

    pub async fn send(self) -> Result<EnqueueOutcome> {
        self.loom.backend.enqueue(self.req).await
    }
}

/// Ergonomic facade unifying job queue, batch runs, cron schedules, and ops health.
#[derive(Clone)]
pub struct JobLoom {
    service_name: String,
    instance_id: String,
    backend: Arc<dyn Backend>,
    job_handlers: Arc<RwLock<HashMap<String, RegisteredJob>>>,
    schedule_handlers: Arc<RwLock<HashMap<String, ScheduleHandlerFn>>>,
    lease_duration_ms: i64,
}

impl JobLoom {
    /// Zero-dependency in-memory instance (Level 0 quick start & testing).
    pub fn memory() -> Self {
        Self::with_backend("default", Arc::new(MemoryBackend::new()))
    }

    pub fn with_backend(service_name: impl Into<String>, backend: Arc<dyn Backend>) -> Self {
        Self {
            service_name: service_name.into(),
            instance_id: format!("inst-{}", Uuid::new_v4().simple()),
            backend,
            job_handlers: Arc::new(RwLock::new(HashMap::new())),
            schedule_handlers: Arc::new(RwLock::new(HashMap::new())),
            lease_duration_ms: 30_000,
        }
    }

    pub fn backend(&self) -> &Arc<dyn Backend> {
        &self.backend
    }

    pub fn health(&self) -> HealthSnapshot {
        let degraded_reason = self.backend.degraded_reason();
        HealthSnapshot {
            service_name: self.service_name.clone(),
            instance_id: self.instance_id.clone(),
            backend_mode: self.backend.mode(),
            degraded: degraded_reason.is_some(),
            degraded_reason,
            leadership: LeadershipState::Single,
            spec_version: "v1".to_string(),
            timestamp: Utc::now(),
        }
    }

    pub fn register_job<F, Fut>(&self, job_type: impl Into<String>, handler: F) -> Result<()>
    where
        F: Fn(JobContext, Job) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ExecutionResult> + Send + 'static,
    {
        self.register_job_with_policy(job_type, RetryPolicy::default(), handler)
    }

    pub fn register_job_with_policy<F, Fut>(
        &self,
        job_type: impl Into<String>,
        retry: RetryPolicy,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(JobContext, Job) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ExecutionResult> + Send + 'static,
    {
        let key = job_type.into();
        let mut guard = self.job_handlers.write().expect("job handler lock poisoned");
        if guard.contains_key(&key) {
            return Err(JobLoomError::AlreadyExists(key));
        }
        guard.insert(
            key,
            RegisteredJob {
                handler: Arc::new(move |ctx, job| Box::pin(handler(ctx, job))),
                retry,
            },
        );
        Ok(())
    }

    pub fn enqueue<P: Serialize>(
        &self,
        job_type: impl Into<String>,
        payload: P,
    ) -> Result<EnqueueBuilder<'_>> {
        let payload_json = serde_json::to_value(payload)?;
        Ok(EnqueueBuilder {
            loom: self,
            req: EnqueueRequest {
                queue: "default".to_string(),
                job_type: job_type.into(),
                payload_json,
                run_id: None,
                item_key: None,
                dedup_key: None,
                priority: Priority::NORMAL,
                max_attempts: 3,
                run_at: None,
            },
        })
    }

    /// Claims and executes up to `limit` due jobs on `queue` once (deterministic helper for workers & tests).
    pub async fn run_once(&self, queue: &str, limit: usize) -> Result<usize> {
        let now = Utc::now();
        let claimed = self
            .backend
            .claim(ClaimRequest {
                queue: queue.to_string(),
                worker_id: self.instance_id.clone(),
                limit,
                lease_duration_ms: self.lease_duration_ms,
                now,
            })
            .await?;

        let count = claimed.len();
        for item in claimed {
            let registered = {
                let guard = self.job_handlers.read().expect("job handler lock poisoned");
                guard.get(&item.job.job_type).map(|r| (r.handler.clone(), r.retry.clone()))
            };

            let Some((handler, retry_policy)) = registered else {
                let _ = self
                    .backend
                    .fail_or_retry(
                        &item.job.id,
                        &item.attempt.id,
                        item.job.fencing_token,
                        Some("registry_not_configured".to_string()),
                        format!("no handler registered for job_type `{}`", item.job.job_type),
                        None,
                        Utc::now(),
                    )
                    .await;
                continue;
            };

            let ctx = JobContext {
                backend: self.backend.clone(),
                job_id: item.job.id.clone(),
                attempt_id: item.attempt.id.clone(),
                fencing_token: item.job.fencing_token,
                lease_duration_ms: self.lease_duration_ms,
            };

            let outcome = handler(ctx, item.job.clone()).await;
            let finish_now = Utc::now();
            match outcome {
                ExecutionResult::Completed { result_json } => {
                    let _ = self
                        .backend
                        .complete(
                            &item.job.id,
                            &item.attempt.id,
                            item.job.fencing_token,
                            result_json,
                            finish_now,
                        )
                        .await;
                }
                ExecutionResult::Retry {
                    error_code,
                    error_message,
                    retry_after_ms,
                } => {
                    let delay_ms = retry_after_ms
                        .unwrap_or_else(|| retry_policy.compute_delay_ms(item.job.attempts));
                    let retry_at = finish_now + Duration::milliseconds(delay_ms as i64);
                    let _ = self
                        .backend
                        .fail_or_retry(
                            &item.job.id,
                            &item.attempt.id,
                            item.job.fencing_token,
                            error_code,
                            error_message,
                            Some(retry_at),
                            finish_now,
                        )
                        .await;
                }
                ExecutionResult::Failed {
                    error_code,
                    error_message,
                } => {
                    let _ = self
                        .backend
                        .fail_or_retry(
                            &item.job.id,
                            &item.attempt.id,
                            item.job.fencing_token,
                            error_code,
                            error_message,
                            None,
                            finish_now,
                        )
                        .await;
                }
            }
        }
        Ok(count)
    }

    /// Registers a scheduled task definition and its async callback.
    pub async fn register_schedule<F, Fut>(
        &self,
        def: ScheduleDef,
        handler: F,
    ) -> Result<ScheduleState>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Option<String>, String>> + Send + 'static,
    {
        let now = Utc::now();
        let initial_next = def
            .interval_seconds
            .map(|secs| now + Duration::seconds(secs as i64));
        {
            let mut guard = self
                .schedule_handlers
                .write()
                .expect("schedule handler lock poisoned");
            guard.insert(def.id.clone(), Arc::new(move || Box::pin(handler())));
        }
        self.backend.upsert_schedule(def, initial_next, now).await
    }

    /// Triggers a schedule manually (`Run Now`), enforcing the re-entrancy guard.
    pub async fn trigger_schedule_now(&self, schedule_id: &str) -> Result<ScheduleRun> {
        let handler = {
            let guard = self
                .schedule_handlers
                .read()
                .expect("schedule handler lock poisoned");
            guard
                .get(schedule_id)
                .cloned()
                .ok_or_else(|| JobLoomError::RegistryNotConfigured(schedule_id.to_string()))?
        };

        let started = self
            .backend
            .claim_schedule_run(
                schedule_id,
                TriggerSource::Manual,
                &self.instance_id,
                None,
                Utc::now(),
            )
            .await?;

        match handler().await {
            Ok(summary) => {
                self.backend
                    .finish_schedule_run(
                        schedule_id,
                        &started.id,
                        ScheduleRunStatus::Completed,
                        summary,
                        None,
                        Utc::now(),
                    )
                    .await
            }
            Err(err) => {
                self.backend
                    .finish_schedule_run(
                        schedule_id,
                        &started.id,
                        ScheduleRunStatus::Failed,
                        None,
                        Some(err),
                        Utc::now(),
                    )
                    .await
            }
        }
    }
}
