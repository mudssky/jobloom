//! Reference implementation: one short critical section per domain command.
//! Never call handlers, wait for futures, or hold a lock across a callback.
mod dispatch;
mod governance;
mod queue;
mod reader;
mod retention;
mod runs;
mod schedules;
mod steps;
mod waiting;

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::{
    Backend, CacheStore, ConfigStore, LeaderGuard, LeaderLock, ResourceLimitRequest,
    ResourceLimitStore, WorkerHeartbeatRequest, WorkerStore, WorkerUpsertRequest, invalid, millis,
};
use crate::{
    Attempt, BackendMode, ConfigEntry, ConfigSchema, ConfigScopeType, Job, JobLoomError, Priority,
    ResourceLimit, Result, Run, ScheduleRun, UpsertConfigRequest, Worker, WorkerStatus,
};

type Instant = DateTime<Utc>;
type OrderKey = (Reverse<Priority>, Instant, String);

#[derive(Default)]
struct MemoryState {
    terminal: retention::Terminal,
    runs: HashMap<String, Run>,
    members: HashMap<String, Vec<String>>,
    jobs: HashMap<String, Job>,
    attempts: HashMap<String, Vec<Attempt>>,
    steps: HashMap<String, Vec<steps::Checkpoint>>,
    waiting: HashMap<String, waiting::Waiting>,
    expiries: BTreeSet<(Instant, String)>,
    pauses: HashMap<(String, Option<String>), crate::QueuePause>,
    worker_expiries: BTreeSet<(Instant, String)>,
    leases: BTreeSet<(Instant, String)>,
    active_keys: HashMap<(String, String), String>,
    receipts: HashMap<(String, String), String>,
    schedules: HashMap<String, crate::ScheduleRecord>,
    due: BTreeSet<(Instant, String)>,
    deliveries: HashMap<String, crate::ScheduleDelivery>,
    finish_policies: HashMap<String, (crate::RunFinishPolicy, Value)>,
    finishes: HashMap<String, std::collections::VecDeque<crate::RunFinish>>,
    schedule_runs: HashMap<String, HashMap<String, ScheduleRun>>,
    last_tick: HashMap<String, Instant>,
    schedule_leases: BTreeSet<(Instant, String, String)>,
    leaders: HashMap<String, LeaderGuard>,
    cache: HashMap<String, (Value, Option<Instant>)>,
    workers: HashMap<String, Worker>,
    resource_limits: HashMap<String, ResourceLimit>,
    conc_running: HashMap<String, u32>,
    configs: HashMap<(String, ConfigScopeType, String), ConfigEntry>,
    config_schemas: HashMap<String, ConfigSchema>,
}

/// Process-local state. Dropping the instance discards all tasks and receipts.
pub struct MemoryBackend {
    state: Mutex<MemoryState>,
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
    degraded_reason: Option<String>,
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::with_clock(Utc::now)
    }
}

impl MemoryBackend {
    /// Empty volatile store using the system UTC clock.
    pub fn new() -> Self {
        Self::default()
    }

    /// A deterministic clock for isolated tests. It must be fast and non-reentrant.
    pub fn with_clock(clock: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        Self {
            state: Mutex::default(),
            clock: Box::new(clock),
            degraded_reason: None,
        }
    }

    /// A dedicated local delegate, not a replica of remote Redis state.
    pub fn as_redis_fallback(reason: impl Into<String>) -> Self {
        Self {
            degraded_reason: Some(reason.into()),
            ..Self::default()
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, MemoryState>> {
        self.state
            .lock()
            .map_err(|_| JobLoomError::Internal("memory state poisoned".into()))
    }

    fn current_time(&self) -> Instant {
        millis((self.clock)())
    }

    #[cfg(test)]
    pub(super) fn seed_finishes(&self, id: &str, history: Vec<crate::RunFinish>) {
        let mut state = self.lock().unwrap();
        state.schedules.get_mut("ceiling").unwrap().revision = i32::MAX as i64;
        state.runs.get_mut(id).unwrap().terminal_generation = history[0].terminal_generation;
        state.finishes.insert(id.into(), history.into());
    }

    #[cfg(test)]
    pub(super) fn seed_calendar(&self, id: &str, zone: &str, cron: Option<&str>) {
        let mut inner = self.lock().unwrap();
        let def = &mut inner.schedules.get_mut(id).unwrap().def;
        def.timezone = zone.into();
        def.cron_expr = cron.map(str::to_owned);
    }

    #[cfg(test)]
    pub(super) fn set_test_token(&self, id: &str, token: i64) {
        self.lock().unwrap().jobs.get_mut(id).unwrap().fencing_token = token;
    }
}

fn new_id() -> String {
    Uuid::new_v4().to_string()
}

fn missing(id: &str) -> JobLoomError {
    JobLoomError::NotFound(id.into())
}

fn conflict(id: &str) -> JobLoomError {
    JobLoomError::AlreadyExists(id.into())
}

fn stale(id: &str) -> JobLoomError {
    JobLoomError::FencingMismatch { job_id: id.into() }
}

fn transition(reason: &str) -> JobLoomError {
    JobLoomError::InvalidStateTransition(reason.into())
}

#[async_trait]
impl Backend for MemoryBackend {
    fn mode(&self) -> BackendMode {
        if self.degraded_reason.is_some() {
            BackendMode::RedisMemoryFallback
        } else {
            BackendMode::Memory
        }
    }

    async fn now(&self) -> Result<Instant> {
        Ok(self.current_time())
    }

    fn degraded_reason(&self) -> Option<String> {
        self.degraded_reason.clone()
    }

    fn step_store(&self) -> Option<&dyn crate::StepStore> {
        Some(self)
    }

    fn cache_store(&self) -> Option<&dyn CacheStore> {
        Some(self)
    }

    fn dispatch_store(&self) -> Option<&dyn crate::DispatchStore> {
        Some(self)
    }
    fn governance_store(&self) -> Option<&dyn crate::GovernanceStore> {
        Some(self)
    }

    fn retention_store(&self) -> Option<&dyn super::RetentionStore> {
        Some(self)
    }

    fn leader_lock(&self) -> Option<&dyn LeaderLock> {
        Some(self)
    }
}

#[async_trait]
impl CacheStore for MemoryBackend {
    async fn cache_get(&self, key: &str) -> Result<Option<Value>> {
        if key.is_empty() {
            return Err(invalid("empty cache key"));
        }
        let mut state = self.lock()?;
        let now = self.current_time();
        if state
            .cache
            .get(key)
            .is_some_and(|(_, exp)| exp.is_some_and(|t| t <= now))
        {
            state.cache.remove(key);
        }
        Ok(state.cache.get(key).map(|(v, _)| v.clone()))
    }

    async fn cache_set(&self, key: &str, value: Value, expires_at: Option<Instant>) -> Result<()> {
        if key.is_empty() {
            return Err(invalid("empty cache key"));
        }
        let mut state = self.lock()?;
        let expiry = expires_at.map(super::instant).transpose()?;
        if expiry.is_some_and(|t| t <= self.current_time()) {
            state.cache.remove(key);
        } else {
            state.cache.insert(key.into(), (value, expiry));
        }
        Ok(())
    }
}

impl MemoryState {
    fn put_worker(&mut self, worker: Worker) {
        let id = worker.worker_id.clone();
        let expiry = worker.expires_at;
        if let Some(old) = self.workers.insert(id.clone(), worker) {
            self.worker_expiries.remove(&(old.expires_at, id.clone()));
        }
        self.worker_expiries.insert((expiry, id));
    }
}

#[async_trait]
impl WorkerStore for MemoryBackend {
    async fn upsert_worker(&self, req: WorkerUpsertRequest) -> Result<Worker> {
        req.validate()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let started_at = state
            .workers
            .get(&req.worker_id)
            .map_or(now, |prev| prev.started_at);
        let worker = Worker::registered(req, now, started_at)?;
        state.put_worker(worker.clone());
        Ok(worker)
    }

    async fn heartbeat_worker(&self, req: WorkerHeartbeatRequest) -> Result<Worker> {
        req.validate()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let mut worker = state
            .workers
            .get(&req.worker_id)
            .cloned()
            .ok_or_else(|| missing(&req.worker_id))?;
        worker.heartbeat(req, now)?;
        state.put_worker(worker.clone());
        Ok(worker)
    }

    async fn deregister_worker(&self, worker_id: &str) -> Result<bool> {
        if worker_id.trim().is_empty() || worker_id.chars().any(char::is_control) {
            return Err(invalid("invalid worker_id"));
        }
        let mut state = self.lock()?;
        let now = self.current_time();
        let Some(mut worker) = state.workers.get(worker_id).cloned() else {
            return Ok(false);
        };
        worker.status = WorkerStatus::Offline;
        worker.expires_at = now;
        worker.updated_at = now;
        state.put_worker(worker);
        Ok(true)
    }
}

#[async_trait]
impl ResourceLimitStore for MemoryBackend {
    async fn set_resource_limit(&self, req: ResourceLimitRequest) -> Result<ResourceLimit> {
        req.validate()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let next_allowed_at = state
            .resource_limits
            .get(&req.resource_key)
            .and_then(|prev| prev.next_allowed_at);
        let limit = ResourceLimit {
            resource_key: req.resource_key.clone(),
            max_concurrency: req.max_concurrency,
            min_interval_ms: req.min_interval_ms,
            next_allowed_at: next_allowed_at.filter(|_| req.min_interval_ms.unwrap_or(0) > 0),
            cooldown_until: state
                .resource_limits
                .get(&req.resource_key)
                .and_then(|prev| prev.cooldown_until),
            updated_at: now,
        };
        state
            .resource_limits
            .insert(req.resource_key, limit.clone());
        Ok(limit)
    }

    async fn delete_resource_limit(&self, resource_key: &str) -> Result<bool> {
        if resource_key.trim().is_empty() || resource_key.chars().any(char::is_control) {
            return Err(invalid("invalid resource_key"));
        }
        let mut state = self.lock()?;
        let now = self.current_time();
        if state
            .resource_limits
            .get(resource_key)
            .and_then(|r| r.cooldown_until)
            .is_some_and(|until| until > now)
        {
            return Err(transition("resource is cooling down"));
        }
        Ok(state.resource_limits.remove(resource_key).is_some())
    }

    async fn get_resource_limit(&self, resource_key: &str) -> Result<Option<ResourceLimit>> {
        if resource_key.trim().is_empty() || resource_key.chars().any(char::is_control) {
            return Err(invalid("invalid resource_key"));
        }
        Ok(self.lock()?.resource_limits.get(resource_key).cloned())
    }

    async fn list_resource_limits(&self) -> Result<Vec<ResourceLimit>> {
        let mut rows: Vec<_> = self.lock()?.resource_limits.values().cloned().collect();
        rows.sort_by(|a, b| a.resource_key.cmp(&b.resource_key));
        Ok(rows)
    }
}

#[async_trait]
impl ConfigStore for MemoryBackend {
    async fn upsert_config(&self, req: UpsertConfigRequest) -> Result<ConfigEntry> {
        let req = req.normalized()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        if let Some(schema) = state.config_schemas.get(&req.namespace) {
            req.validate_against(schema)?;
        }
        let key = (req.namespace.clone(), req.scope_type, req.scope_id.clone());
        let cur = state.configs.get(&key).map(|e| e.revision).unwrap_or(0);
        if let Some(exp) = req.expected_revision
            && cur != exp
        {
            return Err(transition("expected_revision mismatch"));
        }
        let entry = ConfigEntry {
            scope_type: req.scope_type,
            scope_id: req.scope_id,
            namespace: req.namespace,
            config_json: req.config_json,
            revision: cur + 1,
            updated_by: req.updated_by,
            updated_at: now,
        };
        state.configs.insert(key, entry.clone());
        Ok(entry)
    }

    async fn delete_config(
        &self,
        scope_type: ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<bool> {
        let (st, sid, ns) = crate::config::normalize_scope(scope_type, scope_id, namespace)?;
        Ok(self.lock()?.configs.remove(&(ns, st, sid)).is_some())
    }

    async fn get_config(
        &self,
        scope_type: ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<Option<ConfigEntry>> {
        let (st, sid, ns) = crate::config::normalize_scope(scope_type, scope_id, namespace)?;
        Ok(self.lock()?.configs.get(&(ns, st, sid)).cloned())
    }

    async fn upsert_config_schema(
        &self,
        namespace: &str,
        schema: Value,
        description: Option<String>,
    ) -> Result<ConfigSchema> {
        crate::config::validate_registration(namespace, &schema, description.as_deref())?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let entry = ConfigSchema {
            namespace: namespace.to_owned(),
            schema_json: schema,
            description,
            updated_at: now,
        };
        state
            .config_schemas
            .insert(namespace.to_owned(), entry.clone());
        Ok(entry)
    }

    async fn get_config_schema(&self, namespace: &str) -> Result<Option<ConfigSchema>> {
        crate::config::validate_config_namespace(namespace)?;
        Ok(self.lock()?.config_schemas.get(namespace).cloned())
    }
}
