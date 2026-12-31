//! Reference implementation: one short critical section per domain command.
//! Never call handlers, wait for futures, or hold a lock across a callback.
mod queue;
mod reader;
mod retention;
mod runs;
mod schedules;

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::{Backend, CacheStore, LeaderGuard, LeaderLock, invalid, millis};
use crate::{
    Attempt, BackendMode, Job, JobLoomError, Priority, Result, Run, ScheduleRun, ScheduleState,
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
    waiting: HashMap<String, BTreeSet<OrderKey>>,
    leases: BTreeSet<(Instant, String)>,
    active_keys: HashMap<(String, String), String>,
    receipts: HashMap<(String, String), String>,
    schedules: HashMap<String, ScheduleState>,
    schedule_runs: HashMap<String, HashMap<String, ScheduleRun>>,
    last_tick: HashMap<String, Instant>,
    schedule_leases: BTreeSet<(Instant, String, String)>,
    leaders: HashMap<String, LeaderGuard>,
    cache: HashMap<String, (Value, Option<Instant>)>,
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

    fn cache_store(&self) -> Option<&dyn CacheStore> {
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
