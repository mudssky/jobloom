//! Standalone Redis. The packaged Lua dispatcher owns all remote transitions.
//! Opt-in fallback admits *new disposable* work only and confers no durability,
//! cross-process deduplication, scheduling authority or remote cache access.

mod dispatch;
mod governance;
mod steps;
pub use governance::RedisUpgrade;
mod operations;
mod queue;
mod transport;
mod wire;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tokio::sync::Mutex;

use self::transport::Remote;
use crate::{
    Backend, BackendMode, CacheStore, CleanupReport, FallbackPolicy, Job, JobLease, JobLoom,
    LeaderLock, MemoryBackend, RedisConfig, Result, RetentionPolicy, RetentionStore,
};

/// A single local authority for one backend generation. Neither this store
/// nor its identity index is replaced on reconnection. Serializing local
/// transitions ensures an ID cannot be claimed before it is indexed.
struct Local {
    store: Mutex<MemoryBackend>,
    ledger: RwLock<Ledger>,
}

#[derive(Default)]
struct Ledger {
    // Keys are globally unique opaque job IDs. Retain terminal IDs as long
    // as their in-memory records, so history and DLQ replay stay local too.
    jobs: HashMap<String, bool>,
    active: usize,
}

impl Local {
    fn new() -> Self {
        Self {
            store: Mutex::new(MemoryBackend::as_redis_fallback("Redis unavailable")),
            ledger: RwLock::default(),
        }
    }

    fn owns(&self, id: &str) -> bool {
        self.ledger
            .read()
            .expect("local ledger poisoned")
            .jobs
            .contains_key(id)
    }

    fn active(&self) -> usize {
        self.ledger.read().expect("local ledger poisoned").active
    }

    fn record(&self, job: &Job) {
        let mut ledger = self.ledger.write().expect("local ledger poisoned");
        let active = job.status.active();
        let old = ledger.jobs.insert(job.id.clone(), active).unwrap_or(false);
        if old != active {
            if active {
                ledger.active += 1;
            } else {
                ledger.active -= 1;
            }
        }
    }
}

/// Cloneable Redis backend. Clones share a multiplexed connection, one
/// background probe and, when enabled, the same local admission authority.
#[derive(Clone)]
pub struct RedisBackend {
    remote: Arc<Remote>,
    local: Option<Arc<Local>>,
    history_limit: usize,
}

impl RedisBackend {
    /// Verify the connection and namespace. FailClosed never constructs a
    /// substitute store. Configuration errors are fatal under either policy.
    pub async fn connect(config: RedisConfig) -> Result<Self> {
        let fallback = config.fallback == FallbackPolicy::FallbackMemory;
        Ok(Self {
            remote: Remote::connect(&config, fallback).await?,
            local: fallback.then(|| Arc::new(Local::new())),
            history_limit: config.history_limit,
        })
    }

    /// Pending, delayed, retrying and running jobs pinned to this process.
    pub fn local_backlog(&self) -> usize {
        self.local.as_deref().map_or(0, Local::active)
    }

    fn owner(&self, job_id: &str) -> Option<&Local> {
        self.local.as_deref().filter(|local| local.owns(job_id))
    }

    fn serving_local(&self) -> bool {
        self.local.is_some() && (self.remote.unreachable() || self.local_backlog() > 0)
    }
}

impl JobLoom {
    /// Connect the standard facade to standalone Redis. Use [RedisBackend::connect]
    /// with [JobLoom::with_backend] when a custom service name is needed.
    pub async fn redis(config: RedisConfig) -> Result<Self> {
        Ok(Self::with_backend(
            "default",
            Arc::new(RedisBackend::connect(config).await?),
        ))
    }
}

#[async_trait]
impl Backend for RedisBackend {
    fn mode(&self) -> BackendMode {
        if self.serving_local() {
            BackendMode::RedisMemoryFallback
        } else {
            BackendMode::Redis
        }
    }

    fn schedule_available(&self) -> bool {
        self.remote.online()
    }

    async fn now(&self) -> Result<DateTime<Utc>> {
        self.remote.read("time", json!({})).await
    }

    async fn job_now(&self, lease: &JobLease) -> Result<DateTime<Utc>> {
        match self.owner(&lease.job_id) {
            Some(local) => local.store.lock().await.now().await,
            None => self.now().await,
        }
    }

    fn degraded_reason(&self) -> Option<String> {
        if !self.remote.online() {
            Some("Redis unavailable".into())
        } else if self.local_backlog() > 0 {
            Some("draining local fallback jobs".into())
        } else {
            None
        }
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
        self.local.is_none().then_some(self)
    }

    fn retention_store(&self) -> Option<&dyn RetentionStore> {
        Some(self)
    }

    fn job_cache(&self, lease: &JobLease) -> Option<&dyn CacheStore> {
        self.owner(&lease.job_id).is_none().then_some(self)
    }

    fn leader_lock(&self) -> Option<&dyn LeaderLock> {
        Some(self)
    }
}

#[async_trait]
impl RetentionStore for RedisBackend {
    async fn cleanup(&self, policy: RetentionPolicy) -> Result<CleanupReport> {
        policy.validate()?;
        if policy.workers_ms != 0 {
            self.require_governance()?;
        }
        // Local fallback rows and their ownership ledger are never part of
        // this transaction, even when all worker claims are currently local.
        self.remote.write("cleanup", json!(policy)).await
    }

    async fn cleanup_guarded(
        &self,
        policy: RetentionPolicy,
        guard: &crate::LeaderGuard,
    ) -> Result<CleanupReport> {
        self.require_governance()?;
        policy.validate()?;
        let mut args = json!(policy);
        args["lock_name"] = json!(guard.lock_name);
        args["holder_id"] = json!(guard.holder_id);
        args["generation"] = json!(guard.generation.to_string());
        self.remote.write("cleanup", args).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn invalid_configuration_never_enables_fallback() {
        for (url, prefix) in [("invalid", "ok"), ("invalid", "invalid/key")] {
            let result = RedisBackend::connect(RedisConfig {
                url: url.into(),
                key_prefix: prefix.into(),
                fallback: FallbackPolicy::FallbackMemory,
                ..Default::default()
            })
            .await;
            assert_eq!(result.err().unwrap().code(), "invalid_argument");
        }
    }
}
