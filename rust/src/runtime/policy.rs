use crate::{CachePolicy, RateLimitPolicy, RegisteredJob, Result, RetryPolicy, invalid};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore, SemaphorePermit};
use tokio::time::{Instant, sleep_until};

/// Per-type policy. A named resource shares one process-local gate across
/// all matching handlers registered with this JobLoom instance.
#[derive(Default, Clone, Debug)]
pub struct JobOptions {
    pub retry: RetryPolicy,
    pub rate_limit: Option<RateLimitPolicy>,
    pub cache: CachePolicy,
    /// Serialize cache fills per authority and explicit key in this runtime.
    /// Has no effect when caching is disabled or a Job has no cache key.
    pub coalesce_cache: bool,
}

pub(crate) struct Gate {
    policy: RateLimitPolicy,
    capacity: Option<Semaphore>,
    next_start: Mutex<Instant>,
}

impl Gate {
    pub(crate) fn shared(
        policy: RateLimitPolicy,
        registry: &HashMap<String, RegisteredJob>,
    ) -> Result<Arc<Self>> {
        if policy.resource.trim().is_empty()
            || policy
                .max_concurrency
                .is_some_and(|n| n == 0 || n > Semaphore::MAX_PERMITS)
            || policy
                .min_start_interval_ms
                .is_some_and(|v| v > 99_999_999_999_999)
        {
            return Err(invalid("invalid resource policy"));
        }
        if let Some(gate) = registry
            .values()
            .filter_map(|r| r.gate.as_ref())
            .find(|g| g.policy.resource == policy.resource)
        {
            if gate.policy != policy {
                return Err(invalid("conflicting limits for the same resource"));
            }
            return Ok(gate.clone());
        }
        Ok(Arc::new(Self {
            capacity: policy.max_concurrency.map(Semaphore::new),
            policy,
            next_start: Mutex::new(Instant::now()),
        }))
    }

    pub(super) async fn enter(&self) -> Option<SemaphorePermit<'_>> {
        match &self.capacity {
            Some(slots) => Some(slots.acquire().await.expect("private gate is never closed")),
            None => None,
        }
    }

    // Count starts, not claims or cache probes. A slow SQL lookup before a
    // fast lookup must not compress the gap between two business calls.
    pub(super) async fn pace(&self) {
        if let Some(ms) = self.policy.min_start_interval_ms.filter(|n| *n > 0) {
            // Only the pacing lane is locked. No store lock survives a sleep.
            // Take capacity first so a backlog cannot start in one burst.
            let mut next = self.next_start.lock().await;
            while *next > Instant::now() {
                sleep_until(*next).await;
            }
            *next = Instant::now() + Duration::from_millis(ms);
        }
    }
}
