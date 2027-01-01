//! A step is private to one Job. The store owns fencing and the receipt;
//! this module only coordinates lazy handler work and validates the codec.
mod codec;
mod timeline;
pub use timeline::{JobStep, JobSteps};

use std::collections::HashSet;
use std::future::Future;
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    Attempt, AttemptStatus, CancellationToken, JobContext, JobLease, JobLoomError, Result, invalid,
};

const MAX_STEPS: usize = 32;
const MAX_RESULT_BYTES: usize = 4096;
const MAX_TOTAL_BYTES: usize = 16384;

/// Optional, indivisible capability for private, lease-bound checkpoints.
/// Never expose these operations through an Ops reader.
#[async_trait]
pub trait StepStore: Send + Sync {
    /// Validate the active proof and record later reuse. A miss is None;
    /// a saved JSON null is Some("null"). Preserve the original bytes.
    async fn load_step(&self, lease: &JobLease, key: &str) -> Result<Option<String>>;
    /// Insert or confirm identical bytes and label under the same proof.
    /// A lost acknowledgement must surface as outcome_unknown, not a retry.
    async fn commit_step(
        &self,
        lease: &JobLease,
        key: &str,
        result_json: &str,
        label: Option<&str>,
    ) -> Result<()>;
}

pub(crate) fn unavailable() -> JobLoomError {
    JobLoomError::BackendUnavailable("step storage unavailable".into())
}

pub(crate) fn conflict() -> JobLoomError {
    JobLoomError::InvalidStateTransition("incompatible or conflicting step".into())
}

pub(crate) fn validate(key: &str, label: Option<&str>) -> Result<()> {
    let Some((name, version)) = key.split_once("@v") else {
        return Err(invalid("invalid step key"));
    };
    if !(1..=48).contains(&name.len())
        || !name.as_bytes()[0].is_ascii_alphabetic()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        || !(1..=9).contains(&version.len())
        || version.starts_with('0')
        || !version.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(invalid("invalid step key"));
    }
    if let Some(label) = label {
        crate::types::validate_phase(label)?;
        if label == key {
            return Err(invalid("step label must not expose its key"));
        }
    }
    Ok(())
}

pub(crate) fn validate_commit(key: &str, raw: &str, label: Option<&str>) -> Result<()> {
    validate(key, label)?;
    codec::check(raw)
}

pub(crate) fn check_stored(raw: &str) -> Result<()> {
    codec::check(raw).map_err(|_| conflict())
}

pub(crate) fn capacity(count: usize, bytes: usize, added: usize) -> Result<usize> {
    if count >= MAX_STEPS || bytes > MAX_TOTAL_BYTES.saturating_sub(added) {
        return Err(JobLoomError::InvalidStateTransition(
            "step capacity exhausted".into(),
        ));
    }
    Ok(count + 1)
}

pub(crate) fn attempt_no(
    lease: &JobLease,
    attempt: Option<&Attempt>,
    now: DateTime<Utc>,
) -> Result<i64> {
    let attempt = attempt
        .filter(|a| {
            a.job_id == lease.job_id
                && a.id == lease.attempt_id
                && a.fencing_token == lease.fencing_token
                && a.status == AttemptStatus::Running
                && a.execution_deadline.is_none_or(|end| now < end)
        })
        .ok_or_else(|| JobLoomError::FencingMismatch {
            job_id: lease.job_id.clone(),
        })?;
    if attempt.attempt_no <= 0 {
        return Err(conflict());
    }
    Ok(attempt.attempt_no)
}

/// One allocation per execution, shared by every context clone. Never trust
/// mutable public identity fields, or keep a mutex locked while awaiting.
pub(crate) struct ExecutionScope {
    pub(crate) lease: JobLease,
    pub(crate) cancellation: CancellationToken,
    active: Mutex<HashSet<String>>,
    pub(crate) last_phase: Mutex<Option<(String, std::time::Instant)>>,
}

impl ExecutionScope {
    pub(crate) fn new(lease: JobLease, cancellation: CancellationToken) -> Self {
        Self {
            lease,
            cancellation,
            active: Mutex::default(),
            last_phase: Mutex::default(),
        }
    }

    fn enter<'a>(&'a self, key: &'a str) -> Result<Guard<'a>> {
        if !self
            .active
            .lock()
            .expect("step guard poisoned")
            .insert(key.into())
        {
            return Err(conflict());
        }
        Ok(Guard { scope: self, key })
    }
}

struct Guard<'a> {
    scope: &'a ExecutionScope,
    key: &'a str,
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.scope
            .active
            .lock()
            .expect("step guard poisoned")
            .remove(self.key);
    }
}

impl JobContext {
    /// Execute lazy work only after an authoritative miss for this Job.
    /// Change the key version when input, meaning or result type changes.
    /// Only committed successes are reused. External effects still require
    /// idempotency if the process crashes before commit. Never save secrets.
    ///
    /// ```
    /// # async fn example(ctx: jobloom::JobContext) -> jobloom::Result<()> {
    /// let value: i64 = ctx.step("count@v1", || async { Ok(42) }).await?;
    /// # Ok(()) }
    /// ```
    pub async fn step<T, F, Fut>(&self, key: &str, work: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.run_step(key, None, work).await
    }

    /// As [Self::step], with a separate reviewed display label. Ops still
    /// hides it unless the host has explicitly allowlisted the label.
    pub async fn step_with_label<T, F, Fut>(&self, key: &str, label: &str, work: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.run_step(key, Some(label), work).await
    }

    async fn run_step<T, F, Fut>(&self, key: &str, label: Option<&str>, work: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + 'static,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        validate(key, label)?;
        let scope = &self.scope;
        let lease = &scope.lease;
        let lost = || JobLoomError::FencingMismatch {
            job_id: lease.job_id.clone(),
        };
        if scope.cancellation.is_cancelled() {
            return Err(lost());
        }
        let _guard = scope.enter(key)?;
        let read_error = |error| JobLoomError::StepStorage {
            source: Box::new(error),
            committing: false,
        };
        let store = self
            .backend
            .step_store()
            .ok_or_else(|| read_error(unavailable()))?;
        let execute = async {
            if let Some(raw) = store.load_step(lease, key).await.map_err(read_error)? {
                return codec::decode(&raw).map_err(read_error);
            }
            if scope.cancellation.is_cancelled() {
                return Err(lost());
            }
            let value = work().await?;
            let raw = codec::encode(&value)?;
            if scope.cancellation.is_cancelled() {
                return Err(lost());
            }
            store
                .commit_step(lease, key, &raw, label)
                .await
                .map_err(|error| JobLoomError::StepStorage {
                    source: Box::new(error),
                    committing: true,
                })?;
            Ok(value)
        };
        tokio::select! {
            biased;
            () = scope.cancellation.cancelled() => Err(lost()),
            result = execute => result,
        }
    }
}
