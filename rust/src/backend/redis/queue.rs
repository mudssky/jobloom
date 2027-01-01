use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::{RedisBackend, wire};
use crate::{
    ClaimRequest, ClaimedJob, EnqueueOutcome, EnqueueRequest, Job, JobLease, OpsReader, QueueStore,
    Result,
};

#[async_trait]
impl QueueStore for RedisBackend {
    async fn enqueue(&self, req: EnqueueRequest) -> Result<EnqueueOutcome> {
        let req = req.normalized()?;
        if req.expires_at.is_some() || req.execution_timeout_ms.is_some() {
            self.require_governance()?;
        }
        // This is the only cross-authority decision. No operation that has
        // reached the Redis transport can return here, including a timeout.
        // A receipt might be reconciling a previously applied remote write.
        if req.disposable
            && req.submission_id.is_none()
            && let Some(local) = &self.local
            && self.remote.unreachable()
        {
            let store = local.store.lock().await;
            if self.remote.unreachable() {
                let outcome = store.enqueue(req).await?;
                local.record(&outcome.job);
                return Ok(outcome);
            }
        }
        self.remote.write("enqueue", wire::input(req)?).await
    }

    async fn enqueue_batch(&self, items: Vec<EnqueueRequest>) -> Result<Vec<Job>> {
        if items
            .iter()
            .any(|job| job.expires_at.is_some() || job.execution_timeout_ms.is_some())
        {
            self.require_governance()?;
        }
        let jobs = items
            .into_iter()
            .map(|req| wire::input(req.normalized()?))
            .collect::<Result<Vec<_>>>()?;
        self.remote
            .write("enqueue_batch", json!({"items": jobs}))
            .await
    }

    async fn claim(&self, req: ClaimRequest) -> Result<Vec<ClaimedJob>> {
        req.validate()?;
        // Never mix authorities in a single claim. During drain, eligible
        // local work gets the first free slots. Future local jobs do not
        // prevent healthy remote work from being picked up in the meantime.
        if let Some(local) = &self.local
            && self.serving_local()
        {
            let rows = local.store.lock().await.claim(req.clone()).await?;
            if !rows.is_empty() || self.remote.unreachable() {
                return Ok(rows);
            }
        }
        let args = json!({
            "worker_id": req.worker_id,
            "queue": req.queue,
            "limit": req.limit,
            "lease_duration_ms": req.lease_duration_ms,
            "accepted_job_types": req.accepted_job_types,
        });
        self.remote.write("claim", args).await
    }

    async fn heartbeat(
        &self,
        lease: &JobLease,
        lease_duration_ms: i64,
        phase: Option<String>,
    ) -> Result<()> {
        if let Some(local) = self.owner(&lease.job_id) {
            return local
                .store
                .lock()
                .await
                .heartbeat(lease, lease_duration_ms, phase)
                .await;
        }
        let mut args = json!(lease);
        args["lease_duration_ms"] = json!(lease_duration_ms);
        args["phase"] = json!(phase);
        self.remote.write("heartbeat", args).await
    }

    async fn complete(&self, lease: &JobLease, result_json: Option<Value>) -> Result<Job> {
        if let Some(local) = self.owner(&lease.job_id) {
            let store = local.store.lock().await;
            let job = store.complete(lease, result_json).await?;
            local.record(&job);
            return Ok(job);
        }
        let mut args = json!(lease);
        args["result_json"] = json!(result_json.as_ref().map(Value::to_string));
        self.remote.write("complete", args).await
    }

    async fn fail_or_retry(
        &self,
        lease: &JobLease,
        error_code: Option<String>,
        error_message: String,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<Job> {
        if let Some(local) = self.owner(&lease.job_id) {
            let store = local.store.lock().await;
            let job = store
                .fail_or_retry(lease, error_code, error_message, retry_at)
                .await?;
            local.record(&job);
            return Ok(job);
        }
        let mut args = json!(lease);
        args["error_code"] = json!(error_code);
        args["error_message"] = json!(error_message);
        args["retry_at"] = json!(wire::millis(retry_at)?);
        self.remote.write("fail_or_retry", args).await
    }

    async fn rescue_expired_leases(&self) -> Result<Vec<String>> {
        let mut rescued = Vec::new();
        if let Some(local) = &self.local
            && self.serving_local()
        {
            let store = local.store.lock().await;
            rescued = store.rescue_expired_leases().await?;
            for id in &rescued {
                local.record(&store.get_job(id).await?);
            }
            if self.remote.unreachable() {
                return Ok(rescued);
            }
        }
        rescued.extend(self.rescue("rescue_expired_leases").await?);
        Ok(rescued)
    }

    async fn retry_dead_job(&self, job_id: &str) -> Result<Job> {
        if let Some(local) = self.owner(job_id) {
            let store = local.store.lock().await;
            let job = store.retry_dead_job(job_id).await?;
            local.record(&job);
            return Ok(job);
        }
        self.remote
            .write("retry_dead_job", json!({"job_id": job_id}))
            .await
    }

    async fn cancel_job(&self, job_id: &str) -> Result<Job> {
        if let Some(local) = self.owner(job_id) {
            let store = local.store.lock().await;
            let job = store.cancel_job(job_id).await?;
            local.record(&job);
            return Ok(job);
        }
        self.remote
            .write("cancel_job", json!({"job_id": job_id}))
            .await
    }
}

impl RedisBackend {
    /// Bound each script and the work per reconciler pass. A full pass
    /// leaves any further expirations for the next reconciliation.
    pub(super) async fn rescue(&self, operation: &str) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        for _ in 0..16 {
            let page: Vec<String> = self
                .remote
                .write(
                    operation,
                    json!({"limit": 256, "history_limit": self.history_limit}),
                )
                .await?;
            let count = page.len();
            ids.extend(page);
            if count < 256 {
                break;
            }
        }
        Ok(ids)
    }
}
