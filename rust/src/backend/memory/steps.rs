use super::{Instant, MemoryBackend, MemoryState};
use crate::{JobLease, JobStep, Result, StepStore, steps};
use async_trait::async_trait;

pub(super) struct Checkpoint {
    key: String,
    result: String,
    pub(super) metadata: JobStep,
}

impl MemoryState {
    fn step_owner(&self, lease: &JobLease, now: Instant) -> Result<i64> {
        self.job(&lease.job_id)?.check_lease(lease, now)?;
        let attempt = self
            .attempts
            .get(&lease.job_id)
            .and_then(|rows| rows.last());
        steps::attempt_no(lease, attempt, now)
    }
}

impl MemoryBackend {
    pub(super) fn require_steps(&self) -> Result<()> {
        if self.degraded_reason.is_some() {
            return Err(steps::unavailable());
        }
        Ok(())
    }
}

#[async_trait]
impl StepStore for MemoryBackend {
    async fn load_step(&self, lease: &JobLease, key: &str) -> Result<Option<String>> {
        self.require_steps()?;
        steps::validate(key, None)?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let number = state.step_owner(lease, now)?;
        let Some(row) = state
            .steps
            .get_mut(&lease.job_id)
            .and_then(|rows| rows.iter_mut().find(|row| row.key == key))
        else {
            return Ok(None);
        };
        steps::check_stored(&row.result)?;
        let metadata = &mut row.metadata;
        let previous = metadata
            .reused_attempt
            .unwrap_or(metadata.committed_attempt);
        if number < previous {
            return Err(steps::conflict());
        }
        if number > previous {
            metadata.reused_attempt = Some(number);
            metadata.reused_at = Some(now);
        }
        Ok(Some(row.result.clone()))
    }

    async fn commit_step(
        &self,
        lease: &JobLease,
        key: &str,
        result_json: &str,
        label: Option<&str>,
    ) -> Result<()> {
        self.require_steps()?;
        steps::validate_commit(key, result_json, label)?;
        let mut state = self.lock()?;
        let now = self.current_time();
        let number = state.step_owner(lease, now)?;
        let rows = state.steps.entry(lease.job_id.clone()).or_default();
        if let Some(row) = rows.iter().find(|row| row.key == key) {
            if row.result != result_json || row.metadata.label.as_deref() != label {
                return Err(steps::conflict());
            }
            return Ok(());
        }
        let used = rows.iter().map(|row| row.metadata.size_bytes).sum();
        let ordinal = steps::capacity(rows.len(), used, result_json.len())?;
        rows.push(Checkpoint {
            key: key.into(),
            result: result_json.into(),
            metadata: JobStep {
                ordinal,
                label: label.map(str::to_owned),
                size_bytes: result_json.len(),
                committed_attempt: number,
                committed_at: now,
                reused_attempt: None,
                reused_at: None,
            },
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ClaimRequest, EnqueueRequest, QueueStore, RetentionPolicy, RetentionStore, RunStore,
        SubmitRunItem, SubmitRunRequest,
    };
    use serde_json::json;

    #[tokio::test]
    async fn cleanup_drops_private_rows_not_just_their_public_view() {
        let db = MemoryBackend::new();
        db.enqueue(EnqueueRequest::new("fetch", json!({})))
            .await
            .unwrap();
        db.submit_run(SubmitRunRequest::new(
            "fetch",
            vec![SubmitRunItem::new(json!({}))],
        ))
        .await
        .unwrap();
        for _ in 0..2 {
            let owner = db
                .claim(ClaimRequest::new("worker"))
                .await
                .unwrap()
                .pop()
                .unwrap();
            db.commit_step(&owner.lease(), "saved@v1", "null", None)
                .await
                .unwrap();
            db.complete(&owner.lease(), None).await.unwrap();
        }
        assert_eq!(db.lock().unwrap().steps.len(), 2);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        db.cleanup(RetentionPolicy {
            jobs_ms: 1,
            ..Default::default()
        })
        .await
        .unwrap();
        assert!(db.lock().unwrap().steps.is_empty());
    }
}
