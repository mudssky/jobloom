//! load_step can update the reuse receipt, so both owner operations must
//! use the uncertain-write path. Never try a local fallback generation.
use super::RedisBackend;
use crate::{JobLease, Result, StepStore, steps};
use async_trait::async_trait;
use serde_json::json;

impl RedisBackend {
    pub(super) fn require_steps(&self) -> Result<()> {
        if self.local.is_some() {
            return Err(steps::unavailable());
        }
        Ok(())
    }
}

#[async_trait]
impl StepStore for RedisBackend {
    async fn load_step(&self, lease: &JobLease, key: &str) -> Result<Option<String>> {
        self.require_steps()?;
        steps::validate(key, None)?;
        let mut args = json!(lease);
        args["step_key"] = json!(key);
        let value: Option<String> = self.remote.write("load_step", args).await?;
        if let Some(raw) = &value {
            steps::check_stored(raw)?;
        }
        Ok(value)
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
        let mut args = json!(lease);
        args["step_key"] = json!(key);
        args["result_json"] = json!(result_json);
        if let Some(label) = label {
            args["label"] = json!(label);
        }
        self.remote.write("commit_step", args).await
    }
}
