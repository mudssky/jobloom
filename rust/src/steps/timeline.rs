use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{MAX_RESULT_BYTES, MAX_STEPS, MAX_TOTAL_BYTES};
use crate::types::{optional_time, ordinal, timestamp, validate_phase};
use crate::{JobLoomError, Result};

/// Bounded Job timeline. No result, private key, token or Attempt ID.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobSteps {
    pub job_id: String,
    pub present: bool,
    pub steps: Vec<JobStep>,
}

/// Checkpoint metadata. Attempts are lifetime ordinals, not retry budgets.
/// The optional label is private until reviewed by the public adapter.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobStep {
    pub ordinal: usize,
    pub label: Option<String>,
    pub size_bytes: usize,
    #[serde(with = "ordinal")]
    pub committed_attempt: i64,
    #[serde(serialize_with = "timestamp")]
    pub committed_at: DateTime<Utc>,
    #[serde(
        default,
        serialize_with = "serialize_attempt",
        deserialize_with = "deserialize_attempt"
    )]
    pub reused_attempt: Option<i64>,
    #[serde(serialize_with = "optional_time")]
    pub reused_at: Option<DateTime<Utc>>,
}

fn serialize_attempt<S: Serializer>(
    value: &Option<i64>,
    ser: S,
) -> std::result::Result<S::Ok, S::Error> {
    match value {
        Some(n) => ordinal::serialize(n, ser),
        None => ser.serialize_none(),
    }
}

fn deserialize_attempt<'de, D: Deserializer<'de>>(
    de: D,
) -> std::result::Result<Option<i64>, D::Error> {
    #[derive(Deserialize)]
    struct Number(#[serde(with = "ordinal")] i64);
    Ok(Option::<Number>::deserialize(de)?.map(|n| n.0))
}

fn time_ok(at: DateTime<Utc>) -> bool {
    crate::backend::instant(at).is_ok_and(|t| t == at)
}

impl JobSteps {
    pub(crate) fn new(job_id: &str, rows: Option<Vec<JobStep>>) -> Result<Self> {
        let timeline = Self {
            job_id: job_id.into(),
            present: rows.is_some(),
            steps: rows.unwrap_or_default(),
        };
        timeline.check(job_id)?;
        Ok(timeline)
    }

    pub(crate) fn check(&self, job_id: &str) -> Result<()> {
        let bad = || JobLoomError::Internal("invalid step timeline".into());
        if self.job_id != job_id
            || self.steps.len() > MAX_STEPS
            || (!self.present && !self.steps.is_empty())
        {
            return Err(bad());
        }
        let mut total = 0;
        for (index, step) in self.steps.iter().enumerate() {
            if step.ordinal != index + 1
                || !(1..=MAX_RESULT_BYTES).contains(&step.size_bytes)
                || step.committed_attempt <= 0
                || !time_ok(step.committed_at)
                || step.reused_at.is_some() != step.reused_attempt.is_some()
                || step
                    .reused_attempt
                    .is_some_and(|n| n <= step.committed_attempt)
                || step.reused_at.is_some_and(|t| !time_ok(t))
                || step
                    .label
                    .as_deref()
                    .is_some_and(|v| validate_phase(v).is_err())
            {
                return Err(bad());
            }
            total += step.size_bytes;
        }
        if total > MAX_TOTAL_BYTES {
            return Err(bad());
        }
        Ok(())
    }
}
