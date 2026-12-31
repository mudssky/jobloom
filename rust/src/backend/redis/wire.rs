//! Redis Lua traffic is deliberately not the Ops DTO representation.
//! Business JSON is text: cjson must never reinterpret an empty array,
//! a large application identifier, or fields such as a nested "created_at".

use chrono::{DateTime, SecondsFormat, Utc};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::backend::{instant, invalid};
use crate::{
    Attempt, ClaimedJob, EnqueueOutcome, EnqueueRequest, Job, JobLoomError, LeaderGuard, Page,
    QueueStats, Result, Run, ScheduleRun, ScheduleState,
};

pub(super) fn id() -> String {
    Uuid::new_v4().to_string()
}

pub(super) fn millis(at: Option<DateTime<Utc>>) -> Result<Option<i64>> {
    at.map(|time| instant(time).map(|dt| dt.timestamp_millis()))
        .transpose()
}

pub(super) fn input(req: EnqueueRequest) -> Result<Value> {
    Ok(json!({
        "id": id(), "queue": req.queue, "job_type": req.job_type,
        "payload_json": req.payload_json.to_string(),
        "priority": req.priority, "max_attempts": req.max_attempts,
        "dedup_key": req.dedup_key, "item_key": req.item_key, "submission_id": req.submission_id,
        "trace_parent": req.trace_parent, "cache_key": req.cache_key, "run_at": millis(req.run_at)?,
    }))
}

pub(super) fn paged(page: &Page, mut args: Value) -> Result<Value> {
    page.validate()?;
    args["limit"] = json!(page.limit);
    if let Some(cursor) = &page.before {
        // The public cursor accepts signed UTC dates, whereas this layout
        // has only nonnegative 14-digit scores. For an earlier boundary use
        // a byte below any valid ID; a later boundary imposes no filter.
        if cursor.before_ms < 0 {
            args["before_ms"] = json!(0);
            args["before_id"] = json!(" ");
        } else if cursor.before_ms <= 99_999_999_999_999 {
            args["before_ms"] = json!(cursor.before_ms);
            args["before_id"] = json!(cursor.before_id);
        }
    }
    Ok(args)
}

pub(super) fn domain_error(code: &str, args: &Value) -> JobLoomError {
    // Echo only the relevant caller-owned identity to the SDK. The public
    // adapter must independently project the stable code to a safe message.
    let key = ["job_id", "schedule_id", "source_run_id", "run_id", "id"]
        .iter()
        .find_map(|name| args[*name].as_str())
        .unwrap_or("resource");
    match code {
        "not_found" => JobLoomError::NotFound(key.into()),
        "already_exists" => JobLoomError::AlreadyExists(key.into()),
        "fencing_mismatch" => JobLoomError::FencingMismatch { job_id: key.into() },
        "schedule_already_running" => JobLoomError::ScheduleAlreadyRunning(key.into()),
        "invalid_state_transition" => JobLoomError::InvalidStateTransition(key.into()),
        "invalid_argument" => invalid("invalid Redis command arguments"),
        "outcome_unknown" => JobLoomError::OutcomeUnknown,
        _ => JobLoomError::Internal("Redis command failed".into()),
    }
}

pub(super) fn malformed() -> JobLoomError {
    JobLoomError::Internal("malformed Redis response".into())
}

fn deserialize<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| malformed())
}

pub(super) fn parse_time(ms: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(ms)
        .filter(|_| (0..=99_999_999_999_999).contains(&ms))
        .ok_or_else(malformed)
}

/// Convert just the top-level storage columns. Never recurse through a
/// payload; field names inside it have no meaning to the storage layer.
fn row<T: DeserializeOwned>(mut data: Value) -> Result<T> {
    let object = data.as_object_mut().ok_or_else(malformed)?;
    for column in [
        "created_at",
        "updated_at",
        "started_at",
        "finished_at",
        "locked_until",
        "run_at",
        "scheduled_for",
        "next_run_at",
        "last_run_at",
        "expires_at",
    ] {
        if let Some(field) = object.get_mut(column)
            && !field.is_null()
        {
            let stamp = parse_time(field.as_i64().ok_or_else(malformed)?)?;
            *field = Value::String(stamp.to_rfc3339_opts(SecondsFormat::Millis, true));
        }
    }
    deserialize(data)
}

fn business_json(data: &mut Value, name: &str) -> Result<Option<Value>> {
    let raw = data.get_mut(name).map(Value::take).unwrap_or(Value::Null);
    match raw {
        Value::Null => Ok(None),
        Value::String(text) => serde_json::from_str(&text)
            .map(Some)
            .map_err(|_| malformed()),
        _ => Err(malformed()),
    }
}

/// Decode all typed replies under the transport's write-uncertainty boundary.
pub(super) trait Reply: Sized {
    fn decode(data: Value) -> Result<Self>;
}

impl Reply for Job {
    fn decode(mut data: Value) -> Result<Self> {
        data["payload_json"] = business_json(&mut data, "payload_json")?.ok_or_else(malformed)?;
        let result = business_json(&mut data, "result_json")?;
        let mut job: Job = row(data)?;
        // Some(JSON null) is distinct from a missing result column.
        job.result_json = result;
        Ok(job)
    }
}

impl Reply for Attempt {
    fn decode(mut data: Value) -> Result<Self> {
        let result = business_json(&mut data, "result_json")?;
        let mut attempt: Attempt = row(data)?;
        attempt.result_json = result;
        Ok(attempt)
    }
}

impl Reply for Run {
    fn decode(mut data: Value) -> Result<Self> {
        let metadata = business_json(&mut data, "metadata_json")?;
        let mut run: Run = row(data)?;
        run.metadata_json = metadata;
        Ok(run)
    }
}

impl Reply for ClaimedJob {
    fn decode(mut data: Value) -> Result<Self> {
        let obj = data.as_object_mut().ok_or_else(malformed)?;
        let job = Job::decode(obj.remove("job").ok_or_else(malformed)?)?;
        let attempt = Attempt::decode(obj.remove("attempt").ok_or_else(malformed)?)?;
        if job.id != attempt.job_id
            || job.active_attempt_id.as_ref() != Some(&attempt.id)
            || job.fencing_token != attempt.fencing_token
        {
            return Err(malformed());
        }
        Ok(Self { job, attempt })
    }
}

impl Reply for EnqueueOutcome {
    fn decode(mut data: Value) -> Result<Self> {
        let job = data
            .as_object_mut()
            .and_then(|obj| obj.remove("job"))
            .ok_or_else(malformed)?;
        Ok(Self {
            job: Job::decode(job)?,
            deduplicated: data["deduplicated"].as_bool().ok_or_else(malformed)?,
            priority_bumped: data["priority_bumped"].as_bool().ok_or_else(malformed)?,
        })
    }
}

impl Reply for ScheduleRun {
    fn decode(data: Value) -> Result<Self> {
        row(data)
    }
}
impl Reply for ScheduleState {
    fn decode(data: Value) -> Result<Self> {
        row(data)
    }
}
impl Reply for LeaderGuard {
    fn decode(data: Value) -> Result<Self> {
        row(data)
    }
}
impl Reply for QueueStats {
    fn decode(data: Value) -> Result<Self> {
        deserialize(data)
    }
}
impl Reply for crate::CleanupReport {
    fn decode(data: Value) -> Result<Self> {
        let counts: Self = deserialize(data)?;
        if counts.jobs > 1024 + 64
            || counts.runs > 64
            || counts.schedule_runs > 64
            || counts.runs > counts.jobs
        {
            return Err(malformed());
        }
        Ok(counts)
    }
}
impl Reply for String {
    fn decode(data: Value) -> Result<Self> {
        deserialize(data)
    }
}
impl Reply for bool {
    fn decode(data: Value) -> Result<Self> {
        deserialize(data)
    }
}
impl Reply for () {
    fn decode(data: Value) -> Result<Self> {
        if data == Value::Bool(true) {
            Ok(())
        } else {
            Err(malformed())
        }
    }
}
impl Reply for DateTime<Utc> {
    fn decode(data: Value) -> Result<Self> {
        parse_time(data.as_i64().ok_or_else(malformed)?)
    }
}
impl<T: Reply> Reply for Option<T> {
    fn decode(data: Value) -> Result<Self> {
        if data.is_null() {
            Ok(None)
        } else {
            T::decode(data).map(Some)
        }
    }
}
impl<T: Reply> Reply for Vec<T> {
    fn decode(data: Value) -> Result<Self> {
        let Value::Array(rows) = data else {
            return Err(malformed());
        };
        rows.into_iter().map(T::decode).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn business_fields_avoid_lua_number_and_timestamp_coercion() {
        let raw = json!({
            "id":"j","queue":"q","job_type":"fetch","priority":0,"status":"completed",
            "attempts":1,"max_attempts":3,"fencing_token":"9007199254740993",
            "payload_json": r#"{"created_at":0,"n":9007199254740993,"empty":[]}"#,
            "result_json":"null","run_at":1,"created_at":0,"updated_at":2,
        });
        let job = Job::decode(raw).unwrap();
        assert_eq!(job.fencing_token, 9_007_199_254_740_993);
        assert_eq!(
            job.payload_json,
            json!({"created_at":0,"n":9_007_199_254_740_993_i64,"empty":[]})
        );
        assert_eq!(job.result_json, Some(Value::Null));
        assert_eq!(job.run_at.timestamp_millis(), 1);
        assert!(Job::decode(json!(true)).is_err());
        assert!(ClaimedJob::decode(json!({})).is_err());
    }
}
