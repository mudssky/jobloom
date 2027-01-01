//! Explicit allowlists for **both** reads and mutation responses. Storage
//! structs contain private data and must not be serialized through Ops.
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, SecondsFormat, Utc};
use http::StatusCode;
use serde_json::{Value, json};

use super::OpsService;
use crate::{
    Attempt, BackendMode, HealthSnapshot, Job, JobLoomError, QueueStats, Run, ScheduleRun,
    ScheduleState, Worker,
};

fn stamp(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub(super) fn health(s: HealthSnapshot) -> Value {
    let fallback = s.backend_mode == BackendMode::RedisMemoryFallback;
    let reason = if fallback {
        Some("local memory fallback")
    } else if s.degraded {
        Some("backend degraded")
    } else {
        None
    };
    json!({
        "service_name":s.service_name,"instance_id":s.instance_id,
        "backend_mode":s.backend_mode,"degraded":fallback||s.degraded,"degraded_reason":reason,
        "leadership":s.leadership,"spec_version":"v1","timestamp":stamp(s.timestamp)
    })
}

pub(super) fn stats(s: &QueueStats) -> Value {
    json!({"queue":s.queue,"pending":s.pending,"running":s.running,"retry_wait":s.retry_wait,
        "completed":s.completed,"dead":s.dead,"cancelled":s.cancelled})
}

pub(super) fn worker(w: &Worker) -> Value {
    json!({
        "worker_id": w.worker_id,
        "service_name": w.service_name,
        "queues": w.queues,
        "job_types": w.job_types,
        "concurrency": w.concurrency,
        "status": w.status,
        "started_at": stamp(w.started_at),
        "last_heartbeat_at": stamp(w.last_heartbeat_at),
        "expires_at": stamp(w.expires_at),
    })
}

impl OpsService {
    fn public_label<'a>(&self, value: &'a Option<String>) -> Option<&'a str> {
        value.as_deref().filter(|v| self.labels.contains(*v))
    }

    pub(super) fn dead(&self, j: &Job) -> Value {
        let mut row = json!({
            "id":j.id,"queue":j.queue,"job_type":j.job_type,
            "finished_at":j.finished_at.map(stamp),"fencing_token":j.fencing_token.to_string()
        });
        if let Some(code) = self.public_label(&j.last_error_code) {
            row["last_error_code"] = json!(code);
        }
        row
    }

    pub(super) fn job(&self, j: &Job) -> Value {
        json!({
            "id":j.id,"run_id":j.run_id,"queue":j.queue,"job_type":j.job_type,
            "priority":j.priority,"status":j.status,"phase":self.public_label(&j.phase),
            "attempts":j.attempts,"max_attempts":j.max_attempts,"fencing_token":j.fencing_token.to_string(),
            "last_error_code":self.public_label(&j.last_error_code),
            "created_at":stamp(j.created_at),"run_at":stamp(j.run_at),
            "started_at":j.started_at.map(stamp),"finished_at":j.finished_at.map(stamp)
        })
    }

    pub(super) fn attempt(&self, a: &Attempt) -> Value {
        json!({
            "id":a.id,"job_id":a.job_id,"attempt_no":a.attempt_no.to_string(),
            "fencing_token":a.fencing_token.to_string(),"status":a.status,
            "phase":self.public_label(&a.phase),"error_code":self.public_label(&a.error_code),
            "started_at":stamp(a.started_at),"finished_at":a.finished_at.map(stamp)
        })
    }
}

pub(super) fn pause(row: &crate::QueuePause) -> Value {
    let mut out = json!({"id":row.id, "queue":row.queue, "paused_at":stamp(row.paused_at)});
    if let Some(kind) = &row.job_type {
        out["job_type"] = json!(kind);
    }
    out
}

pub(super) fn pause_state(row: &crate::QueuePauseState) -> Value {
    let mut out = json!({"queue":row.queue, "paused":row.paused});
    if let Some(kind) = &row.job_type {
        out["job_type"] = json!(kind);
    }
    out
}

pub(super) fn retry_result(id: String, result: crate::Result<()>) -> Value {
    match result {
        Ok(()) => json!({"id":id,"ok":true}),
        Err(error) => json!({"id":id,"ok":false,"error":problem(&error).1}),
    }
}

pub(super) fn run(r: &Run) -> Value {
    json!({
        "id":r.id,"task_type":r.task_type,"queue":r.queue,"status":r.status,
        "control_status":r.control_status,"parent_run_id":r.parent_run_id,"rerun_kind":r.rerun_kind,
        "run_concurrency":r.run_concurrency,"total_items":r.total_items,
        "completed_items":r.completed_items,"failed_items":r.failed_items,
        "cancelled_items":r.cancelled_items,"running_items":r.running_items,
        "created_at":stamp(r.created_at),"started_at":r.started_at.map(stamp),"finished_at":r.finished_at.map(stamp)
    })
}

pub(super) fn schedule(s: &ScheduleState) -> Value {
    let def = &s.def;
    json!({
        "id":def.id,"name":def.name,"cron_expr":def.cron_expr,"interval_seconds":def.interval_seconds,
        "timezone":def.timezone,"mode":def.mode,"allow_concurrent":def.allow_concurrent,
        "enabled":s.enabled,"paused":s.paused,"running_run_id":s.running_run_id,
        "next_run_at":s.next_run_at.map(stamp),"last_run_at":s.last_run_at.map(stamp),
        "last_status":s.last_status,"last_duration_ms":s.last_duration_ms,
        "consecutive_failures":s.consecutive_failures
    })
}

pub(super) fn execution(r: &ScheduleRun) -> Value {
    json!({
        "id":r.id,"schedule_id":r.schedule_id,"instance_id":r.instance_id,
        "trigger_source":r.trigger_source,"status":r.status,"scheduled_for":r.scheduled_for.map(stamp),
        "started_at":stamp(r.started_at),"finished_at":r.finished_at.map(stamp),"duration_ms":r.duration_ms
    })
}

// The lookahead row is evidence of a next page, never the boundary itself.
pub(super) fn config(entry: &crate::ConfigEntry) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("scope_type".into(), json!(entry.scope_type));
    map.insert("scope_id".into(), json!(entry.scope_id));
    map.insert("namespace".into(), json!(entry.namespace));
    map.insert("config".into(), entry.config_json.clone());
    map.insert("revision".into(), json!(entry.revision));
    if let Some(ref by) = entry.updated_by {
        map.insert("updated_by".into(), json!(by));
    }
    map.insert("updated_at".into(), json!(stamp(entry.updated_at)));
    Value::Object(map)
}

pub(super) fn config_schema(schema: &crate::ConfigSchema) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("namespace".into(), json!(schema.namespace));
    map.insert("schema".into(), schema.schema_json.clone());
    if let Some(ref desc) = schema.description {
        map.insert("description".into(), json!(desc));
    }
    map.insert("updated_at".into(), json!(stamp(schema.updated_at)));
    Value::Object(map)
}

pub(super) fn page<T>(
    name: &str,
    fetch: usize,
    rows: &[T],
    key: fn(&T) -> (DateTime<Utc>, &str),
    project: impl Fn(&T) -> Value,
) -> Value {
    let count = fetch - 1;
    let mut result = json!({(name):rows.iter().take(count).map(project).collect::<Vec<_>>()});
    if rows.len() > count {
        let (time, id) = key(&rows[count - 1]);
        let token = format!("{}:{}", time.timestamp_millis(), id);
        result["next_cursor"] = Value::String(URL_SAFE_NO_PAD.encode(token));
    }
    result
}

// Never reflect user input, raw driver diagnostics or a handler error. This
// mapping applies identically to single-resource responses and batch items.
pub(super) fn problem(error: &JobLoomError) -> (StatusCode, Value) {
    use JobLoomError::*;
    use http::StatusCode as S;
    let (status, message) = match error {
        NotFound(_) => (S::NOT_FOUND, "resource not found"),
        AlreadyExists(_) => (S::CONFLICT, "resource already exists"),
        FencingMismatch { .. } => (S::CONFLICT, "fencing token or active attempt mismatch"),
        ScheduleAlreadyRunning(_) => (S::CONFLICT, "schedule is already running"),
        InvalidStateTransition(_) => (S::CONFLICT, "invalid state transition"),
        RateLimited(_) => (S::TOO_MANY_REQUESTS, "rate limit exceeded"),
        BackendUnavailable(_) | SqliteBusy { .. } => {
            (S::SERVICE_UNAVAILABLE, "backend unavailable")
        }
        OutcomeUnknown => (S::SERVICE_UNAVAILABLE, "write outcome unknown"),
        RegistryNotConfigured(_) => (S::SERVICE_UNAVAILABLE, "handler registry not configured"),
        Unauthorized => (S::UNAUTHORIZED, "authentication required"),
        Forbidden => (S::FORBIDDEN, "operation forbidden"),
        InvalidArgument(_) | Serialization(_) => (S::BAD_REQUEST, "invalid argument"),
        Internal(_) => (S::INTERNAL_SERVER_ERROR, "internal error"),
    };
    (status, json!({"code":error.code(),"message":message}))
}
