//! Input parsing for both Tower and Axum. Interpret paths and cursors once.
use std::collections::{HashMap, HashSet};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use http::{Method, Uri};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, de::DeserializeOwned};

use super::Permission;
use crate::backend::invalid;
use crate::{
    ConfigFilter, ConfigScopeType, Cursor, JobFilter, JobLoomError, Page, Result, RunFilter,
    UpsertConfigRequest, WorkerFilter,
};

pub(super) enum Route<'a> {
    Health,
    Stats,
    Schedules,
    Definitions,
    Deliveries(&'a str),
    Finishes(&'a str),
    Declare,
    SetPaused,
    Unregister,
    Dispatch,
    Workers,
    Configs,
    ConfigSchemas,
    UpsertConfig,
    DeleteConfig,
    History(&'a str),
    Jobs,
    Attempts(&'a str),
    Steps(&'a str),
    Runs,
    RunNow(&'a str),
    PauseSchedule(&'a str),
    ResumeSchedule(&'a str),
    PauseRun(&'a str),
    ResumeRun(&'a str),
    CancelRun(&'a str),
    RerunFailed(&'a str),
    CloneRun(&'a str),
    RetryJob(&'a str),
    RetryBatch,
    Pauses,
    PauseClaims,
    ResumeClaims,
    Dead,
    Replay,
    Expire,
    CancelJob(&'a str),
}

impl<'a> Route<'a> {
    pub(super) fn parse(method: &Method, uri: &'a Uri) -> Result<Self> {
        let Some(path) = uri.path().strip_prefix("/api/v1/") else {
            return Err(JobLoomError::NotFound("route".into()));
        };
        let mut parts = path.split('/');
        let (resource, id, action) = (parts.next().unwrap_or(""), parts.next(), parts.next());
        if parts.next().is_some() {
            return Err(JobLoomError::NotFound("route".into()));
        }
        Ok(match (method, resource, id, action) {
            (&Method::GET, "health", None, None) => Self::Health,
            (&Method::GET, "queues", Some("stats"), None) => Self::Stats,
            (&Method::GET, "queues", Some("pauses"), None) => Self::Pauses,
            (&Method::POST, "queues", Some("pause"), None) => Self::PauseClaims,
            (&Method::POST, "queues", Some("resume"), None) => Self::ResumeClaims,
            (&Method::GET, "jobs", Some("dead"), None) => Self::Dead,
            (&Method::POST, "jobs", Some("replay"), None) => Self::Replay,
            (&Method::POST, "maintenance", Some("expire"), None) => Self::Expire,
            (&Method::GET, "schedules", None, None) => Self::Schedules,
            (&Method::GET, "schedules", Some("definitions"), None) => Self::Definitions,
            (&Method::GET, "schedules", Some(id), Some("deliveries")) => Self::Deliveries(id),
            (&Method::GET, "runs", Some(id), Some("finishes")) => Self::Finishes(id),
            (&Method::POST, "schedules", Some("declare"), None) => Self::Declare,
            (&Method::POST, "schedules", Some("set-paused"), None) => Self::SetPaused,
            (&Method::POST, "schedules", Some("unregister"), None) => Self::Unregister,
            (&Method::POST, "schedules", Some("dispatch"), None) => Self::Dispatch,
            (&Method::GET, "workers", None, None) => Self::Workers,
            (&Method::GET, "configs", None, None) => Self::Configs,
            (&Method::GET, "config-schemas", None, None) => Self::ConfigSchemas,
            (&Method::POST, "configs", None, None) => Self::UpsertConfig,
            (&Method::POST, "configs", Some("delete"), None) => Self::DeleteConfig,
            (&Method::GET, "schedules", Some(id), Some("runs")) => Self::History(id),
            (&Method::GET, "jobs", None, None) => Self::Jobs,
            (&Method::GET, "jobs", Some(id), Some("steps")) => Self::Steps(id),
            (&Method::GET, "jobs", Some(id), Some("attempts")) => Self::Attempts(id),
            (&Method::GET, "runs", None, None) => Self::Runs,
            (&Method::POST, "schedules", Some(id), Some("run")) => Self::RunNow(id),
            (&Method::POST, "schedules", Some(id), Some("pause")) => Self::PauseSchedule(id),
            (&Method::POST, "schedules", Some(id), Some("resume")) => Self::ResumeSchedule(id),
            (&Method::POST, "runs", Some(id), Some("pause")) => Self::PauseRun(id),
            (&Method::POST, "runs", Some(id), Some("resume")) => Self::ResumeRun(id),
            (&Method::POST, "runs", Some(id), Some("cancel")) => Self::CancelRun(id),
            (&Method::POST, "runs", Some(id), Some("rerun-failed")) => Self::RerunFailed(id),
            (&Method::POST, "runs", Some(id), Some("clone")) => Self::CloneRun(id),
            (&Method::POST, "jobs", Some(id), Some("retry")) => Self::RetryJob(id),
            (&Method::POST, "jobs", Some("retry-batch"), None) => Self::RetryBatch,
            (&Method::POST, "jobs", Some(id), Some("cancel")) => Self::CancelJob(id),
            _ => return Err(JobLoomError::NotFound("route".into())),
        })
    }

    pub(super) fn permission(&self) -> Permission {
        match self {
            Self::Health
            | Self::Stats
            | Self::Dead
            | Self::Pauses
            | Self::Schedules
            | Self::Definitions
            | Self::Deliveries(_)
            | Self::Finishes(_)
            | Self::Workers
            | Self::Configs
            | Self::ConfigSchemas
            | Self::History(_)
            | Self::Jobs
            | Self::Steps(_)
            | Self::Attempts(_)
            | Self::Runs => Permission::Read,
            Self::Expire => Permission::Maintenance,
            Self::Declare | Self::SetPaused | Self::Unregister | Self::Dispatch => {
                Permission::Dispatch
            }
            Self::Replay
            | Self::RerunFailed(_)
            | Self::CloneRun(_)
            | Self::RetryJob(_)
            | Self::RetryBatch => Permission::Replay,
            Self::RunNow(_)
            | Self::PauseClaims
            | Self::ResumeClaims
            | Self::PauseSchedule(_)
            | Self::ResumeSchedule(_)
            | Self::PauseRun(_)
            | Self::ResumeRun(_)
            | Self::CancelRun(_)
            | Self::CancelJob(_)
            | Self::UpsertConfig
            | Self::DeleteConfig => Permission::Control,
        }
    }
}

fn valid_value(v: &str) -> bool {
    !v.trim().is_empty() && !v.chars().any(char::is_control)
}

fn valid_id(id: &str) -> bool {
    valid_value(id) && !matches!(id, "." | "..") && !id.contains(['/', '\\'])
}

fn validate_escapes(raw: &str) -> Result<()> {
    // Both decoding crates leave malformed percent escapes as literal bytes.
    // Reject them rather than silently mutating the selected resource/filter.
    let bytes = raw.as_bytes();
    for (i, &byte) in bytes.iter().enumerate() {
        if byte == b'%'
            && !(bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
        {
            return Err(invalid("invalid percent escape"));
        }
    }
    Ok(())
}

pub(super) fn decode_id(raw: &str) -> Result<String> {
    validate_escapes(raw)?;
    let id = percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| invalid("invalid UTF-8"))?;
    if !valid_id(&id) {
        return Err(invalid("invalid id"));
    }
    Ok(id.into_owned())
}

fn cursor(raw: &str) -> Result<Cursor> {
    let malformed = || invalid("invalid cursor");
    if raw.len() > 1024 {
        return Err(malformed());
    }
    let decoded = URL_SAFE_NO_PAD.decode(raw).map_err(|_| malformed())?;
    let text = std::str::from_utf8(&decoded).map_err(|_| malformed())?;
    let (ms, id) = text.split_once(':').ok_or_else(malformed)?;
    let before_ms = ms.parse::<i64>().map_err(|_| malformed())?;
    if !(0..=99_999_999_999_999).contains(&before_ms)
        || before_ms.to_string() != ms
        || !valid_id(id)
    {
        return Err(malformed());
    }
    Ok(Cursor {
        before_ms,
        before_id: id.to_owned(),
    })
}

fn fields(uri: &Uri, allowed: &[&str], paged: bool) -> Result<HashMap<String, String>> {
    let raw = uri.query().unwrap_or_default();
    validate_escapes(raw)?;
    if raw.contains(';')
        || percent_decode_str(raw).decode_utf8().is_err()
        || (!raw.is_empty() && raw.split('&').any(str::is_empty))
    {
        return Err(invalid("invalid query"));
    }
    let mut fields = HashMap::new();
    for (name, value) in form_urlencoded::parse(raw.as_bytes()) {
        let paging = paged && matches!(name.as_ref(), "cursor" | "limit");
        if !(paging || allowed.contains(&name.as_ref()))
            || !valid_value(&value)
            || fields
                .insert(name.into_owned(), value.into_owned())
                .is_some()
        {
            return Err(invalid("invalid or duplicate query field"));
        }
    }
    Ok(fields)
}

fn query(uri: &Uri, allowed: &[&str]) -> Result<(Page, HashMap<String, String>)> {
    let mut fields = fields(uri, allowed, true)?;
    let limit = match fields.remove("limit") {
        None => 50,
        Some(raw) => raw
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=200).contains(n) && n.to_string() == raw)
            .ok_or_else(|| invalid("invalid limit"))?,
    };
    let before = fields.get("cursor").map(|v| cursor(v)).transpose()?;
    // The extra matching row is never projected. It decides whether to emit
    // a next_cursor even when the final page happens to be exactly full.
    Ok((
        Page {
            limit: limit + 1,
            before,
        },
        fields,
    ))
}

fn status<T: DeserializeOwned>(fields: &mut HashMap<String, String>) -> Result<Option<T>> {
    fields
        .remove("status")
        .map(|value| serde_json::from_value(value.into()).map_err(|_| invalid("unknown status")))
        .transpose()
}

pub(super) fn jobs(uri: &Uri) -> Result<JobFilter> {
    let (page, mut fields) = query(uri, &["status", "queue", "job_type", "run_id"])?;
    Ok(JobFilter {
        page,
        status: status(&mut fields)?,
        queue: fields.remove("queue"),
        job_type: fields.remove("job_type"),
        run_id: fields.remove("run_id"),
    })
}

pub(super) fn runs(uri: &Uri) -> Result<RunFilter> {
    let (page, mut fields) = query(uri, &["status"])?;
    Ok(RunFilter {
        page,
        status: status(&mut fields)?,
    })
}

pub(super) fn history(uri: &Uri) -> Result<Page> {
    query(uri, &[]).map(|(page, _)| page)
}

pub(super) fn workers(uri: &Uri) -> Result<WorkerFilter> {
    let mut fields = fields(uri, &["status", "queue", "job_type"], false)?;
    Ok(WorkerFilter {
        status: status(&mut fields)?,
        queue: fields.remove("queue"),
        job_type: fields.remove("job_type"),
    })
}

pub(super) fn configs(uri: &Uri) -> Result<ConfigFilter> {
    let mut fields = fields(uri, &["namespace", "scope_type", "scope_id"], false)?;
    let scope_type = fields
        .remove("scope_type")
        .map(|v| ConfigScopeType::parse(&v))
        .transpose()?;
    if let Some(ns) = fields.get("namespace") {
        crate::config::validate_config_namespace(ns)?;
    }
    Ok(ConfigFilter {
        namespace: fields.remove("namespace"),
        scope_type,
        scope_id: fields.remove("scope_id"),
    })
}

// Absent members default to None, but an explicit null must not
// silently remove a comparison or choose the runtime namespace.
pub(super) fn present<'de, D, T>(decoder: D) -> std::result::Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(decoder).map(Some)
}

fn config_target(id: &str, namespace: Option<&str>) -> Result<()> {
    if !valid_value(id) || id.chars().count() > 255 {
        return Err(invalid("invalid scope_id"));
    }
    if let Some(ns) = namespace {
        crate::config::validate_config_namespace(ns)?;
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpsertConfigBody {
    scope_type: ConfigScopeType,
    scope_id: String,
    #[serde(default, deserialize_with = "present")]
    namespace: Option<String>,
    config: serde_json::Value,
    #[serde(default, deserialize_with = "present")]
    expected_revision: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    updated_by: Option<String>,
}

pub(super) fn upsert_config(body: &[u8]) -> Result<UpsertConfigRequest> {
    if body.trim_ascii_start().first() != Some(&b'{') {
        return Err(invalid("expected a JSON object"));
    }
    let parsed: UpsertConfigBody = serde_json::from_slice(body)?;
    config_target(&parsed.scope_id, parsed.namespace.as_deref())?;
    if parsed
        .updated_by
        .as_ref()
        .is_some_and(|s| s.chars().count() > 255)
    {
        return Err(invalid("invalid updated_by"));
    }
    Ok(UpsertConfigRequest {
        scope_type: parsed.scope_type,
        scope_id: parsed.scope_id,
        namespace: parsed
            .namespace
            .unwrap_or_else(|| crate::RUNTIME_NAMESPACE.to_owned()),
        config_json: parsed.config,
        expected_revision: parsed.expected_revision,
        updated_by: parsed.updated_by,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeleteConfigBody {
    pub(super) scope_type: ConfigScopeType,
    pub(super) scope_id: String,
    #[serde(default, deserialize_with = "present")]
    pub(super) namespace: Option<String>,
}

pub(super) fn delete_config(body: &[u8]) -> Result<DeleteConfigBody> {
    if body.trim_ascii_start().first() != Some(&b'{') {
        return Err(invalid("expected a JSON object"));
    }
    let parsed: DeleteConfigBody = serde_json::from_slice(body)?;
    config_target(&parsed.scope_id, parsed.namespace.as_deref())?;
    Ok(parsed)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    job_ids: Vec<String>,
}

pub(super) fn batch_ids(body: &[u8]) -> Result<Vec<String>> {
    // Serde can otherwise accept a struct as a positional JSON sequence.
    if body.trim_ascii_start().first() != Some(&b'{') {
        return Err(invalid("expected a JSON object"));
    }
    let Selection { job_ids } = serde_json::from_slice(body)?;
    if !(1..=100).contains(&job_ids.len()) {
        return Err(invalid("invalid selection size"));
    }
    let mut seen = HashSet::new();
    for id in &job_ids {
        if !valid_id(id) || id.len() > 255 || !seen.insert(id) {
            return Err(invalid("invalid selection"));
        }
    }
    Ok(job_ids)
}

pub(super) fn pauses(uri: &Uri) -> Result<crate::QueuePauseFilter> {
    let (page, mut fields) = query(uri, &["queue"])?;
    Ok(crate::QueuePauseFilter {
        page,
        queue: fields.remove("queue"),
    })
}

pub(super) fn dead(uri: &Uri, labels: &HashSet<String>) -> Result<crate::DeadJobFilter> {
    let (page, mut fields) = query(
        uri,
        &[
            "queue",
            "job_type",
            "error_code",
            "finished_from",
            "finished_before",
        ],
    )?;
    let error_code = fields.remove("error_code");
    if error_code
        .as_ref()
        .is_some_and(|code| !labels.contains(code))
    {
        return Err(invalid("unreviewed error code"));
    }
    let instant = |value: String| {
        let at = value
            .parse::<chrono::DateTime<chrono::Utc>>()
            .map_err(|_| invalid("invalid UTC time"))?;
        if at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) != value {
            return Err(invalid("expected UTC milliseconds"));
        }
        Ok(at)
    };
    let filters = crate::DeadJobFilter {
        page,
        queue: fields.remove("queue"),
        job_type: fields.remove("job_type"),
        error_code,
        finished_from: fields.remove("finished_from").map(instant).transpose()?,
        finished_before: fields.remove("finished_before").map(instant).transpose()?,
    };
    filters.validate()?;
    Ok(filters)
}

pub(super) fn definition_id(uri: &Uri) -> Result<Option<String>> {
    let id = fields(uri, &["id"], false)?.remove("id");
    if let Some(id) = &id {
        crate::dispatch::validate_id(id)?;
    }
    Ok(id)
}

pub(super) fn object<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    if body.trim_ascii_start().first() != Some(&b'{') {
        return Err(invalid("expected a JSON object"));
    }
    Ok(serde_json::from_slice(body)?)
}

pub(super) fn pause_target(body: &[u8]) -> Result<(String, Option<String>)> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Target {
        queue: String,
        #[serde(default, deserialize_with = "present")]
        job_type: Option<String>,
    }
    let target: Target = object(body)?;
    if !valid_value(&target.queue)
        || target
            .job_type
            .as_ref()
            .is_some_and(|kind| !valid_value(kind))
    {
        return Err(invalid("invalid pause scope"));
    }
    Ok((target.queue, target.job_type))
}

pub(super) fn replay(body: &[u8]) -> Result<(Vec<crate::ReplayTarget>, u32)> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        targets: Vec<crate::ReplayTarget>,
        #[serde(default, deserialize_with = "present")]
        max_per_second: Option<u32>,
    }
    let request: Request = object(body)?;
    if request.targets.iter().any(|t| !valid_id(&t.id)) {
        return Err(invalid("invalid replay ID"));
    }
    let rate = request.max_per_second.unwrap_or(10);
    crate::backend::validate_selection(&request.targets, rate)?;
    Ok((request.targets, rate))
}

pub(super) fn expiry_limit(body: &[u8]) -> Result<usize> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        #[serde(default, deserialize_with = "present")]
        limit: Option<usize>,
    }
    let request: Request = object(body)?;
    let limit = request.limit.unwrap_or(16);
    if !(1..=64).contains(&limit) {
        return Err(invalid("invalid expiry limit"));
    }
    Ok(limit)
}
