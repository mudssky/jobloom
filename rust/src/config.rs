//! Revision 0003 dynamic configuration models, secret guard, schema validator, and RFC 7396 merge.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{JobLoomError, Result};

/// Built-in namespace for hot-reloaded runtime controls.
pub const RUNTIME_NAMESPACE: &str = "runtime";
/// Canonical scope_id for global-tier config entries.
pub const GLOBAL_SCOPE_ID: &str = "default";

/// Precedence tier of a dynamic config entry: Global < Service < Queue < Worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigScopeType {
    Global,
    Service,
    Queue,
    Worker,
}

impl ConfigScopeType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Service => "service",
            Self::Queue => "queue",
            Self::Worker => "worker",
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "global" => Ok(Self::Global),
            "service" => Ok(Self::Service),
            "queue" => Ok(Self::Queue),
            "worker" => Ok(Self::Worker),
            _ => Err(JobLoomError::InvalidArgument("invalid config scope_type".into())),
        }
    }
}

/// Persisted dynamic configuration record (revision 0003).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigEntry {
    pub scope_type: ConfigScopeType,
    pub scope_id: String,
    pub namespace: String,
    pub config_json: Value,
    pub revision: i64,
    pub updated_by: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Conjunctive exact filter for listing dynamic config entries.
#[derive(Debug, Clone, Default)]
pub struct ConfigFilter {
    pub namespace: Option<String>,
    pub scope_type: Option<ConfigScopeType>,
    pub scope_id: Option<String>,
}

/// Request payload for upserting a dynamic config entry.
#[derive(Debug, Clone)]
pub struct UpsertConfigRequest {
    pub scope_type: ConfigScopeType,
    pub scope_id: String,
    pub namespace: String,
    pub config_json: Value,
    pub expected_revision: Option<i64>,
    pub updated_by: Option<String>,
}

impl UpsertConfigRequest {
    pub fn new(scope_type: ConfigScopeType, scope_id: impl Into<String>, config_json: Value) -> Self {
        Self {
            scope_type,
            scope_id: scope_id.into(),
            namespace: RUNTIME_NAMESPACE.to_owned(),
            config_json,
            expected_revision: None,
            updated_by: None,
        }
    }

    pub fn namespace(mut self, ns: impl Into<String>) -> Self {
        self.namespace = ns.into();
        self
    }

    pub fn expected_revision(mut self, rev: i64) -> Self {
        self.expected_revision = Some(rev);
        self
    }

    pub fn updated_by(mut self, actor: impl Into<String>) -> Self {
        self.updated_by = Some(actor.into());
        self
    }

    pub fn normalized(mut self) -> Result<Self> {
        if self.scope_id.is_empty() && self.scope_type == ConfigScopeType::Global {
            self.scope_id = GLOBAL_SCOPE_ID.to_owned();
        }
        validate_text(&self.scope_id)?;
        if self.namespace.is_empty() {
            self.namespace = RUNTIME_NAMESPACE.to_owned();
        }
        validate_config_namespace(&self.namespace)?;
        if let Some(ref by) = self.updated_by {
            validate_text(by)?;
        }
        if let Some(rev) = self.expected_revision
            && rev < 0
        {
            return Err(JobLoomError::InvalidArgument("negative expected_revision".into()));
        }
        if !self.config_json.is_object() {
            return Err(JobLoomError::InvalidArgument("config_json must be a JSON object".into()));
        }
        reject_sensitive_config(&self.config_json)?;
        Ok(self)
    }
}

/// Registered JSON Schema for a dynamic config namespace.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigSchema {
    pub namespace: String,
    pub schema_json: Value,
    pub description: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Merged dynamic config resolved across global < service < queue < worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveConfig {
    pub namespace: String,
    pub config: Value,
    pub revision: i64,
}

/// Built-in immutable JSON Schema for the `runtime` namespace.
pub fn builtin_runtime_config_schema() -> ConfigSchema {
    ConfigSchema {
        namespace: RUNTIME_NAMESPACE.to_owned(),
        schema_json: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "global_limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 100000,
                    "title": "Global concurrency limit",
                    "description": "Cluster-wide concurrent running job ceiling across all workers"
                },
                "local_limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 4096,
                    "title": "Local concurrency limit",
                    "description": "Per-worker process concurrent slot ceiling"
                },
                "draining": {
                    "type": "boolean",
                    "title": "Draining mode",
                    "description": "Pause claiming new jobs while allowing in-flight attempts to finish"
                },
                "poll_interval_ms": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 86400000,
                    "title": "Poll interval (ms)",
                    "description": "Fallback poll interval in milliseconds"
                },
                "scheduler_interval_ms": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 86400000,
                    "title": "Scheduler interval (ms)",
                    "description": "Schedule scan interval in milliseconds"
                }
            }
        }),
        description: Some(
            "Built-in worker runtime concurrency, draining, and polling controls".to_owned(),
        ),
        updated_at: DateTime::<Utc>::UNIX_EPOCH,
    }
}

pub fn validate_text(v: &str) -> Result<()> {
    if v.trim().is_empty() || v.chars().any(char::is_control) {
        return Err(JobLoomError::InvalidArgument("invalid text value".into()));
    }
    Ok(())
}

pub fn validate_config_namespace(ns: &str) -> Result<()> {
    let bytes = ns.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !bytes[0].is_ascii_lowercase()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Err(JobLoomError::InvalidArgument("invalid config namespace".into()));
    }
    Ok(())
}

pub fn normalize_scope(
    scope_type: ConfigScopeType,
    scope_id: &str,
    namespace: &str,
) -> Result<(ConfigScopeType, String, String)> {
    let sid = if scope_id.is_empty() && scope_type == ConfigScopeType::Global {
        GLOBAL_SCOPE_ID.to_owned()
    } else {
        scope_id.to_owned()
    };
    validate_text(&sid)?;
    let ns = if namespace.is_empty() {
        RUNTIME_NAMESPACE.to_owned()
    } else {
        namespace.to_owned()
    };
    validate_config_namespace(&ns)?;
    Ok((scope_type, sid, ns))
}

const SENSITIVE_WORDS: &[&str] = &[
    "password", "passwd", "pwd", "secret", "token", "cookie", "cookies", "apikey", "accesskey",
    "secretkey", "privatekey", "credential", "credentials", "authorization", "bearer", "dsn",
    "passphrase",
];

const SENSITIVE_PAIRS: &[&str] = &[
    "api_key", "access_key", "secret_key", "private_key", "auth_header", "session_id",
    "session_key", "connection_string", "client_secret", "refresh_token", "access_token",
];

fn split_tokens(key: &str) -> Vec<String> {
    let chars: Vec<char> = key.chars().collect();
    let mut tokens = Vec::new();
    let mut cur = String::new();
    for (i, &ch) in chars.iter().enumerate() {
        if matches!(ch, '_' | '-' | '.' | ' ' | ':' | '/') {
            if !cur.is_empty() {
                tokens.push(cur.to_ascii_lowercase());
                cur.clear();
            }
            continue;
        }
        if ch.is_ascii_uppercase() && !cur.is_empty() {
            let prev = chars[i - 1];
            let next_lower = chars.get(i + 1).is_some_and(char::is_ascii_lowercase);
            if prev.is_ascii_lowercase()
                || prev.is_ascii_digit()
                || (prev.is_ascii_uppercase() && next_lower)
            {
                tokens.push(cur.to_ascii_lowercase());
                cur.clear();
            }
        }
        cur.push(ch);
    }
    if !cur.is_empty() {
        tokens.push(cur.to_ascii_lowercase());
    }
    tokens
}

pub fn is_sensitive_key(key: &str) -> bool {
    let tokens = split_tokens(key);
    if tokens.is_empty() {
        return false;
    }
    let joined = tokens.join("_");
    if SENSITIVE_WORDS.contains(&joined.as_str()) || SENSITIVE_PAIRS.contains(&joined.as_str()) {
        return true;
    }
    for (i, tok) in tokens.iter().enumerate() {
        if SENSITIVE_WORDS.contains(&tok.as_str()) {
            return true;
        }
        if let Some(next) = tokens.get(i + 1) {
            let pair = format!("{tok}_{next}");
            if SENSITIVE_PAIRS.contains(&pair.as_str()) {
                return true;
            }
        }
    }
    false
}

fn contains_url_credentials(s: &str) -> bool {
    let Some(scheme_pos) = s.find("://") else {
        return false;
    };
    let rest = &s[scheme_pos + 3..];
    let authority = rest.split('/').next().unwrap_or("");
    let Some(at_pos) = authority.find('@') else {
        return false;
    };
    let userinfo = &authority[..at_pos];
    if let Some((user, pass)) = userinfo.split_once(':') {
        return !user.is_empty() && !pass.is_empty();
    }
    false
}

/// Recursively reject keys and values resembling secrets, tokens, cookies, or embedded-password DSNs.
pub fn reject_sensitive_config(value: &Value) -> Result<()> {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                if is_sensitive_key(k) {
                    return Err(JobLoomError::InvalidArgument(
                        "sensitive keys are forbidden in dynamic configs".into(),
                    ));
                }
                reject_sensitive_config(v)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                reject_sensitive_config(item)?;
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed
                .get(..7)
                .is_some_and(|p| p.eq_ignore_ascii_case("bearer "))
                || contains_url_credentials(trimmed)
            {
                return Err(JobLoomError::InvalidArgument(
                    "credential-like values are forbidden in dynamic configs".into(),
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

/// Validate a JSON Schema subset object before persisting it.
pub fn validate_config_schema(schema: &Value) -> Result<()> {
    let Some(obj) = schema.as_object() else {
        return Err(JobLoomError::InvalidArgument("schema must be a JSON object".into()));
    };
    if let Some(t) = obj.get("type")
        && t.as_str() != Some("object")
    {
        return Err(JobLoomError::InvalidArgument("schema root type must be object".into()));
    }
    if let Some(props) = obj.get("properties") {
        let Some(prop_map) = props.as_object() else {
            return Err(JobLoomError::InvalidArgument("schema properties must be an object".into()));
        };
        for (prop_name, prop_def) in prop_map {
            if is_sensitive_key(prop_name) {
                return Err(JobLoomError::InvalidArgument(
                    "sensitive property names are forbidden in config schemas".into(),
                ));
            }
            let Some(def_map) = prop_def.as_object() else {
                return Err(JobLoomError::InvalidArgument("property schema must be an object".into()));
            };
            if let Some(pt) = def_map.get("type")
                && !matches!(
                    pt.as_str(),
                    Some("string" | "integer" | "number" | "boolean" | "array" | "object")
                )
            {
                return Err(JobLoomError::InvalidArgument("unsupported schema property type".into()));
            }
        }
    }
    Ok(())
}

/// Validate a config JSON object against a JSON Schema subset.
pub fn validate_config_against_schema(
    config: &Value,
    schema: &Value,
    enforce_required: bool,
) -> Result<()> {
    let Some(obj) = config.as_object() else {
        return Err(JobLoomError::InvalidArgument("config must be a JSON object".into()));
    };
    let Some(schema_obj) = schema.as_object() else {
        return Err(JobLoomError::InvalidArgument("schema must be a JSON object".into()));
    };
    validate_object(obj, schema_obj, enforce_required)
}

fn validate_object(
    obj: &Map<String, Value>,
    schema: &Map<String, Value>,
    enforce_required: bool,
) -> Result<()> {
    let props = schema.get("properties").and_then(Value::as_object);
    let additional = schema
        .get("additionalProperties")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if enforce_required
        && let Some(reqs) = schema.get("required").and_then(Value::as_array)
    {
        for req in reqs {
            if let Some(name) = req.as_str() {
                match obj.get(name) {
                    Some(v) if !v.is_null() => {}
                    _ => {
                        return Err(JobLoomError::InvalidArgument(
                            "missing required config field".into(),
                        ));
                    }
                }
            }
        }
    }
    for (k, v) in obj {
        if v.is_null() {
            if !additional && !props.is_some_and(|p| p.contains_key(k)) {
                return Err(JobLoomError::InvalidArgument("unknown config field".into()));
            }
            continue;
        }
        let prop_schema = props.and_then(|p| p.get(k)).and_then(Value::as_object);
        let Some(ps) = prop_schema else {
            if !additional {
                return Err(JobLoomError::InvalidArgument("unknown config field".into()));
            }
            continue;
        };
        validate_value(v, ps)?;
    }
    Ok(())
}

fn validate_value(v: &Value, schema: &Map<String, Value>) -> Result<()> {
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed.iter().any(|item| item == v)
    {
        return Err(JobLoomError::InvalidArgument("value not in enum".into()));
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("string") => {
            let Some(s) = v.as_str() else {
                return Err(JobLoomError::InvalidArgument("expected string".into()));
            };
            let len = s.chars().count() as f64;
            if let Some(min_l) = schema.get("minLength").and_then(Value::as_f64)
                && len < min_l
            {
                return Err(JobLoomError::InvalidArgument("string too short".into()));
            }
            if let Some(max_l) = schema.get("maxLength").and_then(Value::as_f64)
                && len > max_l
            {
                return Err(JobLoomError::InvalidArgument("string too long".into()));
            }
        }
        Some("boolean") => {
            if !v.is_boolean() {
                return Err(JobLoomError::InvalidArgument("expected boolean".into()));
            }
        }
        Some("integer") => {
            let Some(n) = v.as_i64() else {
                return Err(JobLoomError::InvalidArgument("expected integer".into()));
            };
            let f = n as f64;
            if let Some(min_v) = schema.get("minimum").and_then(Value::as_f64)
                && f < min_v
            {
                return Err(JobLoomError::InvalidArgument("integer below minimum".into()));
            }
            if let Some(max_v) = schema.get("maximum").and_then(Value::as_f64)
                && f > max_v
            {
                return Err(JobLoomError::InvalidArgument("integer above maximum".into()));
            }
        }
        Some("number") => {
            let Some(f) = v.as_f64() else {
                return Err(JobLoomError::InvalidArgument("expected number".into()));
            };
            if !f.is_finite() {
                return Err(JobLoomError::InvalidArgument("number must be finite".into()));
            }
            if let Some(min_v) = schema.get("minimum").and_then(Value::as_f64)
                && f < min_v
            {
                return Err(JobLoomError::InvalidArgument("number below minimum".into()));
            }
            if let Some(max_v) = schema.get("maximum").and_then(Value::as_f64)
                && f > max_v
            {
                return Err(JobLoomError::InvalidArgument("number above maximum".into()));
            }
        }
        Some("array") => {
            if !v.is_array() {
                return Err(JobLoomError::InvalidArgument("expected array".into()));
            }
        }
        Some("object") => {
            let Some(child) = v.as_object() else {
                return Err(JobLoomError::InvalidArgument("expected object".into()));
            };
            validate_object(child, schema, true)?;
        }
        _ => {}
    }
    Ok(())
}

/// Apply an RFC 7396 JSON Merge Patch onto `base`.
pub fn merge_config_patch(base: &Value, patch: &Value) -> Value {
    let Some(patch_obj) = patch.as_object() else {
        return patch.clone();
    };
    let mut out = base.as_object().cloned().unwrap_or_default();
    for (k, v) in patch_obj {
        if v.is_null() {
            out.remove(k);
        } else if v.is_object() {
            let prev = out.get(k).cloned().unwrap_or_else(|| Value::Object(Map::new()));
            out.insert(k.clone(), merge_config_patch(&prev, v));
        } else {
            out.insert(k.clone(), v.clone());
        }
    }
    Value::Object(out)
}

/// Extract `runtime.global_limit` if present and >= 1.
pub fn extract_runtime_global_limit(config: &Value) -> Option<usize> {
    let n = config.as_object()?.get("global_limit")?.as_i64()?;
    if n >= 1 {
        usize::try_from(n).ok()
    } else {
        None
    }
}
