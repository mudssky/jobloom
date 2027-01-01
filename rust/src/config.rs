//! Revision 0003 dynamic configuration models, secret guard, schema validator, and RFC 7396 merge.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{JobLoomError, Result, invalid};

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
            _ => Err(JobLoomError::InvalidArgument(
                "invalid config scope_type".into(),
            )),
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
    pub fn new(
        scope_type: ConfigScopeType,
        scope_id: impl Into<String>,
        config_json: Value,
    ) -> Self {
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
        if self.scope_type == ConfigScopeType::Global && self.scope_id != GLOBAL_SCOPE_ID {
            return Err(invalid("invalid global scope_id"));
        }
        if self.namespace.is_empty() {
            self.namespace = RUNTIME_NAMESPACE.to_owned();
        }
        validate_config_namespace(&self.namespace)?;
        if let Some(ref by) = self.updated_by {
            validate_text(by)?;
            reject_sensitive_text(by)?;
        }
        if let Some(rev) = self.expected_revision
            && rev < 0
        {
            return Err(JobLoomError::InvalidArgument(
                "negative expected_revision".into(),
            ));
        }
        if !self.config_json.is_object() {
            return Err(JobLoomError::InvalidArgument(
                "config_json must be a JSON object".into(),
            ));
        }
        reject_sensitive_config(&self.config_json)?;
        if self.namespace == RUNTIME_NAMESPACE {
            self.validate_against(&builtin_runtime_config_schema())?;
        }
        Ok(self)
    }

    pub(crate) fn validate_against(&self, schema: &ConfigSchema) -> Result<()> {
        validate_config_against_schema(
            &self.config_json,
            &schema.schema_json,
            self.scope_type == ConfigScopeType::Global,
        )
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
        || !bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
    {
        return Err(JobLoomError::InvalidArgument(
            "invalid config namespace".into(),
        ));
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
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "cookie",
    "cookies",
    "apikey",
    "accesskey",
    "secretkey",
    "privatekey",
    "credential",
    "credentials",
    "authorization",
    "bearer",
    "dsn",
    "passphrase",
];

const SENSITIVE_PAIRS: &[&str] = &[
    "api_key",
    "access_key",
    "secret_key",
    "private_key",
    "auth_header",
    "session_id",
    "session_key",
    "connection_string",
    "client_secret",
    "refresh_token",
    "access_token",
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
    tokens
        .iter()
        .any(|word| SENSITIVE_WORDS.contains(&word.as_str()))
        || tokens
            .windows(2)
            .any(|pair| SENSITIVE_PAIRS.contains(&pair.join("_").as_str()))
}

fn reject_sensitive_text(s: &str) -> Result<()> {
    let lower = s.trim().to_ascii_lowercase();
    let embedded = lower.split("://").skip(1).any(|part| {
        let authority = part
            .split(['/', ' ', '\t', '\n'])
            .next()
            .unwrap_or_default();
        authority
            .split_once('@')
            .and_then(|(user_info, _)| user_info.split_once(':'))
            .is_some_and(|(_, password)| !password.is_empty())
    });
    if embedded
        || lower.starts_with("bearer ")
        || lower.starts_with("bearer\t")
        || (lower.contains("-----begin ") && lower.contains("private key-----"))
    {
        return Err(invalid(
            "credential-like values are forbidden in dynamic configs",
        ));
    }
    Ok(())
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
        Value::String(s) => reject_sensitive_text(s)?,
        _ => {}
    }
    Ok(())
}

pub(crate) fn validate_registration(
    namespace: &str,
    schema: &Value,
    description: Option<&str>,
) -> Result<()> {
    validate_config_namespace(namespace)?;
    if namespace == RUNTIME_NAMESPACE {
        return Err(invalid("cannot overwrite built-in runtime config schema"));
    }
    if let Some(desc) = description {
        validate_text(desc)?;
        reject_sensitive_text(desc)?;
    }
    validate_config_schema(schema)
}

/// Validate nested constraints and defaults before a schema is persisted.
pub fn validate_config_schema(schema: &Value) -> Result<()> {
    reject_sensitive_config(schema)?;
    if schema.get("type").is_some_and(|t| t != "object") || !valid_schema_node(schema) {
        return Err(invalid("invalid config schema"));
    }
    Ok(())
}

fn valid_schema_node(node: &Value) -> bool {
    let Some(obj) = node.as_object() else {
        return false;
    };
    obj.iter().all(|(key, value)| match key.as_str() {
        "type" => matches!(
            value.as_str(),
            Some("string" | "integer" | "number" | "boolean" | "array" | "object")
        ),
        "properties" => value
            .as_object()
            .is_some_and(|properties| properties.values().all(valid_schema_node)),
        "required" => value.as_array().is_some_and(|names| {
            let mut seen = std::collections::HashSet::new();
            names.iter().all(|name| {
                name.as_str()
                    .is_some_and(|s| !is_sensitive_key(s) && seen.insert(s))
            })
        }),
        "enum" => value.as_array().is_some_and(|items| !items.is_empty()),
        "title" | "description" => value.is_string(),
        "minimum" | "maximum" => value.is_number(),
        "minLength" | "maxLength" => value.is_u64(),
        "additionalProperties" => value.is_boolean(),
        _ => true,
    })
}

/// Validate a config JSON object against a JSON Schema subset.
pub fn validate_config_against_schema(
    config: &Value,
    schema: &Value,
    enforce_required: bool,
) -> Result<()> {
    let Some(obj) = config.as_object() else {
        return Err(JobLoomError::InvalidArgument(
            "config must be a JSON object".into(),
        ));
    };
    let Some(schema_obj) = schema.as_object() else {
        return Err(JobLoomError::InvalidArgument(
            "schema must be a JSON object".into(),
        ));
    };
    validate_object(obj, schema_obj, enforce_required)
}

fn validate_object(
    obj: &Map<String, Value>,
    schema: &Map<String, Value>,
    enforce_required: bool,
) -> Result<()> {
    let props = schema.get("properties").and_then(Value::as_object);
    if enforce_required && let Some(names) = schema.get("required").and_then(Value::as_array) {
        for key in names {
            if key
                .as_str()
                .and_then(|name| obj.get(name))
                .is_none_or(Value::is_null)
            {
                return Err(invalid("missing required config field"));
            }
        }
    }
    for (key, value) in obj {
        let Some(property) = props.and_then(|p| p.get(key)).and_then(Value::as_object) else {
            if schema.get("additionalProperties").and_then(Value::as_bool) == Some(false) {
                return Err(invalid("unknown config field"));
            }
            continue;
        };
        if !value.is_null() {
            validate_value(value, property, enforce_required)?;
        }
    }
    Ok(())
}

fn validate_value(
    value: &Value,
    schema: &Map<String, Value>,
    enforce_required: bool,
) -> Result<()> {
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed.contains(value)
    {
        return Err(invalid("value not in enum"));
    }
    let valid_type = match schema.get("type").and_then(Value::as_str) {
        Some("string") => value.is_string(),
        Some("boolean") => value.is_boolean(),
        Some("integer") => value.is_i64(),
        Some("number") => value.is_number(),
        Some("array") => value.is_array(),
        Some("object") => value.is_object(),
        _ => true,
    };
    if !valid_type {
        return Err(invalid("unexpected config field type"));
    }
    let bounds = |n: f64, min: &str, max: &str| {
        if schema
            .get(min)
            .and_then(Value::as_f64)
            .is_some_and(|lo| n < lo)
            || schema
                .get(max)
                .and_then(Value::as_f64)
                .is_some_and(|hi| n > hi)
        {
            return Err(invalid("config value out of range"));
        }
        Ok(())
    };
    match value {
        Value::String(s) => bounds(s.chars().count() as f64, "minLength", "maxLength"),
        Value::Number(n) => bounds(
            n.as_f64().ok_or_else(|| invalid("invalid number"))?,
            "minimum",
            "maximum",
        ),
        Value::Object(child) => validate_object(child, schema, enforce_required),
        _ => Ok(()),
    }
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
            let merged = merge_config_patch(out.get(k).unwrap_or(&Value::Null), v);
            out.insert(k.clone(), merged);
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
