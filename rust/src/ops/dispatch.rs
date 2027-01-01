//! Dispatch bodies are closed and write-only. Measure the original UTF-8
//! input, not a shorter reserialization, and reject ambiguous nested objects.
use std::collections::HashSet;

use serde::{
    Deserialize,
    de::{self, DeserializeSeed, Visitor},
};
use serde_json::{Value, value::RawValue};

use super::request::{object, present};
use crate::dispatch::{revision, valid_intent, validate_id};
use crate::{EnqueueTarget, Result, ScheduleDef, ScheduleMode, invalid};

// Ignore case and common separators only for the reservation check.
// Duplicate detection and the private input retain the original spelling.
fn reserved_key(key: &str) -> bool {
    let mut compact = key.replace(['-', '_'], "");
    compact.make_ascii_lowercase();
    matches!(
        compact.as_str(),
        "command"
            | "exec"
            | "executable"
            | "script"
            | "shell"
            | "url"
            | "endpoint"
            | "destination"
            | "jobid"
            | "lease"
            | "leaseid"
            | "leasems"
            | "dedupkey"
            | "concurrencykey"
            | "resourcekey"
            | "businesskey"
            | "submissionid"
            | "credentials"
    )
}

// Declaration depth is zero. Use a seed so an array element, object
// member or scalar leaf costs exactly one level without rebuilding JSON.
struct Checked(usize);

impl<'de> DeserializeSeed<'de> for Checked {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        decoder: D,
    ) -> std::result::Result<(), D::Error> {
        if self.0 > 8 {
            return Err(de::Error::custom("dispatch input too deep"));
        }
        decoder.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Checked {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unambiguous non-sensitive JSON")
    }
    fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> std::result::Result<(), M::Error> {
        let mut names = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if names.len() >= 128
                || crate::config::is_sensitive_key(&key)
                || reserved_key(&key)
                || !names.insert(key)
            {
                return Err(de::Error::custom("private or duplicate dispatch field"));
            }
            map.next_value_seed(Checked(self.0 + 1))?;
        }
        Ok(())
    }
    fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> std::result::Result<(), S::Error> {
        while seq.next_element_seed(Checked(self.0 + 1))?.is_some() {}
        Ok(())
    }
    fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<(), E> {
        if v.contains("://")
            || crate::config::reject_sensitive_config(&Value::String(v.into())).is_err()
        {
            return Err(de::Error::custom("private dispatch value"));
        }
        Ok(())
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<(), E> {
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    id: String,
    expected_revision: i64,
    queue: String,
    job_type: String,
    input: Box<RawValue>,
    #[serde(default, deserialize_with = "present")]
    name: Option<String>,
    #[serde(default, deserialize_with = "present")]
    interval_seconds: Option<u64>,
    #[serde(default, deserialize_with = "present")]
    cron_expr: Option<String>,
    #[serde(default, deserialize_with = "present")]
    mode: Option<ScheduleMode>,
    #[serde(default, deserialize_with = "present")]
    timezone: Option<String>,
}

pub(super) fn declaration(body: &[u8]) -> Result<(ScheduleDef, EnqueueTarget, i64)> {
    let req: Declaration = object(body)?;
    revision(req.expected_revision, true)?;
    let raw = req.input.get();
    if !raw.starts_with('{') || raw.len() > 16_384 {
        return Err(invalid("expected dispatch input object up to 16 KiB"));
    }
    Checked(1).deserialize(&mut serde_json::Deserializer::from_str(raw))?;
    let def = ScheduleDef {
        name: req.name.unwrap_or_else(|| req.id.clone()),
        id: req.id,
        description: None,
        interval_seconds: req.interval_seconds,
        cron_expr: req.cron_expr,
        mode: req.mode.unwrap_or(ScheduleMode::Cas),
        timezone: req.timezone.unwrap_or_else(|| "UTC".into()),
        allow_concurrent: false,
    }
    .normalized()?;
    let target = EnqueueTarget {
        payload_json: raw.into(),
        ..EnqueueTarget::new(req.queue, req.job_type)
    };
    target.validate()?;
    Ok((def, target, req.expected_revision))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Command {
    pub id: String,
    pub expected_revision: i64,
    #[serde(default, deserialize_with = "present")]
    pub paused: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    pub request_id: Option<String>,
}

pub(super) fn command(body: &[u8], pause: bool, manual: bool) -> Result<Command> {
    let req: Command = object(body)?;
    validate_id(&req.id)?;
    revision(req.expected_revision, false)?;
    if req.paused.is_some() != pause
        || req.request_id.is_some() != manual
        || req
            .request_id
            .as_deref()
            .is_some_and(|intent| !valid_intent(intent))
    {
        return Err(invalid("invalid dispatch preconditions"));
    }
    Ok(req)
}
