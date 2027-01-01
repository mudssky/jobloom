//! Portable IANA data shared by the four SDKs. Both assets ship with the
//! crate: host tzdata, locale, and database settings are never consulted.
use std::{collections::HashMap, sync::LazyLock};

use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use serde::{Deserialize, Deserializer};

use crate::{Result, invalid};

static NAMES: LazyLock<HashMap<&str, &str>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../contracts/timezone-names.json"))
        .expect("valid packaged timezone names")
});

/// Resolve an IANA name or listed alias against JobLoom's pinned calendar.
/// ASCII case is ignored. Never trim, guess an abbreviation, or use a
/// machine-specific local zone. Only an omitted zone defaults to UTC.
pub fn canonical_timezone(name: &str) -> Result<&'static str> {
    if name == "UTC" {
        return Ok("UTC");
    }
    if name.is_ascii()
        && let Some(&canonical) = NAMES.get(name.to_ascii_lowercase().as_str())
    {
        return Ok(canonical);
    }
    Err(invalid("invalid IANA timezone"))
}

/// Normalize known rows while preserving unknown historical names for
/// diagnosis. A malformed name must not make the rest of a page unreadable.
pub(crate) fn stored<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<String, D::Error> {
    let mut name = String::deserialize(d)?;
    let _ = normalize(&mut name);
    Ok(name)
}

pub(crate) fn normalize(name: &mut String) -> Result<()> {
    let canonical = canonical_timezone(name)?;
    if name != canonical {
        canonical.clone_into(name);
    }
    Ok(())
}

#[derive(Deserialize)]
struct Rules<'a> {
    cycle: i64,
    period: i64,
    #[serde(borrow)]
    zones: HashMap<&'a str, [usize; 2]>,
    tables: Vec<Vec<i64>>,
}

static RULES: LazyLock<Rules<'static>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../contracts/timezone-rules.json"))
        .expect("valid packaged timezone rules")
});

pub(crate) struct Zone(Option<[usize; 2]>);

impl Zone {
    pub(crate) fn new(name: &str) -> Result<Self> {
        let canonical = canonical_timezone(name)?;
        // Intervals never construct a Zone, and UTC Cron need not load the
        // transition tables either.
        Ok(Self(if canonical == "UTC" {
            None
        } else {
            Some(RULES.zones[canonical])
        }))
    }

    fn offset(&self, utc: i64) -> i64 {
        let Some([past, future]) = self.0 else {
            return 0;
        };
        let rules = &*RULES;
        // Only fold the lookup, not the resulting UTC occurrence.
        let (index, second) = if utc < rules.cycle {
            (past, utc)
        } else {
            (future, rules.cycle + (utc - rules.cycle) % rules.period)
        };
        let table = &rules.tables[index];
        let (changes, _) = table[1..].as_chunks::<2>();
        let applied = changes.partition_point(|[at, _]| *at <= second);
        table[2 * applied]
    }

    pub(crate) fn wall(&self, utc: DateTime<Utc>) -> Result<NaiveDateTime> {
        utc.naive_utc()
            .checked_add_signed(Duration::seconds(self.offset(utc.timestamp())))
            .ok_or_else(|| invalid("wall time out of range"))
    }

    /// The packaged offsets are less than a day and adjacent transitions
    /// are more than two days apart. The two probes therefore cover every
    /// possible mapping, including half-hour folds and skipped dates.
    pub(crate) fn earliest(&self, wall: NaiveDateTime) -> Option<DateTime<Utc>> {
        let second = wall.and_utc().timestamp();
        [second - 86_400, second + 86_400]
            .into_iter()
            .filter_map(|probe| {
                let offset = self.offset(probe);
                let candidate = second - offset;
                (self.offset(candidate) == offset).then_some(candidate)
            })
            .min()
            .and_then(|at| DateTime::from_timestamp(at, 0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_names_resolve_and_transition_equality_uses_the_new_offset() {
        for &name in NAMES.values() {
            assert_eq!(canonical_timezone(name).unwrap(), name);
            let zone = Zone::new(name).unwrap();
            for index in RULES.zones[name] {
                let table = &RULES.tables[index];
                let (changes, tail) = table[1..].as_chunks::<2>();
                assert!(tail.is_empty());
                for &[at, offset] in changes {
                    assert_eq!(zone.offset(at), offset, "{name} at {at}");
                }
            }
            assert_eq!(
                zone.offset(RULES.cycle),
                zone.offset(RULES.cycle + RULES.period)
            );
        }
    }
}
