use crate::timezone::Zone;
use crate::{
    Result, ScheduleDef,
    backend::{add_ms, instant, invalid},
};
use chrono::{DateTime, Datelike, Duration, Utc};
use croner::Cron;

impl ScheduleDef {
    pub(crate) fn validate_calendar(&self) -> Result<()> {
        crate::canonical_timezone(&self.timezone)?;
        match (&self.cron_expr, self.interval_seconds) {
            (None, Some(1..=2_147_483_647)) => Ok(()),
            (Some(expr), None) if portable_cron(expr) => Ok(()),
            _ => Err(invalid(
                "use one interval or a 5/6-field numeric Cron, e.g. */5 * * * *",
            )),
        }
    }

    /// First instant strictly after `now`, coalescing missed occurrences.
    /// Fixed intervals stay anchored to the observed scheduled instant.
    pub fn next_after(&self, anchor: DateTime<Utc>, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
        self.validate()?;
        if let Some(seconds) = self.interval_seconds {
            let width = seconds as i64 * 1_000;
            let elapsed = (now - anchor).num_milliseconds().max(0);
            return add_ms(anchor, (elapsed / width + 1) * width);
        }
        let zone = Zone::new(&self.timezone)?;
        let cron: Cron = self
            .cron_expr
            .as_deref()
            .unwrap_or_default()
            .parse()
            .map_err(|_| invalid("invalid numeric cron expression"))?;
        // Searching in the target zone directly can shift a nonexistent
        // 02:30 to 03:00. Search wall time first and reject gaps. A repeated
        // time has a single valid fire: the earlier of its two UTC instants.
        let mut wall = zone.wall(instant(now)?)?;
        // Croner stops at year 5000. Yearless patterns repeat after a
        // Gregorian cycle; shift only the search, never the zone or receipt.
        let shift = if wall.year() >= 4900 {
            Duration::days(146_097)
        } else {
            Duration::zero()
        };
        wall -= shift;
        for _ in 0..=86_400 {
            wall = cron
                .find_next_occurrence(&wall, false)
                .map_err(|_| invalid("no future cron occurrence"))?;
            if let Some(fire) = zone.earliest(wall + shift)
                && fire > now
            {
                return instant(fire);
            }
        }
        Err(invalid(
            "no valid wall time after a full day of skipped seconds",
        ))
    }
}

// Validate the shared subset independently of Croner's syntax extensions.
// Only a bare '*' is unrestricted for the day-of-month / weekday OR rule.
fn portable_cron(expr: &str) -> bool {
    const BOUNDS: [(u8, u8); 6] = [(0, 59), (0, 59), (0, 23), (1, 31), (1, 12), (0, 6)];
    if expr.len() > 4096
        || !expr
            .bytes()
            .all(|b| b.is_ascii_digit() || b"* /,-".contains(&b))
    {
        return false;
    }
    let count = expr.split_ascii_whitespace().count();
    if !matches!(count, 5 | 6) {
        return false;
    }
    expr.split_ascii_whitespace().enumerate().all(|(i, field)| {
        let pos = i + 6 - count;
        let (lo, hi) = BOUNDS[pos];
        field.split(',').all(|part| {
            let (base, step) = match part.split_once('/') {
                Some((base, raw)) => {
                    let Ok(step) = raw.parse::<u8>() else {
                        return false;
                    };
                    if step == 0 || step > hi - lo + 1 {
                        return false;
                    }
                    (base, Some(step))
                }
                None => (part, None),
            };
            if base == "*" {
                return part == field && !(matches!(pos, 3 | 5) && step == Some(1));
            }
            if let Some((a, b)) = base.split_once('-') {
                return matches!((a.parse::<u8>(), b.parse::<u8>()),
                    (Ok(a), Ok(b)) if lo <= a && a <= b && b <= hi);
            }
            step.is_none() && base.parse::<u8>().is_ok_and(|n| (lo..=hi).contains(&n))
        })
    })
}
