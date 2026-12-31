use crate::{
    Result, ScheduleDef,
    backend::{add_ms, instant, invalid},
};
use chrono::{DateTime, TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;

impl ScheduleDef {
    pub(crate) fn validate_calendar(&self) -> Result<()> {
        self.timezone
            .parse::<Tz>()
            .map_err(|_| invalid("invalid IANA timezone"))?;
        if let Some(expr) = &self.cron_expr {
            parse(expr)?;
        }
        Ok(())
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
        let zone = self
            .timezone
            .parse::<Tz>()
            .map_err(|_| invalid("invalid IANA timezone"))?;
        let cron = parse(self.cron_expr.as_deref().unwrap_or_default())?;
        // Searching in the target zone directly can shift a nonexistent
        // 02:30 to 03:00. Search wall time first and reject gaps. A repeated
        // time has a single valid fire: the earlier of its two UTC instants.
        let mut wall = now.with_timezone(&zone).naive_local();
        for _ in 0..=86_400 {
            wall = cron
                .find_next_occurrence(&wall, false)
                .map_err(|_| invalid("no future cron occurrence"))?;
            if let Some(fire) = zone.from_local_datetime(&wall).earliest()
                && fire.to_utc() > now
            {
                return instant(fire.to_utc());
            }
        }
        Err(invalid(
            "no valid wall time after a full day of skipped seconds",
        ))
    }
}

fn parse(expr: &str) -> Result<Cron> {
    // Croner accepts 7 as Sunday; robfig and the portable grammar use 0.
    let day = expr.split_whitespace().next_back().unwrap_or("");
    for segment in day.split(',') {
        for number in segment.split('/').next().unwrap_or("").split('-') {
            if number != "*" && !number.parse::<u8>().is_ok_and(|n| n < 7) {
                return Err(invalid("weekday must use the range 0..6"));
            }
        }
    }
    expr.parse()
        .map_err(|_| invalid("invalid numeric cron expression"))
}
