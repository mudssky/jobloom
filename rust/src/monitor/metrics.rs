use std::fmt::{Display, Write};
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::time::timeout;

use super::Monitor;
use crate::{JobLoomError, Observation, Result};

const BOUNDS: [(u64, &str); 7] = [
    (10, "0.01"),
    (100, "0.1"),
    (1_000, "1"),
    (10_000, "10"),
    (60_000, "60"),
    (300_000, "300"),
    (u64::MAX, "+Inf"),
];

#[derive(Default, Clone, Copy)]
struct Histogram {
    buckets: [u64; BOUNDS.len()],
    sum_ms: u128,
}

fn elapsed_ms(start: DateTime<Utc>, end: DateTime<Utc>) -> u64 {
    (end - start).num_milliseconds().max(0) as u64
}

impl Histogram {
    fn record(&mut self, ms: u64) {
        for (count, (bound, _)) in self.buckets.iter_mut().zip(BOUNDS) {
            if ms <= bound {
                *count = count.saturating_add(1);
            }
        }
        self.sum_ms = self.sum_ms.saturating_add(ms.into());
    }

    fn render(&self, out: &mut String, name: &str) {
        writeln!(out, "# TYPE {name} histogram").unwrap();
        for (count, (_, le)) in self.buckets.iter().zip(BOUNDS) {
            writeln!(out, "{name}_bucket{{le=\"{le}\"}} {count}").unwrap();
        }
        writeln!(out, "{name}_sum {}", self.sum_ms as f64 / 1_000.0).unwrap();
        writeln!(out, "{name}_count {}", self.buckets[BOUNDS.len() - 1]).unwrap();
    }
}

#[derive(Default, Clone, Copy)]
struct Counters {
    wait: Histogram,
    duration: Histogram,
    rescued: u64,
    fencing: u64,
}

/// Constant-size per-Loom registry. Updates happen synchronously; do not
/// derive counters from a lossy stream or hold this lock across a store call.
#[derive(Default)]
pub(crate) struct Registry(Mutex<Counters>);

impl Registry {
    fn counters(&self) -> std::sync::MutexGuard<'_, Counters> {
        self.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    pub(crate) fn claimed(&self, run_at: DateTime<Utc>, started: DateTime<Utc>) {
        self.counters().wait.record(elapsed_ms(run_at, started));
    }

    pub(crate) fn settled(&self, started: DateTime<Utc>, updated: DateTime<Utc>) {
        self.counters()
            .duration
            .record(elapsed_ms(started, updated));
    }

    pub(crate) fn observe(&self, observation: &Observation) {
        match observation {
            Observation::Rescued { jobs, schedules } => {
                let mut snapshot = self.counters();
                snapshot.rescued = snapshot
                    .rescued
                    .saturating_add(jobs.saturating_add(*schedules) as u64);
            }
            Observation::Error {
                code: "fencing_mismatch",
            } => {
                let mut snapshot = self.counters();
                snapshot.fencing = snapshot.fencing.saturating_add(1);
            }
            _ => {}
        }
    }
}

fn render_scalar(out: &mut String, name: &str, kind: &str, value: impl Display) {
    writeln!(out, "# TYPE {name} {kind}\n{name} {value}").unwrap();
}

impl Monitor {
    /// Collect the portable families and scheduler progress. Live depth and lag
    /// reflect the underlying store, not a sum of local event counts. If a
    /// required read fails or times out, the entire scrape is unavailable.
    pub async fn metrics(&self) -> Result<String> {
        let backend = self.loom.backend();
        let gauges = async {
            let queues = backend.queue_stats().await?;
            let schedules = backend.list_schedules().await?;
            let now = backend.now().await?;
            let depth: u128 = queues
                .iter()
                .map(|q| u128::from(q.pending) + u128::from(q.retry_wait))
                .sum();
            let lag = schedules
                .iter()
                .filter(|s| s.enabled && !s.paused)
                .filter_map(|s| s.next_run_at)
                .map(|due| elapsed_ms(due, now))
                .max()
                .unwrap_or(0);
            Ok::<_, JobLoomError>((depth, lag))
        };
        let (depth, lag_ms) = timeout(Duration::from_secs(5), gauges)
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or_else(|| JobLoomError::BackendUnavailable("metrics unavailable".into()))?;
        let degraded = u8::from(self.loom.health().degraded);
        let c = *self.registry.counters();
        let (elapsed, failures) = self.loom.runtime.scan_progress();
        let mut out = String::with_capacity(1400);
        c.wait.render(&mut out, "jobloom_queue_wait_seconds");
        c.duration.render(&mut out, "jobloom_job_duration_seconds");
        render_scalar(&mut out, "jobloom_queue_depth", "gauge", depth);
        render_scalar(
            &mut out,
            "jobloom_schedule_lag_seconds",
            "gauge",
            lag_ms as f64 / 1_000.0,
        );
        render_scalar(
            &mut out,
            "jobloom_lease_rescued_total",
            "counter",
            c.rescued,
        );
        render_scalar(
            &mut out,
            "jobloom_fencing_mismatch_total",
            "counter",
            c.fencing,
        );
        render_scalar(&mut out, "jobloom_backend_degraded", "gauge", degraded);
        render_scalar(
            &mut out,
            "jobloom_scheduler_scan_in_progress_seconds",
            "gauge",
            elapsed,
        );
        render_scalar(
            &mut out,
            "jobloom_scheduler_consecutive_failures",
            "gauge",
            failures,
        );
        Ok(out)
    }
}
