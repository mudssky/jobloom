//! Physical deletion has an independent term and cadence. No background
//! task is started by a reader, controller or policy constructor.
use std::time::Duration;
use tokio::time::sleep;

use crate::{CancellationToken, JobLoom, LeaderGuard, Result, RetentionPolicy, invalid};

/// Optional bounded automatic cleanup. The lease lasts three intervals
/// (at least one second) and is renewed before each pass.
#[derive(Clone, Copy, Debug)]
pub struct MaintenanceOptions {
    /// Delay after the preceding pass; no catch-up sweeps.
    pub interval: Duration,
    /// Zero windows retain the corresponding class indefinitely.
    pub policy: RetentionPolicy,
}

impl MaintenanceOptions {
    pub(super) fn validate(self) -> Result<()> {
        self.policy.validate()?;
        if !(1..=86_400_000).contains(&self.interval.as_millis())
            || !self.interval.subsec_nanos().is_multiple_of(1_000_000)
        {
            return Err(invalid(
                "maintenance requires 1..=86400000 integral milliseconds",
            ));
        }
        Ok(())
    }
}

impl JobLoom {
    pub(super) async fn maintainer(&self, options: MaintenanceOptions, stop: CancellationToken) {
        let locks = self
            .backend
            .leader_lock()
            .expect("validated maintenance lease");
        let store = self
            .backend
            .retention_store()
            .expect("validated retention store");
        let ttl = (options.interval.as_millis() as i64 * 3).max(1000);
        let mut term: Option<LeaderGuard> = None;
        while !stop.is_cancelled() {
            let result = match &term {
                Some(guard) => locks.renew(guard, ttl).await,
                None => {
                    locks
                        .try_acquire("maintenance", &self.instance_id, ttl)
                        .await
                }
            };
            term = result.unwrap_or_else(|err| {
                self.observe_error(&err);
                None
            });
            if let Some(guard) = &term
                && !stop.is_cancelled()
                && let Err(error) = store.cleanup_guarded(options.policy, guard).await
            {
                self.observe_error(&error);
                // Lost or uncertain authority: never retry this pass. Allow
                // expiry and a fresh election before doing any more work.
                term = None;
            }
            tokio::select! {
                () = stop.cancelled() => break,
                () = sleep(options.interval) => {}
            }
        }
        if let Some(guard) = term
            && let Err(error) = locks.release(&guard).await
        {
            self.observe_error(&error);
        }
    }
}
