//! Bounded scans of terminal IDs, never all payloads under the memory lock.
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};

use async_trait::async_trait;

use super::{Instant, MemoryBackend, MemoryState};
use crate::backend::retention::Cutoffs;
use crate::{
    CleanupReport, Job, JobStatus, LeaderGuard, Result, RetentionPolicy, RetentionStore,
    ScheduleRunStatus,
};

#[derive(Default)]
pub(super) struct Terminal {
    pub jobs: Sweep,
    pub runs: Sweep,
    pub history: BTreeSet<(Instant, String, String)>,
}

// A disabled receipt/DLQ window can protect an old row forever. Continue
// past it on later passes rather than inspecting the first page forever.
#[derive(Default)]
pub(super) struct Sweep {
    ids: BTreeSet<String>,
    after: Option<String>,
}

impl Sweep {
    pub fn set(&mut self, id: &str, terminal: bool) {
        if terminal {
            self.ids.insert(id.to_owned());
        } else {
            self.ids.remove(id);
            if self.ids.is_empty() {
                self.after = None;
            }
        }
    }

    fn candidate(&self) -> Option<String> {
        self.after
            .as_ref()
            .and_then(|id| {
                self.ids
                    .range::<String, _>((Excluded(id), Unbounded))
                    .next()
            })
            .or_else(|| self.ids.first())
            .cloned()
    }
}

fn eligible(job: &Job, cutoffs: &Cutoffs, parent: Option<Instant>) -> bool {
    job.active_attempt_id.is_none()
        && job.locked_by.is_none()
        && job.locked_until.is_none()
        && cutoffs.eligible(
            job.status,
            job.finished_at,
            job.submission_id.is_some(),
            parent,
        )
}

impl MemoryState {
    fn remove_job(&mut self, id: &str) {
        let job = self.jobs.remove(id).expect("checked terminal job");
        self.attempts.remove(id);
        self.steps.remove(id);
        if let Some(key) = job.receipt()
            && self.receipts.get(&key) == Some(&job.id)
        {
            self.receipts.remove(&key);
        }
        // A more recent active Job can own the same key.
        if let Some(key) = job.key()
            && self.active_keys.get(&key) == Some(&job.id)
        {
            self.active_keys.remove(&key);
        }
        if self
            .waiting
            .get(&job.queue)
            .is_some_and(super::waiting::Waiting::empty)
        {
            self.waiting.remove(&job.queue);
        }
    }

    fn prune_standalone(&mut self, cutoffs: &Cutoffs, limit: usize) -> usize {
        let mut jobs = 0;
        for _ in 0..self.terminal.jobs.ids.len().min(64) {
            let Some(id) = self.terminal.jobs.candidate() else {
                break;
            };
            self.terminal.jobs.after = Some(id.clone());
            if self
                .jobs
                .get(&id)
                .is_some_and(|job| job.run_id.is_none() && eligible(job, cutoffs, None))
            {
                self.terminal.jobs.set(&id, false);
                self.remove_job(&id);
                jobs += 1;
                if jobs == limit {
                    break;
                }
            }
        }
        jobs
    }

    fn prune_groups(&mut self, cutoffs: &Cutoffs, limit: usize, report: &mut CleanupReport) {
        let Some(expired) = cutoffs.jobs else { return };
        let mut remaining = 1024;
        for _ in 0..self.terminal.runs.ids.len().min(64) {
            let Some(id) = self.terminal.runs.candidate() else {
                break;
            };
            let run = &self.runs[&id];
            let members = &self.members[&id];
            if !run.status.terminal()
                || run.running_items != 0
                || run.finished_at.is_none_or(|t| t > expired)
                || !(1..=1024).contains(&members.len())
                || run.total_items != members.len() as u64
            {
                self.terminal.runs.after = Some(id);
                continue;
            }
            if members.len() > remaining {
                break; // Start at this complete group next time.
            }
            remaining -= members.len();
            self.terminal.runs.after = Some(id.clone());
            let (mut completed, mut failed, mut cancelled) = (0, 0, 0);
            let allowed = members.iter().all(|member| {
                let Some(job) = self.jobs.get(member) else {
                    return false;
                };
                match job.status {
                    JobStatus::Completed => completed += 1,
                    JobStatus::Dead => failed += 1,
                    JobStatus::Cancelled => cancelled += 1,
                    _ => return false,
                }
                job.run_id.as_ref() == Some(&id) && eligible(job, cutoffs, run.finished_at)
            });
            if !allowed
                || (completed, failed, cancelled)
                    != (run.completed_items, run.failed_items, run.cancelled_items)
            {
                continue;
            }
            let members = self.members.remove(&id).expect("checked membership");
            report.jobs += members.len();
            for member in members {
                self.remove_job(&member);
            }
            self.terminal.runs.set(&id, false);
            self.runs.remove(&id);
            self.finish_policies.remove(&id);
            self.finishes.remove(&id);
            report.runs += 1;
            if report.runs == limit {
                break;
            }
        }
    }

    fn prune_workers(&mut self, cutoffs: &Cutoffs, now: Instant, limit: usize) -> usize {
        let Some(before) = cutoffs.workers else {
            return 0;
        };
        let mut count = 0;
        // Discovery and removal share the same mutex; no re-registration or
        // heartbeat can intervene. Never walk the full Worker inventory.
        for _ in 0..limit {
            let Some((expiry, id)) = self.worker_expiries.first() else {
                break;
            };
            if *expiry > before {
                break;
            }
            if self
                .workers
                .get(id)
                .is_some_and(|row| row.expires_at == *expiry && row.offline(now))
            {
                self.workers.remove(id);
                count += 1;
            }
            self.worker_expiries.pop_first();
        }
        count
    }

    fn prune_history(&mut self, cutoffs: &Cutoffs, limit: usize) -> usize {
        let Some(expired) = cutoffs.history else {
            return 0;
        };
        let mut count = 0;
        while count < limit {
            let Some((at, sid, id)) = self.terminal.history.first() else {
                break;
            };
            if *at > expired {
                break;
            }
            let rows = self.schedule_runs.get_mut(sid).expect("execution history");
            let row = &rows[id];
            if row.status == ScheduleRunStatus::Running
                || row.locked_until.is_some()
                || row.finished_at != Some(*at)
                || self.schedules[sid].running_run_id.as_ref() == Some(id)
            {
                break;
            }
            rows.remove(id);
            self.deliveries.remove(id);
            self.terminal.history.pop_first();
            count += 1;
        }
        count
    }
}

#[async_trait]
impl RetentionStore for MemoryBackend {
    async fn cleanup(&self, policy: RetentionPolicy) -> Result<CleanupReport> {
        self.prune(policy, None)
    }

    async fn cleanup_guarded(
        &self,
        policy: RetentionPolicy,
        guard: &LeaderGuard,
    ) -> Result<CleanupReport> {
        self.prune(policy, Some(guard))
    }
}

impl MemoryBackend {
    fn prune(&self, policy: RetentionPolicy, proof: Option<&LeaderGuard>) -> Result<CleanupReport> {
        policy.validate()?;
        let mut state = self.lock()?;
        let now = self.current_time();
        crate::backend::retention::verify_maintenance(
            state.leaders.get("maintenance"),
            proof,
            now,
        )?;
        let mut report = CleanupReport::default();
        if policy.disabled() {
            return Ok(report);
        }
        let cutoffs = policy.cutoffs(now);
        if cutoffs.jobs.is_some() || cutoffs.dead.is_some() {
            report.jobs = state.prune_standalone(&cutoffs, policy.limit);
            state.prune_groups(&cutoffs, policy.limit, &mut report);
        }
        report.workers = state.prune_workers(&cutoffs, now, policy.limit);
        report.schedule_runs = state.prune_history(&cutoffs, policy.limit);
        Ok(report)
    }
}
