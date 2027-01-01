//! One write transaction, with no payload/result columns in the working set.
//! Parent locks serialize clone, replay and member changes. A skipped member
//! makes its entire group ineligible, even if every other row was locked.
use super::*;
use crate::backend::retention::{Cutoffs, verify_maintenance};
use crate::{CleanupReport, RetentionPolicy, RetentionStore};

#[derive(Deserialize)]
struct Group {
    id: String,
    total_items: usize,
    completed_items: usize,
    failed_items: usize,
    cancelled_items: usize,
    finished_at: Time,
}

#[derive(Deserialize)]
struct Candidate {
    id: String,
    run_id: Option<String>,
    status: JobStatus,
    finished_at: Option<Time>,
    submission_id: Option<String>,
}

#[derive(Deserialize, PartialEq)]
struct Registration {
    worker_id: String,
    started_at: Time,
    last_heartbeat_at: Time,
    expires_at: Time,
    updated_at: Time,
}

#[derive(Deserialize)]
struct History {
    id: String,
    finished_at: Time,
}

impl Candidate {
    fn eligible(&self, cutoffs: &Cutoffs, group: Option<Time>) -> bool {
        cutoffs.eligible(
            self.status,
            self.finished_at,
            self.submission_id.is_some(),
            group,
        )
    }
}

impl Group {
    fn eligible(&self, cutoffs: &Cutoffs, members: &[Candidate]) -> bool {
        if cutoffs.jobs.is_none_or(|t| self.finished_at > t) {
            return false;
        }
        let (mut done, mut dead, mut cancelled) = (0, 0, 0);
        for row in members
            .iter()
            .filter(|j| j.run_id.as_ref() == Some(&self.id))
        {
            if !row.eligible(cutoffs, Some(self.finished_at)) {
                return false;
            }
            match row.status {
                JobStatus::Completed => done += 1,
                JobStatus::Dead => dead += 1,
                JobStatus::Cancelled => cancelled += 1,
                _ => return false,
            }
        }
        done + dead + cancelled == self.total_items
            && (done, dead, cancelled)
                == (
                    self.completed_items,
                    self.failed_items,
                    self.cancelled_items,
                )
    }
}

// A NULL cutoff never expires. The corresponding IS NOT TRUE in the Run
// anti-join is important: NOT NULL alone would miss a protected member.
fn windows(cutoffs: &Cutoffs, limit: usize) -> Vec<Arg> {
    vec![
        Arg::Time(cutoffs.jobs),
        Arg::Time(cutoffs.dead),
        Arg::Time(cutoffs.receipts),
        (limit as i64).into(),
    ]
}

impl Session<'_> {
    async fn lock_groups(
        &mut self,
        cutoffs: &Cutoffs,
        limit: usize,
    ) -> Result<(Vec<Group>, Vec<Candidate>)> {
        if cutoffs.jobs.is_none() {
            return Ok((vec![], vec![]));
        }
        let runs = self.table("runs");
        let jobs = self.table("jobs");
        let lock = self.lock(true);
        // Filter protected groups before LIMIT so an old retained DLQ
        // member cannot permanently hide later fully eligible Runs.
        let sql = format!(
            "SELECT r.id,r.total_items,r.completed_items,r.failed_items,r.cancelled_items,r.finished_at
             FROM {runs} r WHERE r.status IN ('completed','partial_failed','failed','cancelled')
               AND r.running_items=0 AND r.total_items BETWEEN 1 AND 1024 AND r.finished_at <= $1
               AND NOT EXISTS (
                 SELECT 1 FROM {jobs} j WHERE j.run_id=r.id AND (
                   ((j.status IN ('completed','cancelled') AND j.finished_at <= $1)
                     OR (j.status='dead' AND j.finished_at <= $2 AND r.finished_at <= $2))
                   AND (j.submission_id IS NULL OR (j.finished_at <= $3 AND r.finished_at <= $3))
                 ) IS NOT TRUE)
               AND (SELECT count(*) FROM {jobs} j WHERE j.run_id=r.id)=r.total_items
             ORDER BY r.finished_at,r.id LIMIT $4{lock}");
        let mut groups: Vec<Group> = self.query(sql, windows(cutoffs, limit)).await?;
        let mut remaining = 1024;
        groups.retain(|group| {
            if group.total_items > remaining {
                return false;
            }
            remaining -= group.total_items;
            true
        });
        if groups.is_empty() {
            return Ok((groups, vec![]));
        }
        let mut args = vec![];
        let ids = placeholders(&mut args, groups.iter().map(|r| r.id.as_str()));
        let sql = format!(
            "SELECT id,run_id,status,finished_at,submission_id FROM {jobs}
             WHERE run_id IN ({ids}) ORDER BY run_id,id{lock}"
        );
        Ok((groups, self.query(sql, args).await?))
    }

    async fn lock_standalone(&mut self, cutoffs: &Cutoffs, limit: usize) -> Result<Vec<Candidate>> {
        if cutoffs.jobs.is_none() && cutoffs.dead.is_none() {
            return Ok(vec![]);
        }
        let sql = format!(
            "SELECT id,run_id,status,finished_at,submission_id FROM {}
             WHERE run_id IS NULL AND status IN ('completed','dead','cancelled')
               AND ((status IN ('completed','cancelled') AND finished_at <= $1)
                   OR (status='dead' AND finished_at <= $2))
               AND (submission_id IS NULL OR finished_at <= $3)
             ORDER BY finished_at,id LIMIT $4{}",
            self.table("jobs"),
            self.lock(true)
        );
        self.query(sql, windows(cutoffs, limit)).await
    }

    async fn lock_history(&mut self, cutoffs: &Cutoffs, limit: usize) -> Result<Vec<History>> {
        let Some(before) = cutoffs.history else {
            return Ok(vec![]);
        };
        let sql = format!(
            "SELECT e.id,e.finished_at FROM {} e
             WHERE e.status <> 'running' AND e.locked_until IS NULL AND e.finished_at <= $1
             AND NOT EXISTS (SELECT 1 FROM {} s WHERE s.id=e.schedule_id AND s.running_run_id=e.id)
             ORDER BY e.finished_at,e.id LIMIT $2{}",
            self.table("schedule_runs"),
            self.table("schedules"),
            self.lock(true)
        );
        self.query(sql, vec![before.into(), (limit as i64).into()])
            .await
    }

    async fn remove(
        &mut self,
        table: &'static str,
        column: &'static str,
        ids: &[String],
        expected: usize,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut args = vec![];
        let params = placeholders(&mut args, ids.iter().map(String::as_str));
        let sql = format!(
            "DELETE FROM {} WHERE {column} IN ({params})",
            self.table(table)
        );
        if self.execute(sql, args).await? != expected as u64 {
            return Err(state("retention membership changed"));
        }
        Ok(())
    }

    async fn lock_workers(&mut self, cutoffs: &Cutoffs, limit: usize) -> Result<Vec<Registration>> {
        let Some(at) = cutoffs.workers else {
            return Ok(Vec::new());
        };
        let table = self.table("workers");
        let fields = "worker_id,started_at,last_heartbeat_at,expires_at,updated_at";
        let sql = format!(
            "SELECT {fields} FROM {table} WHERE expires_at<=$1
            ORDER BY expires_at,worker_id{} LIMIT $2",
            self.by_id()
        );
        let seen = self
            .query::<Registration>(sql, vec![at.into(), (limit as i64).into()])
            .await?;
        if seen.is_empty() || !self.layout.pg {
            // BEGIN IMMEDIATE already excludes all concurrent SQLite writers.
            return Ok(seen);
        }
        let mut args = vec![];
        let ids = placeholders(&mut args, seen.iter().map(|w| w.worker_id.as_str()));
        let sql = format!(
            "SELECT {fields} FROM {table} WHERE worker_id IN ({ids}){}",
            self.lock(true)
        );
        let locked = self.query::<Registration>(sql, args).await?;
        // Upserts can preserve worker_id AND started_at. Never transfer an
        // earlier observation to a replacement or a refreshed registration.
        Ok(locked.into_iter().filter(|w| seen.contains(w)).collect())
    }

    async fn prune(
        &mut self,
        policy: RetentionPolicy,
        proof: Option<&LeaderGuard>,
    ) -> Result<CleanupReport> {
        self.advisory("leader_leases", "maintenance", true).await?;
        let current = self.guard("maintenance").await?;
        let now = self.now().await?;
        verify_maintenance(current.as_ref(), proof, now)?;
        if policy.disabled() {
            return Ok(CleanupReport::default());
        }
        let scan = policy.cutoffs(now);
        let workers = self.lock_workers(&scan, policy.limit).await?;
        let (groups, members) = self.lock_groups(&scan, policy.limit).await?;
        let jobs = self.lock_standalone(&scan, policy.limit).await?;
        let history = self.lock_history(&scan, policy.limit).await?;

        // Use a fresh clock while all selected rows are locked. The scan
        // timestamp was only an optimization; clocks can move backwards.
        let now = self.now().await?;
        verify_maintenance(current.as_ref(), proof, now)?;
        let cutoffs = policy.cutoffs(now);
        let workers: Vec<_> = workers
            .into_iter()
            .filter(|w| cutoffs.workers.is_some_and(|at| w.expires_at <= at))
            .map(|w| w.worker_id)
            .collect();
        let mut runs = vec![];
        let mut removed_members = 0;
        for group in groups {
            if group.eligible(&cutoffs, &members) {
                removed_members += group.total_items;
                runs.push(group.id);
            }
        }
        let standalone: Vec<_> = jobs
            .into_iter()
            .filter(|j| j.run_id.is_none() && j.eligible(&cutoffs, None))
            .map(|j| j.id)
            .collect();
        let executions: Vec<_> = history
            .into_iter()
            .filter(|row| cutoffs.history.is_some_and(|t| row.finished_at <= t))
            .map(|row| row.id)
            .collect();
        // The v1 foreign key cascades Attempts. parent_run_id is provenance,
        // not a foreign key: independently admitted descendants survive.
        self.remove("jobs", "run_id", &runs, removed_members)
            .await?;
        self.remove("runs", "id", &runs, runs.len()).await?;
        self.remove("jobs", "id", &standalone, standalone.len())
            .await?;
        self.remove("schedule_runs", "id", &executions, executions.len())
            .await?;
        self.remove("workers", "worker_id", &workers, workers.len())
            .await?;
        // Roll the entire transaction back if this batch outlived its term.
        verify_maintenance(current.as_ref(), proof, self.now().await?)?;
        Ok(CleanupReport {
            workers: workers.len(),
            jobs: standalone.len() + removed_members,
            runs: runs.len(),
            schedule_runs: executions.len(),
        })
    }
}

#[async_trait]
impl<D: Database> RetentionStore for SqlBackend<D> {
    async fn cleanup(&self, policy: RetentionPolicy) -> Result<CleanupReport> {
        policy.validate()?;
        atomic!(self, session, session.prune(policy, None).await)
    }
    async fn cleanup_guarded(
        &self,
        policy: RetentionPolicy,
        guard: &LeaderGuard,
    ) -> Result<CleanupReport> {
        policy.validate()?;
        atomic!(self, session, session.prune(policy, Some(guard)).await)
    }
}
