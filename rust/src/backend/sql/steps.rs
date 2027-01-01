//! Serialize all contenders on the Job, including when no step exists yet.
//! SQLite holds BEGIN IMMEDIATE. PostgreSQL must start a fresh snapshot
//! after the Job lock: a preceding writer may have used the final slot.
use super::*;
use crate::{JobStep, JobSteps, StepStore, steps};

#[derive(Deserialize)]
struct Owner {
    locked_until: Option<Time>,
}

#[derive(Deserialize)]
struct ActiveAttempt {
    #[serde(with = "crate::types::ordinal")]
    attempt_no: i64,
    execution_deadline: Option<Time>,
}

#[derive(Deserialize)]
struct Saved {
    raw: String,
    label: Option<String>,
    committed_attempt: i64,
    reused_attempt: Option<i64>,
    size_bytes: usize,
}

#[derive(Deserialize)]
struct Budget {
    count: usize,
    used: usize,
}

impl Session<'_> {
    // Lock Job before Attempt, but never transfer or decode a Job payload
    // for a checkpoint. A missing Job differs from a rejected proof.
    async fn step_owner(&mut self, lease: &JobLease) -> Result<(i64, Time)> {
        let id = lease.job_id.as_str();
        let proof = || {
            vec![
                id.into(),
                lease.attempt_id.as_str().into(),
                lease.fencing_token.into(),
            ]
        };
        let sql = format!(
            "SELECT CASE WHEN status='running' AND active_attempt_id=$2 AND fencing_token=$3
                    THEN locked_until END AS locked_until FROM {} WHERE id=$1{}",
            self.table("jobs"),
            self.lock(false)
        );
        let until = self
            .query::<Owner>(sql, proof())
            .await?
            .pop()
            .ok_or_else(|| missing(id))?
            .locked_until
            .ok_or_else(|| stale(id))?;
        let sql = format!(
            "SELECT attempt_no,execution_deadline FROM {}
             WHERE job_id=$1 AND id=$2 AND fencing_token=$3 AND status='running'{}",
            self.table("attempts"),
            self.lock(false)
        );
        let attempt = self
            .query::<ActiveAttempt>(sql, proof())
            .await?
            .pop()
            .ok_or_else(|| stale(id))?;
        let until = until.min(attempt.execution_deadline.unwrap_or(until));
        if self.now().await? >= until {
            return Err(stale(id));
        }
        if attempt.attempt_no <= 0 {
            return Err(steps::conflict());
        }
        Ok((attempt.attempt_no, until))
    }

    async fn apply_step(
        &mut self,
        lease: &JobLease,
        key: &str,
        commit: Option<(&str, Option<&str>)>,
    ) -> Result<Option<String>> {
        if self.layout.pg {
            self.execute(
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED".into(),
                vec![],
            )
            .await?;
        }
        let id = lease.job_id.as_str();
        let (number, until) = self.step_owner(lease).await?;
        let table = self.table("job_steps");
        // Alias the TEXT result so the general SQLite row codec won't
        // deserialize it like a Job result and lose its exact spelling.
        let sql = format!(
            "SELECT result_json AS raw,label,committed_attempt,reused_attempt,size_bytes
                FROM {table} WHERE job_id=$1 AND step_key=$2{}",
            self.lock(false)
        );
        let saved = self
            .query::<Saved>(sql, vec![id.into(), key.into()])
            .await?
            .pop();
        let budget = if commit.is_some() && saved.is_none() {
            let sql = format!(
                "SELECT count(*) AS count,coalesce(sum(size_bytes),0) AS used
                        FROM {table} WHERE job_id=$1"
            );
            self.query::<Budget>(sql, vec![id.into()]).await?.pop()
        } else {
            None
        };
        // The statement itself might wait on an index, lock or trigger.
        // With both owner rows still locked, a fresh post-write check can
        // abort the transaction rather than publish a late receipt.
        let recheck = |at| if at < until { Ok(at) } else { Err(stale(id)) };
        let now = recheck(self.now().await?)?;
        if let Some(row) = saved {
            if row.raw.len() != row.size_bytes {
                return Err(steps::conflict());
            }
            steps::check_stored(&row.raw)?;
            if let Some((raw, label)) = commit {
                if row.raw != raw || row.label.as_deref() != label {
                    return Err(steps::conflict());
                }
                return Ok(None);
            }
            let previous = row.reused_attempt.unwrap_or(row.committed_attempt);
            if number < previous {
                return Err(steps::conflict());
            }
            if number > previous {
                let sql = format!(
                    "UPDATE {table} SET reused_attempt=$1,reused_at=$2
                    WHERE job_id=$3 AND step_key=$4"
                );
                let changed = self
                    .execute(sql, vec![number.into(), now.into(), id.into(), key.into()])
                    .await?;
                if changed != 1 {
                    return Err(steps::conflict());
                }
                recheck(self.now().await?)?;
            }
            return Ok(Some(row.raw));
        }
        if let Some((raw, label)) = commit {
            let budget = budget.ok_or_else(steps::conflict)?;
            let ordinal = steps::capacity(budget.count, budget.used, raw.len())?;
            let sql = format!("INSERT INTO {table}
                    (job_id, step_key, ordinal, label, result_json, size_bytes, committed_attempt, committed_at)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)");
            let changed = self
                .execute(
                    sql,
                    vec![
                        id.into(),
                        key.into(),
                        (ordinal as i64).into(),
                        Arg::Text(label.map(str::to_owned)),
                        raw.into(),
                        (raw.len() as i64).into(),
                        number.into(),
                        now.into(),
                    ],
                )
                .await?;
            if changed != 1 {
                return Err(steps::conflict());
            }
            recheck(self.now().await?)?;
        }
        Ok(None)
    }

    pub(super) async fn step_timeline(&mut self, id: &str) -> Result<JobSteps> {
        // One statement distinguishes a missing Job from an empty archive.
        // Do not select the private key, output or any Job business fields.
        let sql = format!(
            "SELECT s.ordinal,s.label,s.size_bytes,
                   CAST(s.committed_attempt AS TEXT) AS committed_attempt,s.committed_at,
                   CAST(s.reused_attempt AS TEXT) AS reused_attempt,s.reused_at
                   FROM {} j LEFT JOIN {} s ON j.id=s.job_id WHERE j.id=$1 ORDER BY s.ordinal",
            self.table("jobs"),
            self.table("job_steps")
        );
        let rows = self.query::<Value>(sql, vec![id.into()]).await?;
        if rows.is_empty() {
            return JobSteps::new(id, None);
        }
        let steps = rows
            .into_iter()
            .filter(|v| !v["ordinal"].is_null())
            .map(serde_json::from_value::<JobStep>)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| steps::conflict())?;
        JobSteps::new(id, Some(steps))
    }
}

#[async_trait]
impl<D: Database> StepStore for SqlBackend<D> {
    async fn load_step(&self, lease: &JobLease, key: &str) -> Result<Option<String>> {
        steps::validate(key, None)?;
        atomic!(self, s, s.apply_step(lease, key, None).await)
    }

    async fn commit_step(
        &self,
        lease: &JobLease,
        key: &str,
        result_json: &str,
        label: Option<&str>,
    ) -> Result<()> {
        steps::validate_commit(key, result_json, label)?;
        atomic!(
            self,
            s,
            s.apply_step(lease, key, Some((result_json, label)))
                .await
                .map(|_| ())
        )
    }
}
