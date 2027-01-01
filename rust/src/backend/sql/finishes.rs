use super::*;
use crate::{RunFinish, RunFinishHistory, RunFinishPolicy, RunFinishStore};

impl Session<'_> {
    /// Called exactly once for a terminal edge under the Run lock. The
    /// independent Job, sealed counters and generation commit together.
    pub(super) async fn seal_terminal(&mut self, run: &mut Run) -> Result<()> {
        #[derive(Deserialize)]
        struct Policy {
            on_finish_json: RunFinishPolicy,
        }
        let sql = format!(
            "SELECT on_finish_json FROM {} WHERE id=$1 AND on_finish_json IS NOT NULL",
            self.table("runs")
        );
        let Some(policy) = self
            .query::<Policy>(sql, vec![run.id.as_str().into()])
            .await?
            .pop()
        else {
            return Ok(());
        };
        if run.terminal_generation == i64::MAX {
            return Err(state("terminal generation exhausted"));
        }
        let policy = policy.on_finish_json;
        let (finish, job) = policy.seal(run, &Value::Null);
        let history = self.table("run_finishes");
        self.execute(format!("INSERT INTO {history}
            (run_id,terminal_generation,status,total_items,completed_items,failed_items,cancelled_items,finished_at,job_id)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)"),
            vec![finish.run_id.into(),finish.terminal_generation.into(),reader::label(finish.status).into(),
                 (finish.total_items as i64).into(),(finish.completed_items as i64).into(),
                 (finish.failed_items as i64).into(),(finish.cancelled_items as i64).into(),
                 finish.finished_at.into(),Arg::Text(finish.job_id)]).await?;
        if run.terminal_generation > 16 {
            self.execute(
                format!("DELETE FROM {history} WHERE run_id=$1 AND terminal_generation<=$2"),
                vec![
                    run.id.as_str().into(),
                    (run.terminal_generation - 16).into(),
                ],
            )
            .await?;
        }
        if let Some(job) = job {
            // Only the server-created summary is encoded here; input was
            // validated at submission and may exceed serde_json's u64.
            let raw = format!(
                r#"{{"input":{},"run":{}}}"#,
                policy.payload_json, job.payload_json["run"]
            );
            self.insert_target(&job, &raw, false).await?;
            self.wake().await?;
        }
        Ok(())
    }

    async fn finishes(&mut self, id: &str) -> Result<RunFinishHistory> {
        self.one::<Run>(id, false).await?;
        let sql = format!(
            "SELECT f.*,CASE WHEN f.job_id IS NULL THEN 'skipped' ELSE 'enqueued' END AS outcome,
            j.status AS job_status FROM {} f LEFT JOIN {} j ON j.id=f.job_id WHERE f.run_id=$1
            ORDER BY f.terminal_generation DESC LIMIT 16",
            self.table("run_finishes"),
            self.table("jobs")
        );
        RunFinishHistory::new(id, self.query::<RunFinish>(sql, vec![id.into()]).await?)
    }
}

#[async_trait]
impl<D: Database> RunFinishStore for SqlBackend<D> {
    async fn list_run_finishes(&self, id: &str) -> Result<RunFinishHistory> {
        read!(self, s, s.finishes(id).await)
    }
}

#[cfg(test)]
impl<D: Database> SqlBackend<D> {
    pub(in crate::backend) async fn seed_finishes(
        &self,
        id: &str,
        rows: Vec<RunFinish>,
    ) -> Result<()> {
        atomic!(self, s, {
            s.execute(
                format!(
                    "UPDATE {} SET revision=2147483647 WHERE id='ceiling'",
                    s.table("schedules")
                ),
                vec![],
            )
            .await?;
            s.execute(
                format!(
                    "UPDATE {} SET terminal_generation=$1 WHERE id=$2",
                    s.table("runs")
                ),
                vec![rows[0].terminal_generation.into(), id.into()],
            )
            .await?;
            let history = s.table("run_finishes");
            s.execute(
                format!("DELETE FROM {history} WHERE run_id=$1"),
                vec![id.into()],
            )
            .await?;
            for row in rows {
                s.execute(format!("INSERT INTO {history}
                    (run_id,terminal_generation,status,total_items,completed_items,failed_items,cancelled_items,finished_at,job_id)
                    VALUES ($1,$2,'failed',1,0,1,0,$3,$4)"),
                    vec![id.into(),row.terminal_generation.into(),row.finished_at.into(),Arg::Text(row.job_id)]).await?;
            }
            Ok::<_, JobLoomError>(())
        })
    }
}
