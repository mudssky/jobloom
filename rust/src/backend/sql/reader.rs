use super::*;
use crate::{DeadJobFilter, QueuePause, QueuePauseFilter};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;

pub(super) fn label(status: impl Serialize) -> String {
    serde_json::to_value(status)
        .expect("status enum")
        .as_str()
        .expect("string enum")
        .into()
}

impl Session<'_> {
    async fn page<T: Record>(
        &mut self,
        fields: &[(&str, Option<String>)],
        page: Page,
        time: &'static str,
    ) -> Result<Vec<T>> {
        page.validate()?;
        let mut sql = format!("SELECT * FROM {} WHERE 1=1", self.table(T::TABLE));
        let mut args = vec![];
        for (column, value) in fields {
            if let Some(value) = value {
                let var = push(&mut args, value.as_str());
                sql.push_str(&format!(" AND {column}={var}"));
            }
        }
        self.ordered_page(sql, args, page, time).await
    }

    async fn ordered_page<T: DeserializeOwned>(
        &mut self,
        mut sql: String,
        mut args: Vec<Arg>,
        page: Page,
        time: &'static str,
    ) -> Result<Vec<T>> {
        let collate = self.by_id();
        if let Some(cursor) = page.before {
            let when = Time::from_timestamp_millis(cursor.before_ms)
                .ok_or_else(|| invalid("invalid page"))?;
            let at = push(&mut args, when);
            let id = push(&mut args, cursor.before_id);
            sql.push_str(&format!(
                " AND ({time}<{at} OR ({time}={at} AND id{collate}<{id}))"
            ));
        }
        let limit = push(&mut args, page.limit as i64);
        sql.push_str(&format!(
            " ORDER BY {time} DESC,id{collate} DESC LIMIT {limit}"
        ));
        self.query(sql, args).await
    }

    async fn dead_jobs(&mut self, f: DeadJobFilter) -> Result<Vec<Job>> {
        f.validate()?;
        let mut sql = format!(
            "SELECT * FROM {} WHERE status='dead' AND run_id IS NULL",
            self.table("jobs")
        );
        let mut args = vec![];
        for (column, value) in [
            ("queue", f.queue),
            ("job_type", f.job_type),
            ("last_error_code", f.error_code),
        ] {
            if let Some(value) = value {
                sql.push_str(&format!(" AND {column}={}", push(&mut args, value)));
            }
        }
        if let Some(from) = f.finished_from {
            sql.push_str(&format!(" AND finished_at>={}", push(&mut args, from)));
        }
        if let Some(before) = f.finished_before {
            sql.push_str(&format!(" AND finished_at<{}", push(&mut args, before)));
        }
        self.ordered_page(sql, args, f.page, "finished_at").await
    }

    async fn stats(&mut self) -> Result<Vec<QueueStats>> {
        #[derive(Deserialize)]
        struct Count {
            queue: String,
            status: JobStatus,
            n: u64,
        }
        let rows = self
            .query::<Count>(
                format!(
                    "SELECT queue,status,count(*) AS n FROM {} GROUP BY queue,status",
                    self.table("jobs")
                ),
                vec![],
            )
            .await?;
        let mut queues = BTreeMap::new();
        for row in rows {
            let counts = queues
                .entry(row.queue.clone())
                .or_insert_with(|| QueueStats {
                    queue: row.queue,
                    pending: 0,
                    running: 0,
                    retry_wait: 0,
                    dead: 0,
                    cancelled: 0,
                    completed: 0,
                });
            match row.status {
                JobStatus::Pending => counts.pending = row.n,
                JobStatus::Running => counts.running = row.n,
                JobStatus::RetryWait => counts.retry_wait = row.n,
                JobStatus::Dead => counts.dead = row.n,
                JobStatus::Cancelled => counts.cancelled = row.n,
                JobStatus::Completed => counts.completed = row.n,
            }
        }
        Ok(queues.into_values().collect())
    }
}

#[async_trait]
impl<D: Database> OpsReader for SqlBackend<D> {
    async fn list_job_steps(&self, job_id: &str) -> Result<crate::JobSteps> {
        read!(self, s, s.step_timeline(job_id).await)
    }

    fn dispatch_reader(&self) -> Option<&dyn crate::DispatchReader> {
        Some(self)
    }
    fn run_finish_store(&self) -> Option<&dyn crate::RunFinishStore> {
        Some(self)
    }
    async fn get_job(&self, id: &str) -> Result<Job> {
        read!(self, s, s.one(id, false).await)
    }
    async fn get_run(&self, id: &str) -> Result<Run> {
        read!(self, s, s.one(id, false).await)
    }
    async fn get_schedule(&self, id: &str) -> Result<ScheduleState> {
        read!(self, s, {
            let row = s.one::<crate::ScheduleRecord>(id, false).await?;
            if row.deleted {
                return Err(missing(id));
            }
            Ok(row.state)
        })
    }
    async fn list_jobs(&self, f: JobFilter) -> Result<Vec<Job>> {
        read!(
            self,
            s,
            s.page(
                &[
                    ("queue", f.queue),
                    ("status", f.status.map(label)),
                    ("job_type", f.job_type),
                    ("run_id", f.run_id)
                ],
                f.page,
                "created_at"
            )
            .await
        )
    }
    async fn list_queue_pauses(&self, f: QueuePauseFilter) -> Result<Vec<QueuePause>> {
        f.validate()?;
        read!(
            self,
            s,
            s.page(&[("queue", f.queue)], f.page, "paused_at").await
        )
    }

    async fn preview_dead_jobs(&self, filter: DeadJobFilter) -> Result<Vec<Job>> {
        read!(self, s, s.dead_jobs(filter).await)
    }

    async fn list_runs(&self, f: RunFilter) -> Result<Vec<Run>> {
        read!(
            self,
            s,
            s.page(&[("status", f.status.map(label))], f.page, "created_at")
                .await
        )
    }
    async fn list_attempts(&self, id: &str, page: Page) -> Result<Vec<Attempt>> {
        read!(self, s, {
            s.one::<Job>(id, false).await?;
            s.page(&[("job_id", Some(id.into()))], page, "started_at")
                .await
        })
    }
    async fn list_schedule_runs(&self, id: &str, page: Page) -> Result<Vec<ScheduleRun>> {
        read!(self, s, {
            s.one::<ScheduleState>(id, false).await?;
            s.page(&[("schedule_id", Some(id.into()))], page, "started_at")
                .await
        })
    }
    async fn list_schedules(&self) -> Result<Vec<ScheduleState>> {
        read!(
            self,
            s,
            s.query(
                format!(
                    "SELECT * FROM {} WHERE NOT deleted ORDER BY id{}",
                    s.table("schedules"),
                    s.by_id()
                ),
                vec![]
            )
            .await
        )
    }
    async fn queue_stats(&self) -> Result<Vec<QueueStats>> {
        read!(self, s, s.stats().await)
    }
    async fn list_workers(&self, filter: WorkerFilter) -> Result<Vec<Worker>> {
        read!(self, s, s.list_workers(filter).await)
    }
    async fn list_configs(&self, filter: crate::ConfigFilter) -> Result<Vec<crate::ConfigEntry>> {
        read!(self, s, s.list_configs(filter).await)
    }
    async fn list_config_schemas(&self) -> Result<Vec<crate::ConfigSchema>> {
        read!(self, s, s.list_config_schemas().await)
    }
}

#[derive(Deserialize)]
struct Cached {
    value_json: Value,
}

#[async_trait]
impl<D: Database> CacheStore for SqlBackend<D> {
    async fn cache_get(&self, key: &str) -> Result<Option<Value>> {
        if key.is_empty() {
            return Err(invalid("empty cache key"));
        }
        read!(self, s, {
            let now = s.now().await?;
            let sql = format!(
                "SELECT value_json FROM {} WHERE cache_key=$1 AND (expires_at IS NULL OR expires_at>$2)",
                s.table("cache")
            );
            Ok(s.query::<Cached>(sql, vec![key.into(), now.into()])
                .await?
                .pop()
                .map(|r| r.value_json))
        })
    }
    async fn cache_set(&self, key: &str, value: Value, expires: Option<Time>) -> Result<()> {
        if key.is_empty() {
            return Err(invalid("empty cache key"));
        }
        let expiry = expires.map(instant).transpose()?;
        atomic!(self,s,async {
            let now=s.now().await?;
            let sql=format!("INSERT INTO {} (cache_key,value_json,expires_at,created_at) VALUES ($1,$2,$3,$4)
             ON CONFLICT(cache_key) DO UPDATE SET value_json=excluded.value_json,expires_at=excluded.expires_at,created_at=excluded.created_at",s.table("cache"));
            s.execute(sql,vec![key.into(),Arg::Json(Some(value)),Arg::Time(expiry),now.into()]).await.map(|_|())
        }.await)
    }
}
