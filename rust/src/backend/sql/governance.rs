use super::*;
use crate::backend::governance::*;

impl Session<'_> {
    /// PostgreSQL row locks cannot protect a missing pause, cap or lease.
    /// Seed by the physical table so schema aliases and other SDKs agree.
    /// SQLite already owns the writer lock from BEGIN IMMEDIATE.
    pub(super) async fn advisory(&mut self, table: &str, value: &str, shared: bool) -> Result<()> {
        if self.layout.pg {
            let kind = if shared { "_shared" } else { "" };
            self.execute(
                format!("SELECT pg_advisory_xact_lock{kind}(hashtextextended($1,to_regclass($2)::oid::bigint))"),
                vec![value.into(), self.table(table).into()],
            ).await?;
        }
        Ok(())
    }

    async fn set_pause(
        &mut self,
        queue: &str,
        kind: Option<&str>,
        paused: bool,
    ) -> Result<QueuePauseState> {
        self.advisory("queue_pauses", queue, false).await?;
        let table = self.table("queue_pauses");
        if paused {
            let now = self.now().await?;
            self.execute(
                format!("INSERT INTO {table} (id,queue,job_type,paused_at) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING"),
                vec![new_id().into(), queue.into(), Arg::Text(kind.map(str::to_owned)), now.into()],
            ).await?;
        } else {
            let mut args = vec![queue.into()];
            let filter = if let Some(kind) = kind {
                args.push(kind.into());
                "job_type=$2"
            } else {
                "job_type IS NULL"
            };
            if self
                .execute(
                    format!("DELETE FROM {table} WHERE queue=$1 AND {filter}"),
                    args,
                )
                .await?
                > 0
            {
                self.wake().await?;
            }
        }
        Ok(QueuePauseState {
            queue: queue.into(),
            job_type: kind.map(str::to_owned),
            paused,
        })
    }

    pub(super) async fn lock_resource(&mut self, key: &str) -> Result<Option<ResourceLimit>> {
        self.advisory("resource_limits", key, false).await?;
        let sql = format!(
            "SELECT * FROM {} WHERE resource_key=$1{}",
            self.table("resource_limits"),
            self.lock(false)
        );
        Ok(self.query(sql, vec![key.into()]).await?.pop())
    }

    async fn cooldown(&mut self, key: &str, ms: i64) -> Result<Time> {
        let row = self
            .lock_resource(key)
            .await?
            .ok_or_else(|| missing("resource"))?;
        let now = self.now().await?;
        let target = add_ms(now, ms)?;
        if let Some(until) = row.cooldown_until
            && until >= target
        {
            return Ok(until);
        }
        self.execute(
            format!(
                "UPDATE {} SET cooldown_until=$1,updated_at=$2 WHERE resource_key=$3",
                self.table("resource_limits")
            ),
            vec![target.into(), now.into(), key.into()],
        )
        .await?;
        Ok(target)
    }

    pub(super) async fn job_by_key(&mut self, queue: &str, key: &str) -> Result<Option<Job>> {
        let sql = format!(
            "SELECT * FROM {} WHERE queue=$1 AND dedup_key=$2 AND status IN ('pending','retry_wait','running')",
            self.table("jobs")
        );
        Ok(self.query(sql, vec![queue.into(), key.into()]).await?.pop())
    }
}

#[async_trait]
impl<D: Database> GovernanceStore for SqlBackend<D> {
    async fn set_pause(
        &self,
        queue: &str,
        kind: Option<&str>,
        paused: bool,
    ) -> Result<QueuePauseState> {
        check_scope(queue, kind)?;
        atomic!(self, s, s.set_pause(queue, kind, paused).await)
    }

    async fn cooldown_resource(&self, key: &str, delay_ms: i64) -> Result<Time> {
        check_cooldown(key, delay_ms)?;
        atomic!(self, s, s.cooldown(key, delay_ms).await)
    }

    async fn get_job_by_dedup_key(&self, queue: &str, key: &str) -> Result<Option<Job>> {
        check_key(queue, key)?;
        read!(self, s, s.job_by_key(queue, key).await)
    }

    async fn cancel_by_dedup_key(
        &self,
        queue: &str,
        key: &str,
        id: &str,
        token: i64,
    ) -> Result<Job> {
        check_key(queue, key)?;
        check_proof(id, token)?;
        atomic!(self, s, s.cancel_by_key(queue, key, id, token).await)
    }

    async fn retry_confirmed(&self, target: &ReplayTarget) -> Result<Job> {
        check_proof(&target.id, target.fencing_token)?;
        atomic!(
            self,
            s,
            s.replay(&target.id, Some(target.fencing_token)).await
        )
    }

    async fn expire_jobs(&self, limit: usize) -> Result<usize> {
        check_limit(limit)?;
        atomic!(self, s, s.expire(limit).await)
    }
}
