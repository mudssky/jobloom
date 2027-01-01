//! Schedule -> scheduler term -> target Job, always in this order. The
//! independent admission lives in the same transaction as its receipt.
use super::*;
use crate::dispatch::{
    DeliveryOutcome, DispatchReader, DispatchRequest, DispatchStore, DispatchTrigger, DueSchedules,
    EnqueueTarget, ScheduleDefinition, ScheduleDelivery, ScheduleKind, ScheduleRecord, validate_id,
};
use serde::Serialize;

impl Record for ScheduleRecord {
    const TABLE: &'static str = "schedules";
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    #[serde(flatten)]
    run: ScheduleRun,
    schedule_revision: i64,
    delivery_outcome: DeliveryOutcome,
    job_id: String,
}

impl Record for Receipt {
    const TABLE: &'static str = "schedule_runs";
}

impl Session<'_> {
    /// Private definitions are text, while actual PG Jobs are JSONB. Reject
    /// unsupported values (e.g. escaped NUL) before accepting a definition
    /// or a Run that would otherwise be impossible to settle.
    pub(super) async fn check_dispatch_input(&mut self, payload: &str) -> Result<()> {
        if self.layout.pg {
            self.query::<Value>(
                "SELECT $1::text::jsonb IS NOT NULL AS valid".into(),
                vec![payload.into()],
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn register(
        &mut self,
        def: ScheduleDef,
        target: Option<EnqueueTarget>,
        expected: Option<i64>,
        initial: Option<Time>,
    ) -> Result<ScheduleRecord> {
        if let Some(target) = &target {
            target.validate()?;
            self.check_dispatch_input(&target.payload_json).await?;
        }
        // The unique index serializes creation even when no row exists.
        if expected.unwrap_or_default() == 0 {
            let new = ScheduleRecord::write(
                None,
                def.clone(),
                target.clone(),
                expected,
                initial,
                self.now().await?,
            )?;
            if self.insert(std::slice::from_ref(&new), true).await? == 1 {
                if new.target_kind == ScheduleKind::Enqueue
                    && new.next_run_at <= Some(self.now().await?)
                {
                    return Err(crate::dispatch::stale());
                }
                return Ok(new);
            }
            if expected.is_some() {
                return Err(crate::dispatch::stale());
            }
        }
        let old = self
            .one::<ScheduleRecord>(&def.id, true)
            .await
            .map_err(|e| match e {
                JobLoomError::NotFound(_) => crate::dispatch::stale(),
                e => e,
            })?;
        let revision = old.revision;
        let row =
            ScheduleRecord::write(Some(old), def, target, expected, initial, self.now().await?)?;
        if row.revision != revision {
            self.redefine(&row).await?;
        }
        Ok(row)
    }

    pub(super) async fn pause(
        &mut self,
        id: &str,
        expected: Option<i64>,
        paused: bool,
    ) -> Result<ScheduleRecord> {
        let mut row = self.one::<ScheduleRecord>(id, true).await?;
        row.set_pause(expected, paused, self.now().await?)?;
        self.update(&row).await?;
        Ok(row)
    }

    async fn retire(&mut self, id: &str, expected: i64) -> Result<ScheduleRecord> {
        let mut row = self.one::<ScheduleRecord>(id, true).await?;
        let sql = format!(
            "SELECT id FROM {} WHERE schedule_id=$1 AND status='running' LIMIT 1",
            self.table("schedule_runs")
        );
        let busy = !self.query::<Value>(sql, vec![id.into()]).await?.is_empty();
        row.retire(expected, busy, self.now().await?)?;
        self.update(&row).await?;
        Ok(row)
    }

    async fn due(&mut self, req: DueSchedules) -> Result<Vec<ScheduleRecord>> {
        req.validate()?;
        let cutoff = if self.layout.pg {
            req.cutoff
        } else {
            req.cutoff.min(millis(Utc::now()))
        };
        let mut args = vec![cutoff.into()];
        let collation = self.by_id();
        let mut sql = format!(
            "SELECT * FROM {} WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted
            AND next_run_at IS NOT NULL AND next_run_at<=$1",
            self.table("schedules")
        );
        if self.layout.pg {
            sql.push_str(" AND next_run_at<=statement_timestamp()");
        }
        if let Some(after) = req.after {
            let at = push(&mut args, after.next_run_at);
            let id = push(&mut args, after.id);
            sql.push_str(&format!(" AND (next_run_at,id{collation})>({at},{id})"));
        }
        let limit = push(&mut args, req.limit as i64);
        sql.push_str(&format!(
            " ORDER BY next_run_at,id{collation} LIMIT {limit}"
        ));
        self.query(sql, args).await
    }

    async fn definitions(&mut self, id: Option<&str>) -> Result<Vec<ScheduleDefinition>> {
        let mut args = Vec::new();
        let filter = if let Some(id) = id {
            validate_id(id)?;
            args.push(id.into());
            "id=$1"
        } else {
            "NOT deleted"
        };
        let sql = format!(
            "SELECT * FROM {} WHERE {filter} ORDER BY id{}",
            self.table("schedules"),
            self.by_id()
        );
        Ok(self
            .query::<ScheduleRecord>(sql, args)
            .await?
            .iter()
            .map(ScheduleDefinition::from)
            .collect())
    }

    fn delivery_query(&self) -> String {
        format!("SELECT r.id,r.schedule_id,r.schedule_revision AS revision,r.trigger_source,r.scheduled_for,
            r.started_at,r.delivery_outcome AS outcome,r.job_id,j.status AS job_status
            FROM {} r LEFT JOIN {} j ON j.id=r.job_id WHERE r.delivery_outcome IS NOT NULL",
            self.table("schedule_runs"),self.table("jobs"))
    }

    async fn deliveries(&mut self, id: &str, page: Page) -> Result<Vec<ScheduleDelivery>> {
        page.validate()?;
        self.one::<ScheduleState>(id, false).await?;
        let mut sql = self.delivery_query() + " AND r.schedule_id=$1";
        let mut args = vec![id.into()];
        let collation = self.by_id();
        if let Some(cursor) = page.before {
            let at = push(
                &mut args,
                Time::from_timestamp_millis(cursor.before_ms)
                    .ok_or_else(|| invalid("invalid cursor"))?,
            );
            let key = push(&mut args, cursor.before_id);
            sql.push_str(&format!(" AND (r.started_at,r.id{collation})<({at},{key})"));
        }
        let limit = push(&mut args, page.limit as i64);
        sql.push_str(&format!(
            " ORDER BY r.started_at DESC,r.id{collation} DESC LIMIT {limit}"
        ));
        self.query(sql, args).await
    }

    pub(super) async fn trim_schedule_history(&mut self, id: &str) -> Result<()> {
        let table = self.table("schedule_runs");
        let sql=format!("DELETE FROM {table} WHERE id IN (SELECT id FROM {table}
            WHERE schedule_id=$1 AND status<>'running' ORDER BY started_at DESC,id{} DESC LIMIT 2147483647 OFFSET 100)",self.by_id());
        self.execute(sql, vec![id.into()]).await?;
        Ok(())
    }

    async fn dispatch_target(
        &mut self,
        target: &EnqueueTarget,
        now: Time,
    ) -> Result<(Job, DeliveryOutcome)> {
        let job = target.new_job(now, Value::Null);
        for _ in 0..4 {
            if self.insert_target(&job, &target.payload_json, true).await? == 1 {
                return Ok((job, DeliveryOutcome::Enqueued));
            }
            let Some(key) = &target.dedup_key else {
                return Err(JobLoomError::AlreadyExists("job ID".into()));
            };
            // A compatible hit is an immutable association, not an ordinary
            // enqueue bump. Retry only an index conflict whose owner left
            // between statements, never a failed or ambiguous commit.
            let sql = format!(
                "SELECT * FROM {} WHERE queue=$1 AND dedup_key=$2 AND status IN
                ('pending','retry_wait','running'){}",
                self.table("jobs"),
                self.lock(false)
            );
            if let Some(owner) = self
                .query::<Job>(sql, vec![target.queue.as_str().into(), key.as_str().into()])
                .await?
                .pop()
            {
                target.check_owner(&owner, self.now().await?)?;
                return Ok((owner, DeliveryOutcome::Deduplicated));
            }
        }
        Err(JobLoomError::AlreadyExists("contended target".into()))
    }

    async fn dispatch(&mut self, req: DispatchRequest) -> Result<ScheduleDelivery> {
        req.validate()?;
        let mut schedule = self.one::<ScheduleRecord>(&req.schedule_id, true).await?;
        schedule.observed(req.expected_revision)?;
        let automatic = matches!(req.trigger, DispatchTrigger::Automatic { .. });
        let proof = if automatic && schedule.def.mode == ScheduleMode::Leader {
            self.guard("scheduler").await?
        } else {
            None
        };
        let now = self.now().await?;
        let target = schedule.check_dispatch(&req, proof.as_ref(), now)?;
        let run_id = req.run_id();
        if !automatic {
            let sql = self.delivery_query() + " AND r.id=$1";
            if let Some(receipt) = self
                .query::<ScheduleDelivery>(sql, vec![run_id.as_str().into()])
                .await?
                .pop()
            {
                req.prior(&receipt)?;
                return Ok(receipt);
            }
        }
        let (job, outcome) = self.dispatch_target(target, now).await?;
        // The unique dedup index or active owner may have made us wait.
        // Recheck the original proof; a late proposal rolls back admission.
        let current = self.now().await?;
        schedule.check_dispatch(&req, proof.as_ref(), current)?;
        if outcome == DeliveryOutcome::Deduplicated {
            target.check_owner(&job, current)?;
        }
        let (run, receipt) = schedule.deliver(&req, run_id, &job, outcome, now);
        let row = Receipt {
            run,
            schedule_revision: schedule.revision,
            delivery_outcome: outcome,
            job_id: job.id,
        };
        self.insert(&[row], false).await?;
        self.update(&schedule).await?;
        self.trim_schedule_history(&req.schedule_id).await?;
        if outcome == DeliveryOutcome::Enqueued {
            self.wake().await?;
        }
        schedule.check_dispatch_guard(&req, proof.as_ref(), self.now().await?)?;
        Ok(receipt)
    }
}

#[async_trait]
impl<D: Database> DispatchStore for SqlBackend<D> {
    async fn schedule_record(&self, id: &str) -> Result<Option<ScheduleRecord>> {
        validate_id(id)?;
        read!(self, s, {
            let sql = format!("SELECT * FROM {} WHERE id=$1", s.table("schedules"));
            Ok(s.query(sql, vec![id.into()]).await?.pop())
        })
    }
    async fn list_due_schedules(&self, request: DueSchedules) -> Result<Vec<ScheduleRecord>> {
        read!(self, s, s.due(request).await)
    }
    async fn declare_schedule(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected: i64,
        initial: Time,
    ) -> Result<ScheduleRecord> {
        atomic!(
            self,
            s,
            s.register(def, Some(target), Some(expected), Some(initial))
                .await
        )
    }
    async fn register_callback(
        &self,
        def: ScheduleDef,
        expected: i64,
        initial: Time,
    ) -> Result<ScheduleState> {
        atomic!(
            self,
            s,
            s.register(def, None, Some(expected), Some(initial))
                .await
                .map(|row| row.state)
        )
    }
    async fn set_schedule_paused(
        &self,
        id: &str,
        expected: i64,
        paused: bool,
    ) -> Result<ScheduleRecord> {
        atomic!(self, s, s.pause(id, Some(expected), paused).await)
    }
    async fn unregister_schedule(&self, id: &str, expected: i64) -> Result<ScheduleRecord> {
        atomic!(self, s, s.retire(id, expected).await)
    }
    async fn dispatch_schedule(&self, request: DispatchRequest) -> Result<ScheduleDelivery> {
        atomic!(self, s, s.dispatch(request).await)
    }
}

#[async_trait]
impl<D: Database> DispatchReader for SqlBackend<D> {
    async fn list_schedule_definitions(&self, id: Option<&str>) -> Result<Vec<ScheduleDefinition>> {
        read!(self, s, s.definitions(id).await)
    }
    async fn list_schedule_deliveries(
        &self,
        id: &str,
        page: Page,
    ) -> Result<Vec<ScheduleDelivery>> {
        read!(self, s, s.deliveries(id, page).await)
    }
}
