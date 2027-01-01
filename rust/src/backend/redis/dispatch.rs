//! The single Lua invocation owns admission and receipt publication. No
//! uncertainty, leadership change or connectivity failure can switch stores.
use super::{RedisBackend, wire};
use crate::dispatch::*;
use crate::{JobLoomError, Page, Result, ScheduleDef, ScheduleState, invalid};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::json;

#[async_trait]
impl DispatchStore for RedisBackend {
    fn can_enqueue(&self) -> bool {
        self.local.is_none()
    }

    async fn schedule_record(&self, id: &str) -> Result<Option<ScheduleRecord>> {
        validate_id(id)?;
        match self
            .remote
            .read("get_schedule", json!({"schedule_id":id}))
            .await
        {
            Err(JobLoomError::NotFound(_)) => Ok(None),
            result => result.map(Some),
        }
    }

    async fn list_due_schedules(&self, req: DueSchedules) -> Result<Vec<ScheduleRecord>> {
        req.validate()?;
        let mut args = json!({"cutoff":req.cutoff.timestamp_millis(),"limit":req.limit});
        if let Some(cursor) = req.after {
            args["after_ms"] = json!(cursor.next_run_at.timestamp_millis());
            args["after_id"] = json!(cursor.id);
        }
        self.remote.read("list_due_schedules", args).await
    }

    async fn register_callback(
        &self,
        def: ScheduleDef,
        expected: i64,
        initial: DateTime<Utc>,
    ) -> Result<ScheduleState> {
        self.require_governance()?;
        revision(expected, true)?;
        let def = def.normalized()?;
        let mut args = json!(def);
        args["expected_revision"] = json!(expected);
        args["initial_next_run_at"] = json!(wire::millis(Some(initial))?);
        self.remote.write("upsert_schedule", args).await
    }

    async fn declare_schedule(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected: i64,
        initial: DateTime<Utc>,
    ) -> Result<ScheduleRecord> {
        self.require_governance()?;
        revision(expected, true)?;
        let def = def.normalized()?;
        if def.allow_concurrent {
            return Err(invalid("invalid Enqueue definition"));
        }
        target.validate()?;
        let mut args = json!(def);
        args["target"] = json!(target);
        args["expected_revision"] = json!(expected);
        args["initial_next_run_at"] = json!(wire::millis(Some(initial))?);
        self.remote.write("declare_schedule", args).await
    }

    async fn set_schedule_paused(
        &self,
        id: &str,
        expected: i64,
        paused: bool,
    ) -> Result<ScheduleRecord> {
        self.require_governance()?;
        validate_id(id)?;
        revision(expected, false)?;
        self.remote
            .write(
                "set_schedule_paused",
                json!({"schedule_id":id,"expected_revision":expected,"paused":paused}),
            )
            .await
    }

    async fn unregister_schedule(&self, id: &str, expected: i64) -> Result<ScheduleRecord> {
        self.require_governance()?;
        validate_id(id)?;
        revision(expected, false)?;
        self.remote
            .write(
                "unregister_schedule",
                json!({"schedule_id":id,"expected_revision":expected}),
            )
            .await
    }

    async fn dispatch_schedule(&self, req: DispatchRequest) -> Result<ScheduleDelivery> {
        self.require_governance()?;
        req.validate()?;
        let mut args = json!({"schedule_id":req.schedule_id, "instance_id":req.instance_id, "expected_revision":req.expected_revision,
            "job_id":wire::id(),"history_limit":self.history_limit});
        let run_id = req.run_id();
        match &req.trigger {
            DispatchTrigger::Manual { request_id } => {
                args["trigger_source"] = json!("manual");
                args["request_id"] = json!(request_id);
            }
            DispatchTrigger::Automatic {
                scheduled_for,
                next_run_at,
                generation,
            } => {
                args["trigger_source"] = json!("schedule");
                args["run_id"] = json!(run_id);
                args["scheduled_for"] = json!(scheduled_for.timestamp_millis());
                args["next_run_at"] = json!(next_run_at.timestamp_millis());
                args["generation"] = json!(generation.map(|g| g.to_string()));
            }
        }
        let receipt = self.remote.write("dispatch_schedule", args).await?;
        req.check_receipt(&receipt)?;
        if receipt.id != run_id {
            return Err(JobLoomError::OutcomeUnknown);
        }
        Ok(receipt)
    }
}

#[async_trait]
impl DispatchReader for RedisBackend {
    async fn list_schedule_definitions(&self, id: Option<&str>) -> Result<Vec<ScheduleDefinition>> {
        if let Some(id) = id {
            validate_id(id)?;
        }
        self.remote
            .read("list_schedule_definitions", json!({"schedule_id":id}))
            .await
    }

    async fn list_schedule_deliveries(
        &self,
        id: &str,
        page: Page,
    ) -> Result<Vec<ScheduleDelivery>> {
        validate_id(id)?;
        self.remote
            .read(
                "list_schedule_deliveries",
                wire::paged(&page, json!({"schedule_id":id}))?,
            )
            .await
    }
}

#[async_trait]
impl RunFinishStore for RedisBackend {
    async fn list_run_finishes(&self, id: &str) -> Result<RunFinishHistory> {
        let rows = self
            .remote
            .read("list_run_finishes", json!({"run_id":id}))
            .await?;
        RunFinishHistory::new(id, rows)
    }
}
