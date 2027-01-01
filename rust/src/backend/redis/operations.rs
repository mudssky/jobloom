//! Remote control-plane operations never switch to Memory. Job reads
//! include retained local history on this instance, including after drain.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use super::{RedisBackend, wire};
use crate::backend::invalid;
use crate::{
    Attempt, CacheStore, Job, JobFilter, LeaderGuard, LeaderLock, OpsReader, Page, QueueStats,
    ResourceLimit, ResourceLimitRequest, ResourceLimitStore, Result, Run, RunFilter, RunStore,
    ScheduleClaim, ScheduleDef, ScheduleLease, ScheduleRun, ScheduleRunStatus, ScheduleState,
    ScheduleStore, SubmitRunRequest, Worker, WorkerFilter, WorkerHeartbeatRequest, WorkerStore,
    WorkerUpsertRequest,
};

#[async_trait]
impl OpsReader for RedisBackend {
    async fn list_job_steps(&self, job_id: &str) -> Result<crate::JobSteps> {
        self.require_steps()?;
        let rows = self
            .remote
            .read("list_job_steps", json!({"job_id":job_id}))
            .await?;
        crate::JobSteps::new(job_id, rows)
    }

    fn dispatch_reader(&self) -> Option<&dyn crate::DispatchReader> {
        Some(self)
    }
    fn run_finish_store(&self) -> Option<&dyn crate::RunFinishStore> {
        self.local.is_none().then_some(self)
    }
    async fn get_job(&self, job_id: &str) -> Result<Job> {
        if let Some(local) = self.owner(job_id) {
            return local.store.lock().await.get_job(job_id).await;
        }
        self.remote.read("get_job", json!({"job_id": job_id})).await
    }

    async fn list_queue_pauses(
        &self,
        filter: crate::QueuePauseFilter,
    ) -> Result<Vec<crate::QueuePause>> {
        self.require_governance()?;
        filter.validate()?;
        self.remote
            .read(
                "list_queue_pauses",
                wire::paged(&filter.page, json!({"queue":filter.queue}))?,
            )
            .await
    }

    async fn preview_dead_jobs(&self, filter: crate::DeadJobFilter) -> Result<Vec<Job>> {
        self.require_governance()?;
        filter.validate()?;
        let args = wire::paged(
            &filter.page,
            json!({
                "queue":filter.queue, "job_type":filter.job_type, "error_code":filter.error_code,
                "finished_from":wire::millis(filter.finished_from)?, "finished_before":wire::millis(filter.finished_before)?
            }),
        )?;
        self.remote.read("preview_dead_jobs", args).await
    }

    async fn list_jobs(&self, filter: JobFilter) -> Result<Vec<Job>> {
        let args = wire::paged(
            &filter.page,
            json!({
                "queue": filter.queue, "status": filter.status,
                "job_type": filter.job_type, "run_id": filter.run_id,
            }),
        )?;
        let Some(local) = self.local.as_ref().filter(|_| filter.run_id.is_none()) else {
            return self.remote.read("list_jobs", args).await;
        };
        let limit = filter.page.limit;
        let mut rows = local.store.lock().await.list_jobs(filter).await?;
        if !self.remote.unreachable() {
            let remote: Vec<Job> = self.remote.read("list_jobs", args).await?;
            rows.extend(remote);
            // Both stores apply the same exclusive cursor, so taking the
            // top k from each before merging cannot suppress a valid item.
            rows.sort_by(|l, r| r.created_at.cmp(&l.created_at).then(r.id.cmp(&l.id)));
            rows.truncate(limit);
        }
        Ok(rows)
    }

    async fn list_attempts(&self, job_id: &str, page: Page) -> Result<Vec<Attempt>> {
        if let Some(local) = self.owner(job_id) {
            return local.store.lock().await.list_attempts(job_id, page).await;
        }
        self.remote
            .read(
                "list_attempts",
                wire::paged(&page, json!({"job_id": job_id}))?,
            )
            .await
    }

    async fn queue_stats(&self) -> Result<Vec<QueueStats>> {
        let Some(local) = &self.local else {
            return self.remote.read("queue_stats", json!({})).await;
        };
        let retained = local.store.lock().await.queue_stats().await?;
        if self.remote.unreachable() {
            return Ok(retained);
        }
        let remote: Vec<QueueStats> = self.remote.read("queue_stats", json!({})).await?;
        let mut counts: BTreeMap<_, _> = remote.into_iter().map(|s| (s.queue.clone(), s)).collect();
        for row in retained {
            if let Some(total) = counts.get_mut(&row.queue) {
                total.pending += row.pending;
                total.retry_wait += row.retry_wait;
                total.running += row.running;
                total.completed += row.completed;
                total.dead += row.dead;
                total.cancelled += row.cancelled;
            } else {
                counts.insert(row.queue.clone(), row);
            }
        }
        Ok(counts.into_values().collect())
    }

    async fn get_run(&self, run_id: &str) -> Result<Run> {
        self.remote.read("get_run", json!({"run_id": run_id})).await
    }

    async fn list_runs(&self, filter: RunFilter) -> Result<Vec<Run>> {
        self.remote
            .read(
                "list_runs",
                wire::paged(&filter.page, json!({"status": filter.status}))?,
            )
            .await
    }

    async fn get_schedule(&self, schedule_id: &str) -> Result<ScheduleState> {
        let row: crate::ScheduleRecord = self
            .remote
            .read("get_schedule", json!({"schedule_id":schedule_id}))
            .await?;
        if row.deleted {
            return Err(crate::JobLoomError::NotFound(schedule_id.into()));
        }
        Ok(row.state)
    }

    async fn list_schedules(&self) -> Result<Vec<ScheduleState>> {
        self.remote.read("list_schedules", json!({})).await
    }

    async fn list_schedule_runs(&self, schedule_id: &str, page: Page) -> Result<Vec<ScheduleRun>> {
        self.remote
            .read(
                "list_schedule_runs",
                wire::paged(&page, json!({"schedule_id": schedule_id}))?,
            )
            .await
    }

    async fn list_workers(&self, filter: WorkerFilter) -> Result<Vec<Worker>> {
        filter.validate()?;
        self.remote
            .read(
                "list_workers",
                json!({
                    "status": filter.status,
                    "queue": filter.queue,
                    "job_type": filter.job_type,
                }),
            )
            .await
    }

    async fn list_configs(&self, filter: crate::ConfigFilter) -> Result<Vec<crate::ConfigEntry>> {
        if let Some(ref ns) = filter.namespace {
            crate::config::validate_config_namespace(ns)?;
        }
        if let Some(ref sid) = filter.scope_id {
            crate::config::validate_text(sid)?;
        }
        self.remote
            .read(
                "list_configs",
                json!({
                    "namespace": filter.namespace,
                    "scope_type": filter.scope_type.map(|s| s.as_str()),
                    "scope_id": filter.scope_id,
                }),
            )
            .await
    }

    async fn list_config_schemas(&self) -> Result<Vec<crate::ConfigSchema>> {
        self.remote.read("list_config_schemas", json!({})).await
    }
}

#[async_trait]
impl WorkerStore for RedisBackend {
    async fn upsert_worker(&self, req: WorkerUpsertRequest) -> Result<Worker> {
        req.validate()?;
        self.remote
            .write(
                "upsert_worker",
                json!({
                    "worker_id": req.worker_id,
                    "service_name": req.service_name,
                    "queues_json": serde_json::to_string(&req.queues)?,
                    "job_types_json": serde_json::to_string(&req.job_types)?,
                    "concurrency": req.concurrency,
                    "metadata_json": req.metadata_json.as_ref().map(Value::to_string),
                    "status": req.status,
                    "ttl_ms": req.ttl_ms,
                }),
            )
            .await
    }

    async fn heartbeat_worker(&self, req: WorkerHeartbeatRequest) -> Result<Worker> {
        req.validate()?;
        let mut args = json!({
            "worker_id": req.worker_id,
            "status": req.status,
            "ttl_ms": req.ttl_ms,
            "concurrency": req.concurrency,
        });
        if let Some(queues) = req.queues {
            args["queues_json"] = json!(serde_json::to_string(&queues)?);
        }
        if let Some(job_types) = req.job_types {
            args["job_types_json"] = json!(serde_json::to_string(&job_types)?);
        }
        if let Some(metadata) = req.metadata_json {
            args["metadata_json"] = json!(metadata.unwrap_or(Value::Null).to_string());
        }
        self.remote.write("heartbeat_worker", args).await
    }

    async fn deregister_worker(&self, worker_id: &str) -> Result<bool> {
        if worker_id.trim().is_empty() || worker_id.chars().any(char::is_control) {
            return Err(invalid("invalid worker_id"));
        }
        self.remote
            .write("deregister_worker", json!({"worker_id": worker_id}))
            .await
    }
}

#[async_trait]
impl ResourceLimitStore for RedisBackend {
    async fn set_resource_limit(&self, req: ResourceLimitRequest) -> Result<ResourceLimit> {
        req.validate()?;
        self.remote
            .write(
                "upsert_resource_limit",
                json!({
                    "resource_key": req.resource_key,
                    "max_concurrency": req.max_concurrency,
                    "min_interval_ms": req.min_interval_ms,
                }),
            )
            .await
    }

    async fn delete_resource_limit(&self, resource_key: &str) -> Result<bool> {
        if resource_key.trim().is_empty() || resource_key.chars().any(char::is_control) {
            return Err(invalid("invalid resource_key"));
        }
        self.remote
            .write(
                "delete_resource_limit",
                json!({"resource_key": resource_key}),
            )
            .await
    }

    async fn get_resource_limit(&self, resource_key: &str) -> Result<Option<ResourceLimit>> {
        if resource_key.trim().is_empty() || resource_key.chars().any(char::is_control) {
            return Err(invalid("invalid resource_key"));
        }
        self.remote
            .read("get_resource_limit", json!({"resource_key": resource_key}))
            .await
    }

    async fn list_resource_limits(&self) -> Result<Vec<ResourceLimit>> {
        self.remote.read("list_resource_limits", json!({})).await
    }
}

#[async_trait]
impl RunStore for RedisBackend {
    async fn submit_run(&self, req: SubmitRunRequest) -> Result<Run> {
        if req.on_finish.is_some() {
            self.require_governance()?;
        }
        req.validate()?;
        if req
            .items
            .iter()
            .any(|item| item.expires_at.is_some() || item.execution_timeout_ms.is_some())
        {
            self.require_governance()?;
        }
        let items: Vec<Value> = req
            .items
            .into_iter()
            .map(|item| {
                json!({
                    "execution_timeout_ms": item.execution_timeout_ms,
                    "expires_at": item.expires_at.map(|at| at.timestamp_millis()),
                    "item_key": item.item_key, "dedup_key": item.dedup_key,
                    "concurrency_key": item.concurrency_key, "priority": item.priority,
                    "trace_parent": item.trace_parent, "cache_key": item.cache_key,
                    "payload_json": item.payload_json.to_string(),
                })
            })
            .collect();
        self.remote
            .write(
                "submit_run",
                json!({
                    "id": wire::id(), "task_type": req.task_type, "queue": req.queue, "items": items,
                    "max_attempts": req.max_attempts, "run_concurrency": req.run_concurrency, "on_finish":req.on_finish,
                    "metadata_json": req.metadata_json.as_ref().map(Value::to_string),
                }),
            )
            .await
    }

    async fn pause_run(&self, run_id: &str) -> Result<Run> {
        self.remote
            .write("pause_run", json!({"run_id": run_id}))
            .await
    }

    async fn resume_run(&self, run_id: &str) -> Result<Run> {
        self.remote
            .write("resume_run", json!({"run_id": run_id}))
            .await
    }

    async fn cancel_run(&self, run_id: &str) -> Result<Run> {
        self.remote
            .write("cancel_run", json!({"run_id": run_id}))
            .await
    }

    async fn rerun_failed(&self, source_run_id: &str, reason: Option<String>) -> Result<Run> {
        self.remote
            .write(
                "rerun_failed",
                json!({"id": wire::id(), "source_run_id": source_run_id, "reason": reason}),
            )
            .await
    }

    async fn clone_run(&self, source_run_id: &str, reason: Option<String>) -> Result<Run> {
        self.remote
            .write(
                "clone_run",
                json!({"id": wire::id(), "source_run_id": source_run_id, "reason": reason}),
            )
            .await
    }
}

#[async_trait]
impl ScheduleStore for RedisBackend {
    async fn upsert_schedule(
        &self,
        def: ScheduleDef,
        initial_next_run_at: Option<DateTime<Utc>>,
    ) -> Result<ScheduleState> {
        let def = def.normalized()?;
        let mut args = json!(def);
        args["initial_next_run_at"] = json!(wire::millis(initial_next_run_at)?);
        self.remote.write("upsert_schedule", args).await
    }

    async fn pause_schedule(&self, schedule_id: &str) -> Result<ScheduleState> {
        self.remote
            .write("pause_schedule", json!({"schedule_id": schedule_id}))
            .await
    }

    async fn resume_schedule(&self, schedule_id: &str) -> Result<ScheduleState> {
        self.remote
            .write("resume_schedule", json!({"schedule_id": schedule_id}))
            .await
    }

    async fn claim_schedule_run(&self, req: ScheduleClaim) -> Result<ScheduleRun> {
        let args = json!({
            "schedule_id": req.schedule_id,
            "instance_id": req.instance_id,
            "run_id": wire::id(),
            "trigger_source": req.trigger_source,
            "lease_duration_ms": req.lease_duration_ms,
            "expected_revision": req.expected_revision,
            "generation": req.generation.map(|n| n.to_string()),
            "scheduled_for": wire::millis(req.scheduled_for)?,
            "next_run_at": wire::millis(req.next_run_at)?,
        });
        self.remote.write("claim_schedule_run", args).await
    }

    async fn heartbeat_schedule_run(
        &self,
        lease: &ScheduleLease,
        lease_duration_ms: i64,
    ) -> Result<()> {
        let args = json!({
            "schedule_id": lease.schedule_id,
            "run_id": lease.run_id,
            "instance_id": lease.instance_id,
            "lease_duration_ms": lease_duration_ms,
        });
        self.remote.write("heartbeat_schedule_run", args).await
    }

    async fn finish_schedule_run(
        &self,
        lease: &ScheduleLease,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error_message: Option<String>,
    ) -> Result<ScheduleRun> {
        let args = json!({
            "schedule_id": lease.schedule_id,
            "run_id": lease.run_id,
            "instance_id": lease.instance_id,
            "status": status,
            "summary": summary,
            "error_message": error_message,
            "history_limit": self.history_limit,
        });
        self.remote.write("finish_schedule_run", args).await
    }

    async fn rescue_schedule_leases(&self) -> Result<Vec<String>> {
        self.rescue("rescue_schedule_leases").await
    }
}

#[async_trait]
impl CacheStore for RedisBackend {
    async fn cache_get(&self, key: &str) -> Result<Option<Value>> {
        let encoded: Option<String> = self.remote.read("cache_get", json!({"key": key})).await?;
        encoded
            .map(|v| serde_json::from_str(&v).map_err(|_| wire::malformed()))
            .transpose()
    }

    async fn cache_set(
        &self,
        key: &str,
        value: Value,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let args = json!({
            "key": key,
            "value_json": value.to_string(),
            "expires_at": wire::millis(expires_at)?,
        });
        self.remote.write("cache_set", args).await
    }
}

#[async_trait]
impl LeaderLock for RedisBackend {
    async fn try_acquire(
        &self,
        lock_name: &str,
        holder_id: &str,
        ttl_ms: i64,
    ) -> Result<Option<LeaderGuard>> {
        if lock_name == "maintenance" {
            self.require_governance()?;
        }
        self.remote
            .write(
                "try_acquire",
                json!({"lock_name": lock_name, "holder_id": holder_id, "ttl_ms": ttl_ms}),
            )
            .await
    }

    async fn renew(&self, guard: &LeaderGuard, ttl_ms: i64) -> Result<Option<LeaderGuard>> {
        if guard.lock_name == "maintenance" {
            self.require_governance()?;
        }
        self.remote
            .write(
                "renew",
                json!({
                    "lock_name": guard.lock_name, "holder_id": guard.holder_id,
                    "generation": guard.generation.to_string(), "ttl_ms": ttl_ms
                }),
            )
            .await
    }

    async fn release(&self, guard: &LeaderGuard) -> Result<bool> {
        if guard.lock_name == "maintenance" {
            self.require_governance()?;
        }
        self.remote
            .write(
                "release",
                json!({
                    "lock_name": guard.lock_name, "holder_id": guard.holder_id,
                    "generation": guard.generation.to_string()
                }),
            )
            .await
    }
}

#[async_trait]
impl crate::ConfigStore for RedisBackend {
    async fn upsert_config(&self, req: crate::UpsertConfigRequest) -> Result<crate::ConfigEntry> {
        let req = req.normalized()?;
        if req.namespace != crate::RUNTIME_NAMESPACE
            && let Some(schema) = self.get_config_schema(&req.namespace).await?
        {
            req.validate_against(&schema)?;
        }
        let mut args = json!({
            "scope_type": req.scope_type.as_str(),
            "scope_id": req.scope_id,
            "namespace": req.namespace,
            "config_json": req.config_json.to_string(),
        });
        if let Some(rev) = req.expected_revision {
            args["expected_revision"] = json!(rev);
        }
        if let Some(by) = req.updated_by {
            args["updated_by"] = json!(by);
        }
        self.remote.write("upsert_config", args).await
    }

    async fn delete_config(
        &self,
        scope_type: crate::ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<bool> {
        let (st, sid, ns) = crate::config::normalize_scope(scope_type, scope_id, namespace)?;
        self.remote
            .write(
                "delete_config",
                json!({ "scope_type": st.as_str(), "scope_id": sid, "namespace": ns }),
            )
            .await
    }

    async fn get_config(
        &self,
        scope_type: crate::ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<Option<crate::ConfigEntry>> {
        let (st, sid, ns) = crate::config::normalize_scope(scope_type, scope_id, namespace)?;
        self.remote
            .read(
                "get_config",
                json!({ "scope_type": st.as_str(), "scope_id": sid, "namespace": ns }),
            )
            .await
    }

    async fn upsert_config_schema(
        &self,
        namespace: &str,
        schema: Value,
        description: Option<String>,
    ) -> Result<crate::ConfigSchema> {
        crate::config::validate_registration(namespace, &schema, description.as_deref())?;
        self.remote
            .write(
                "upsert_config_schema",
                json!({
                    "namespace": namespace,
                    "schema_json": schema.to_string(),
                    "description": description,
                }),
            )
            .await
    }

    async fn get_config_schema(&self, namespace: &str) -> Result<Option<crate::ConfigSchema>> {
        crate::config::validate_config_namespace(namespace)?;
        self.remote
            .read("get_config_schema", json!({ "namespace": namespace }))
            .await
    }
}
