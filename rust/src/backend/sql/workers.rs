use super::*;
use crate::{
    ResourceLimit, ResourceLimitRequest, ResourceLimitStore, Worker, WorkerFilter,
    WorkerHeartbeatRequest, WorkerStatus, WorkerStore, WorkerUpsertRequest,
};

#[derive(Deserialize)]
pub(super) struct WorkerRow {
    worker_id: String,
    service_name: String,
    queues_json: Vec<String>,
    job_types_json: Vec<String>,
    concurrency: u32,
    metadata_json: Option<Value>,
    status: WorkerStatus,
    started_at: Time,
    last_heartbeat_at: Time,
    expires_at: Time,
    updated_at: Time,
}

impl From<WorkerRow> for Worker {
    fn from(r: WorkerRow) -> Self {
        Self {
            worker_id: r.worker_id,
            service_name: r.service_name,
            queues: r.queues_json,
            job_types: r.job_types_json,
            concurrency: r.concurrency,
            metadata_json: r.metadata_json,
            status: r.status,
            started_at: r.started_at,
            last_heartbeat_at: r.last_heartbeat_at,
            expires_at: r.expires_at,
            updated_at: r.updated_at,
        }
    }
}

impl Session<'_> {
    pub(super) async fn list_workers(&mut self, filter: WorkerFilter) -> Result<Vec<Worker>> {
        filter.validate()?;
        let now = self.now().await?;
        let sql = format!(
            "SELECT * FROM {} ORDER BY worker_id{}",
            self.table("workers"),
            self.by_id()
        );
        let rows: Vec<WorkerRow> = self.query(sql, vec![]).await?;
        Ok(rows
            .into_iter()
            .map(Worker::from)
            .map(|mut w| {
                if w.status != WorkerStatus::Offline && w.expires_at <= now {
                    w.status = WorkerStatus::Offline;
                }
                w
            })
            .filter(|w| {
                filter.status.is_none_or(|s| w.status == s)
                    && filter.queue.as_ref().is_none_or(|q| w.queues.contains(q))
                    && filter
                        .job_type
                        .as_ref()
                        .is_none_or(|t| w.job_types.contains(t))
            })
            .collect())
    }

    async fn upsert_worker(&mut self, req: WorkerUpsertRequest) -> Result<Worker> {
        req.validate()?;
        let now = self.now().await?;
        let expires_at = if req.status == WorkerStatus::Offline {
            now
        } else {
            deadline(now, req.ttl_ms)?
        };
        let table = self.table("workers");
        let sql = format!(
            "INSERT INTO {table} (worker_id,service_name,queues_json,job_types_json,concurrency,metadata_json,status,started_at,last_heartbeat_at,expires_at,updated_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
             ON CONFLICT(worker_id) DO UPDATE SET \
             service_name=excluded.service_name,queues_json=excluded.queues_json,job_types_json=excluded.job_types_json,\
             concurrency=excluded.concurrency,metadata_json=excluded.metadata_json,status=excluded.status,\
             last_heartbeat_at=excluded.last_heartbeat_at,expires_at=excluded.expires_at,updated_at=excluded.updated_at"
        );
        self.execute(
            sql,
            vec![
                req.worker_id.clone().into(),
                req.service_name.into(),
                Arg::Json(Some(serde_json::to_value(req.queues)?)),
                Arg::Json(Some(serde_json::to_value(req.job_types)?)),
                i64::from(req.concurrency).into(),
                Arg::Json(req.metadata_json),
                reader::label(req.status).into(),
                now.into(),
                now.into(),
                expires_at.into(),
                now.into(),
            ],
        )
        .await?;
        let row: WorkerRow = self
            .query(
                format!("SELECT * FROM {table} WHERE worker_id=$1"),
                vec![req.worker_id.clone().into()],
            )
            .await?
            .pop()
            .ok_or_else(|| missing(&req.worker_id))?;
        Ok(row.into())
    }

    async fn heartbeat_worker(&mut self, req: WorkerHeartbeatRequest) -> Result<Worker> {
        req.validate()?;
        let table = self.table("workers");
        let row: WorkerRow = self
            .query(
                format!(
                    "SELECT * FROM {table} WHERE worker_id=$1{}",
                    self.lock(false)
                ),
                vec![req.worker_id.clone().into()],
            )
            .await?
            .pop()
            .ok_or_else(|| missing(&req.worker_id))?;
        let mut w: Worker = row.into();
        let now = self.now().await?;
        let status = req.status.unwrap_or(w.status);
        let expires_at = if status == WorkerStatus::Offline {
            now
        } else {
            deadline(now, req.ttl_ms)?
        };
        w.status = status;
        if let Some(queues) = req.queues {
            w.queues = queues;
        }
        if let Some(job_types) = req.job_types {
            w.job_types = job_types;
        }
        if let Some(concurrency) = req.concurrency {
            w.concurrency = concurrency;
        }
        if let Some(metadata_json) = req.metadata_json {
            w.metadata_json = metadata_json;
        }
        w.last_heartbeat_at = now;
        w.expires_at = expires_at;
        w.updated_at = now;
        let sql = format!(
            "UPDATE {table} SET queues_json=$1,job_types_json=$2,concurrency=$3,metadata_json=$4,status=$5,last_heartbeat_at=$6,expires_at=$7,updated_at=$8 WHERE worker_id=$9"
        );
        self.execute(
            sql,
            vec![
                Arg::Json(Some(serde_json::to_value(&w.queues)?)),
                Arg::Json(Some(serde_json::to_value(&w.job_types)?)),
                i64::from(w.concurrency).into(),
                Arg::Json(w.metadata_json.clone()),
                reader::label(w.status).into(),
                now.into(),
                expires_at.into(),
                now.into(),
                w.worker_id.clone().into(),
            ],
        )
        .await?;
        Ok(w)
    }

    async fn deregister_worker(&mut self, worker_id: &str) -> Result<bool> {
        if worker_id.trim().is_empty() || worker_id.chars().any(char::is_control) {
            return Err(invalid("invalid worker_id"));
        }
        let now = self.now().await?;
        let sql = format!(
            "UPDATE {} SET status='offline',expires_at=$1,updated_at=$2 WHERE worker_id=$3",
            self.table("workers")
        );
        let affected = self
            .execute(sql, vec![now.into(), now.into(), worker_id.into()])
            .await?;
        Ok(affected > 0)
    }

    async fn set_resource_limit(&mut self, req: ResourceLimitRequest) -> Result<ResourceLimit> {
        req.validate()?;
        let now = self.now().await?;
        let table = self.table("resource_limits");
        let sql = format!(
            "INSERT INTO {table} (resource_key,max_concurrency,min_interval_ms,updated_at) VALUES ($1,$2,$3,$4) \
             ON CONFLICT(resource_key) DO UPDATE SET \
             max_concurrency=excluded.max_concurrency,min_interval_ms=excluded.min_interval_ms,updated_at=excluded.updated_at"
        );
        self.execute(
            sql,
            vec![
                req.resource_key.clone().into(),
                Arg::Number(req.max_concurrency.map(i64::from)),
                Arg::Number(req.min_interval_ms.map(|v| v as i64)),
                now.into(),
            ],
        )
        .await?;
        self.query::<ResourceLimit>(
            format!("SELECT * FROM {table} WHERE resource_key=$1"),
            vec![req.resource_key.clone().into()],
        )
        .await?
        .pop()
        .ok_or_else(|| missing(&req.resource_key))
    }

    async fn delete_resource_limit(&mut self, resource_key: &str) -> Result<bool> {
        if resource_key.trim().is_empty() || resource_key.chars().any(char::is_control) {
            return Err(invalid("invalid resource_key"));
        }
        let sql = format!(
            "DELETE FROM {} WHERE resource_key=$1",
            self.table("resource_limits")
        );
        Ok(self.execute(sql, vec![resource_key.into()]).await? > 0)
    }

    async fn get_resource_limit(&mut self, resource_key: &str) -> Result<Option<ResourceLimit>> {
        if resource_key.trim().is_empty() || resource_key.chars().any(char::is_control) {
            return Err(invalid("invalid resource_key"));
        }
        let sql = format!(
            "SELECT * FROM {} WHERE resource_key=$1",
            self.table("resource_limits")
        );
        Ok(self.query(sql, vec![resource_key.into()]).await?.pop())
    }

    async fn list_resource_limits(&mut self) -> Result<Vec<ResourceLimit>> {
        let sql = format!(
            "SELECT * FROM {} ORDER BY resource_key{}",
            self.table("resource_limits"),
            self.by_id()
        );
        self.query(sql, vec![]).await
    }
}

#[async_trait]
impl<D: Database> WorkerStore for SqlBackend<D> {
    async fn upsert_worker(&self, req: WorkerUpsertRequest) -> Result<Worker> {
        atomic!(self, s, s.upsert_worker(req).await)
    }
    async fn heartbeat_worker(&self, req: WorkerHeartbeatRequest) -> Result<Worker> {
        atomic!(self, s, s.heartbeat_worker(req).await)
    }
    async fn deregister_worker(&self, worker_id: &str) -> Result<bool> {
        atomic!(self, s, s.deregister_worker(worker_id).await)
    }
}

#[async_trait]
impl<D: Database> ResourceLimitStore for SqlBackend<D> {
    async fn set_resource_limit(&self, req: ResourceLimitRequest) -> Result<ResourceLimit> {
        atomic!(self, s, s.set_resource_limit(req).await)
    }
    async fn delete_resource_limit(&self, resource_key: &str) -> Result<bool> {
        atomic!(self, s, s.delete_resource_limit(resource_key).await)
    }
    async fn get_resource_limit(&self, resource_key: &str) -> Result<Option<ResourceLimit>> {
        read!(self, s, s.get_resource_limit(resource_key).await)
    }
    async fn list_resource_limits(&self) -> Result<Vec<ResourceLimit>> {
        read!(self, s, s.list_resource_limits().await)
    }
}
