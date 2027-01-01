//! Keep registration/patch semantics and the public offline projection
//! identical in the Memory and SQL authorities.
use chrono::{DateTime, Utc};

use super::{WorkerFilter, WorkerHeartbeatRequest, WorkerUpsertRequest, deadline};
use crate::{Result, Worker, WorkerStatus};

type Time = DateTime<Utc>;

impl Worker {
    pub(super) fn registered(
        req: WorkerUpsertRequest,
        now: Time,
        started_at: Time,
    ) -> Result<Self> {
        let expires_at = deadline(now, req.ttl_ms)?;
        Ok(Self {
            worker_id: req.worker_id,
            service_name: req.service_name,
            queues: req.queues,
            job_types: req.job_types,
            concurrency: req.concurrency,
            metadata_json: req.metadata_json.filter(|v| !v.is_null()),
            status: req.status,
            started_at,
            last_heartbeat_at: now,
            expires_at: if req.status == WorkerStatus::Offline {
                now
            } else {
                expires_at
            },
            updated_at: now,
        })
    }

    pub(super) fn heartbeat(&mut self, req: WorkerHeartbeatRequest, now: Time) -> Result<()> {
        let expires_at = deadline(now, req.ttl_ms)?;
        self.status = req.status.unwrap_or(self.status);
        if let Some(queues) = req.queues {
            self.queues = queues;
        }
        if let Some(job_types) = req.job_types {
            self.job_types = job_types;
        }
        if let Some(concurrency) = req.concurrency {
            self.concurrency = concurrency;
        }
        if let Some(metadata_json) = req.metadata_json {
            self.metadata_json = metadata_json.filter(|v| !v.is_null());
        }
        self.last_heartbeat_at = now;
        self.expires_at = if self.status == WorkerStatus::Offline {
            now
        } else {
            expires_at
        };
        self.updated_at = now;
        Ok(())
    }

    pub(super) fn offline(&self, now: Time) -> bool {
        self.status == WorkerStatus::Offline || self.expires_at <= now
    }

    pub(super) fn project(mut self, now: Time, filter: &WorkerFilter) -> Option<Self> {
        if self.offline(now) {
            self.status = WorkerStatus::Offline;
        }
        (filter.status.is_none_or(|s| self.status == s)
            && filter
                .queue
                .as_ref()
                .is_none_or(|q| self.queues.contains(q))
            && filter
                .job_type
                .as_ref()
                .is_none_or(|t| self.job_types.contains(t)))
        .then_some(self)
    }
}
