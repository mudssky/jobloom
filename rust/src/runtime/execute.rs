use std::{future::Future, time::Duration};

use super::Observation;
use crate::backend::{add_ms, invalid};
use crate::{
    CancellationToken, ClaimedJob, ExecutionResult, Job, JobContext, JobLoom, JobLoomError,
    JobStatus, Result, ScheduleClaim, ScheduleHandlerFn, ScheduleRun, ScheduleRunStatus,
};
use tokio::time::{sleep, timeout};

/// Keep renewing even while waiting for a local rate gate or cache lookup.
/// Dropping the waiting future stops business work on ownership loss; the
/// handler's child tasks can observe the same cancellation token. A timeout
/// is *not* authorization to write a terminal result or to re-run the job.
async fn leased<T, W, R, F>(ms: i64, work: W, renew: R) -> Result<T>
where
    W: Future<Output = Result<T>>,
    R: Fn() -> F,
    F: Future<Output = Result<()>>,
{
    let period = Duration::from_millis(ms as u64) / 3;
    let keep_alive = async {
        loop {
            sleep(period).await;
            timeout(period, renew()).await.map_err(|_| {
                JobLoomError::BackendUnavailable("lease renewal timed out".into())
            })??;
        }
    };
    tokio::select! {
        biased;
        outcome = keep_alive => outcome,
        outcome = work => outcome,
    }
}

impl JobLoom {
    pub(crate) async fn execute(&self, item: ClaimedJob) -> Result<Job> {
        // Each retry has a fresh eligibility time and Attempt. Job.started_at
        // is the first-ever attempt and must not be used for these samples.
        let started = item.attempt.started_at;
        let registry = self.runtime.registry.get();
        if let Some(counters) = registry {
            counters.claimed(item.job.run_at, started);
        }
        let registered = self
            .job_handlers
            .read()
            .expect("job registry poisoned")
            .get(&item.job.job_type)
            .cloned()
            .ok_or_else(|| JobLoomError::RegistryNotConfigured(item.job.job_type.clone()))?;
        let lease = item.lease();
        // The timeout starts in storage, not when a handler finally gets a
        // permit. Sample the same authority and use a monotonic local alarm;
        // only storage is allowed to settle a timeout or a late result.
        let cutoff = if let Some(end) = item.attempt.execution_deadline {
            let now = self.backend.job_now(&lease).await?;
            item.job.check_lease(&lease, now)?;
            Some(tokio::time::Instant::now() + (end - now).to_std().unwrap_or_default())
        } else {
            None
        };
        let attempts = item.job.attempts;
        let cancellation = CancellationToken::new();
        // Share the immutable proof and phase throttle in the existing
        // per-execution allocation; plain Jobs never consult a StepStore.
        let scope = std::sync::Arc::new(crate::steps::ExecutionScope::new(
            lease,
            cancellation.clone(),
        ));
        let lease = &scope.lease;
        let context = JobContext {
            runtime: self.runtime.clone(),
            backend: self.backend.clone(),
            job_id: lease.job_id.clone(),
            attempt_id: lease.attempt_id.clone(),
            fencing_token: lease.fencing_token,
            lease_duration_ms: self.lease_duration_ms,
            cancellation: cancellation.clone(),
            execution_deadline: item.attempt.execution_deadline,
            scope: scope.clone(),
        };
        let cache = if registered.cache.enabled {
            self.backend
                .job_cache(lease)
                .zip(item.job.cache_key.clone())
        } else {
            None
        };
        let ticket = cache
            .as_ref()
            .filter(|_| registered.coalesce_cache)
            .and_then(|(store, key)| self.runtime.fills.join(*store, key));
        let work = async {
            // A hot key need not serialize cache hits. On a miss, check
            // again after acquiring the lane: another Job may have filled it.
            if ticket.is_some()
                && let Some((store, key)) = cache.as_ref()
                && let Some(hit) = store.cache_get(key).await?
            {
                return Ok((ExecutionResult::completed(Some(hit)), true, None, None));
            }
            // Wait under the lease, but outside the rate gate: duplicate
            // requests should not occupy another key's scarce capacity.
            let lane = match &ticket {
                Some(ticket) => Some(ticket.acquire().await),
                None => None,
            };
            let permit = match &registered.gate {
                Some(gate) => gate.enter().await,
                None => None,
            };
            if let Some((store, key)) = cache.as_ref()
                && let Some(hit) = store.cache_get(key).await?
            {
                return Ok((ExecutionResult::completed(Some(hit)), true, permit, lane));
            }
            if let Some(gate) = &registered.gate {
                gate.pace().await;
            }
            // Detached context clones lose step permissions when the handler returns,
            // even if final settlement has to wait for a storage lock.
            let _end_handler = cancellation.drop_guard();
            let outcome = match (registered.handler)(context, item.job).await {
                Ok(value) => value,
                Err(JobLoomError::StepStorage { source, committing }) => {
                    if !committing || !matches!(*source, JobLoomError::InvalidStateTransition(_)) {
                        return Err(*source);
                    }
                    ExecutionResult::permanent_with_code(source.code(), "step commit rejected")?
                }
                Err(e @ JobLoomError::FencingMismatch { .. }) => return Err(e),
                Err(_) => ExecutionResult::Retry {
                    error_code: Some("handler_error".into()),
                    error_message: "handler failed".into(),
                    retry_after_ms: None,
                },
            };
            Ok((outcome, false, permit, lane))
        };
        // Keep the lane through both fenced completion and cache publication.
        // Early errors or a dropped worker release only this Job's guards.
        let active = leased(self.lease_duration_ms, work, || {
            self.backend.heartbeat(lease, self.lease_duration_ms, None)
        });
        let alarm = async {
            if let Some(end) = cutoff {
                tokio::time::sleep_until(end).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let lost = || JobLoomError::FencingMismatch {
            job_id: lease.job_id.clone(),
        };
        let (outcome, cache_hit, _permit, _lane) = tokio::select! {
            biased;
            () = alarm => return Err(lost()),
            () = self.backend.wait_for_revocation(lease) => return Err(lost()),
            result = active => result?,
        };
        let settled = match outcome {
            ExecutionResult::Completed { result_json } => {
                self.backend.complete(lease, result_json).await?
            }
            ExecutionResult::Retry {
                error_code,
                error_message,
                retry_after_ms,
            } => {
                let ms =
                    retry_after_ms.unwrap_or_else(|| registered.retry.compute_delay_ms(attempts));
                let delay = i64::try_from(ms).map_err(|_| invalid("retry delay overflow"))?;
                let retry_at = add_ms(self.backend.job_now(lease).await?, delay)?;
                self.backend
                    .fail_or_retry(lease, error_code, error_message, Some(retry_at))
                    .await?
            }
            ExecutionResult::Failed {
                error_code,
                error_message,
            } => {
                if let Some(code) = error_code.as_deref() {
                    crate::types::validate_error_code(code)?;
                }
                self.backend
                    .fail_or_retry(lease, error_code, error_message, None)
                    .await?
            }
        };
        if let Some(counters) = registry {
            counters.settled(started, settled.updated_at);
        }
        self.runtime.emit(Observation::Settled {
            status: settled.status,
            cache_hit,
        });
        // Publish to cache only *after* fenced completion. Cache failure
        // cannot turn a confirmed business effect back into a retry.
        if settled.status == JobStatus::Completed
            && !cache_hit
            && let Some((store, key)) = cache
            && let (Some(result), Some(ttl)) =
                (settled.result_json.as_ref(), registered.cache.ttl_seconds)
        {
            let save = async {
                let expires = add_ms(self.backend.job_now(lease).await?, ttl as i64 * 1000)?;
                store.cache_set(&key, result.clone(), Some(expires)).await
            };
            if let Err(error) = save.await {
                self.observe_error(&error);
            }
        }
        Ok(settled)
    }

    pub(super) fn schedule_handler(&self, id: &str) -> Option<crate::RegisteredSchedule> {
        self.schedule_handlers
            .read()
            .expect("schedule registry poisoned")
            .get(id)
            .cloned()
    }

    pub(crate) async fn admit_manual(&self, id: &str) -> Result<(ScheduleRun, ScheduleHandlerFn)> {
        let binding = self.schedule_handler(id);
        if binding.is_none() {
            if let Some(store) = self.backend.dispatch_store()
                && let Some(row) = store.schedule_record(id).await?
                && (row.deleted
                    || row.target_kind == crate::ScheduleKind::Enqueue
                    || row.def.validate_calendar().is_err())
            {
                return Err(crate::dispatch::stale());
            }
            return Err(JobLoomError::RegistryNotConfigured(id.to_owned()));
        }
        let binding = binding.expect("checked registration");
        if !self.backend.schedule_available() {
            return Err(JobLoomError::BackendUnavailable(
                "schedule authority unavailable".into(),
            ));
        }
        let mut req = ScheduleClaim::manual(id, &self.instance_id);
        req.lease_duration_ms = self.lease_duration_ms;
        req.expected_revision = Some(binding.revision);
        match self.backend.claim_schedule_run(req).await {
            Ok(run) => Ok((run, binding.handler)),
            Err(error) => Err(self
                .callback_error("manual", id, Some(binding.revision), error)
                .await),
        }
    }

    pub(crate) async fn execute_schedule(
        &self,
        run: ScheduleRun,
        handler: ScheduleHandlerFn,
    ) -> Result<ScheduleRun> {
        let lease = run.lease();
        let result = leased(
            self.lease_duration_ms,
            async { Ok(handler().await) },
            || {
                self.backend
                    .heartbeat_schedule_run(&lease, self.lease_duration_ms)
            },
        )
        .await?;
        let (status, summary, error) = match result {
            Ok(summary) => (ScheduleRunStatus::Completed, summary, None),
            Err(error) => (ScheduleRunStatus::Failed, None, Some(error)),
        };
        let finished = self
            .backend
            .finish_schedule_run(&lease, status, summary, error)
            .await?;
        self.runtime.emit(Observation::ScheduleSettled(status));
        Ok(finished)
    }

    /// Accept a manual execution and return the initial running row for
    /// HTTP 202. Its lifetime is not tied to the caller's request future.
    pub async fn accept_schedule_now(&self, id: &str) -> Result<ScheduleRun> {
        let (run, handler) = self.admit_manual(id).await?;
        let background = run.clone();
        let loom = self.clone();
        tokio::spawn(async move {
            if let Err(error) = loom.execute_schedule(background, handler).await {
                loom.observe_error(&error);
            }
        });
        Ok(run)
    }
}
