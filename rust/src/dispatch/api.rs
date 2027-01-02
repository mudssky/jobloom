use std::sync::Arc;

use super::*;
use crate::backend::validate_nonempty;
use crate::{JobLoom, JobLoomError, Observation, ScheduleRunStatus, SubmitRunRequest, invalid};

/// Independent actions presented to the host before using a private target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DispatchAction {
    Declare,
    Replace,
    Recreate,
    Pause,
    Resume,
    Unregister,
    Manual,
    Automatic,
}

/// A borrowed, detached policy observation. The hook must be nonblocking
/// and must never log the input. Replacement checks both definitions.
pub enum DispatchAuthorization<'a> {
    Schedule {
        namespace: &'a str,
        action: DispatchAction,
        schedule: &'a ScheduleDef,
        target: &'a EnqueueTarget,
    },
    Finish {
        namespace: &'a str,
        task_type: &'a str,
        queue: &'a str,
        policy: &'a RunFinishPolicy,
    },
}

pub(crate) struct HostPolicy {
    namespace: String,
    authorize: Box<dyn Fn(DispatchAuthorization<'_>) -> bool + Send + Sync>,
}

impl HostPolicy {
    fn check(&self, request: DispatchAuthorization<'_>) -> Result<()> {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (self.authorize)(request)))
            .unwrap_or(false)
        {
            Ok(())
        } else {
            Err(JobLoomError::Forbidden)
        }
    }
}

impl JobLoom {
    /// Opt in to dispatch for this host namespace. The hook receives the
    /// complete stored target, not a redacted inventory entry. Default deny.
    pub fn with_dispatch_policy(
        mut self,
        namespace: impl Into<String>,
        authorize: impl Fn(DispatchAuthorization<'_>) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        let namespace = namespace.into();
        validate_nonempty(&namespace, "empty dispatch namespace")?;
        self.dispatch_policy = Some(Arc::new(HostPolicy {
            namespace,
            authorize: Box::new(authorize),
        }));
        Ok(self)
    }

    pub(crate) fn dispatcher(&self) -> Result<&dyn DispatchStore> {
        self.backend
            .dispatch_store()
            .filter(|store| store.can_enqueue())
            .ok_or_else(unsupported)
    }

    fn policy(&self) -> Result<&HostPolicy> {
        self.dispatch_policy
            .as_deref()
            .ok_or(JobLoomError::Forbidden)
    }

    pub(crate) fn authorize_schedule(
        &self,
        action: DispatchAction,
        def: &ScheduleDef,
        target: &EnqueueTarget,
    ) -> Result<()> {
        let policy = self.policy()?;
        policy.check(DispatchAuthorization::Schedule {
            namespace: &policy.namespace,
            action,
            schedule: def,
            target,
        })
    }

    pub(crate) fn authorize_finish(&self, req: &SubmitRunRequest) -> Result<()> {
        if let Some(target) = &req.on_finish {
            self.backend.run_finish_store().ok_or_else(unsupported)?;
            req.validate()?;
            let policy = self.policy()?;
            policy.check(DispatchAuthorization::Finish {
                namespace: &policy.namespace,
                queue: &req.queue,
                task_type: &req.task_type,
                policy: target,
            })?;
        }
        Ok(())
    }

    async fn observed_schedule(&self, id: &str, expected: i64) -> Result<ScheduleRecord> {
        validate_id(id)?;
        revision(expected, false)?;
        let mut row = self
            .dispatcher()?
            .schedule_record(id)
            .await?
            .ok_or_else(|| JobLoomError::NotFound(id.into()))?;
        if row.def.id != id {
            return Err(corrupt());
        }
        row.observed(expected)?;
        row.def.project_timezone();
        Ok(row)
    }

    /// Create (revision zero), fully replace or recreate an Enqueue schedule.
    /// Neither registration nor authorization grants Job execution rights.
    pub async fn declare_schedule(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected_revision: i64,
    ) -> Result<ScheduleDefinition> {
        self.declare(def, target, expected_revision, false).await
    }

    pub(crate) async fn declare(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected: i64,
        public: bool,
    ) -> Result<ScheduleDefinition> {
        revision(expected, true)?;
        let def = def.normalized()?;
        if def.allow_concurrent {
            return Err(invalid("Enqueue cannot hold a callback lease"));
        }
        target.validate()?;
        let store = self.dispatcher()?;
        self.policy()?;
        let mut old = store.schedule_record(&def.id).await?;
        if old
            .as_ref()
            .is_some_and(|s| s.def.id != def.id || s.target_kind != ScheduleKind::Enqueue)
            || old.as_ref().map_or(0, |s| s.revision) != expected
            || expected == i32::MAX as i64
        {
            return Err(stale());
        }
        let action = match &mut old {
            None => DispatchAction::Declare,
            Some(old) if old.deleted => DispatchAction::Recreate,
            Some(old) => {
                old.def.project_timezone();
                let prior = old.target.as_ref().ok_or_else(corrupt)?;
                self.authorize_schedule(DispatchAction::Replace, &old.def, prior)?;
                if public && (prior.dedup_key.is_some() || prior.concurrency_key.is_some()) {
                    return Err(stale());
                }
                DispatchAction::Replace
            }
        };
        self.authorize_schedule(action, &def, &target)?;
        let now = self.backend.now().await?;
        let paused = old.as_ref().is_some_and(|row| !row.deleted && row.paused);
        let enabled = old.as_ref().is_none_or(|row| row.deleted || row.enabled);
        let anchor = old
            .and_then(|row| row.last_scheduled_for)
            .map_or(now, |last| last.max(now));
        let next = def.next_after(anchor, anchor)?;
        let mut row = store
            .declare_schedule(def.clone(), target.clone(), expected, next)
            .await?;
        if row.def.normalize_stored().is_err()
            || row.paused != paused
            || row.enabled != enabled
            || row.def != def
            || row.target.as_ref() != Some(&target)
            || row.next_run_at != Some(next)
        {
            return Err(JobLoomError::OutcomeUnknown);
        }
        written(&row, &def.id, expected + 1, ScheduleKind::Enqueue, false)
    }

    /// Set a live Enqueue pause at precisely the observed revision.
    pub async fn set_schedule_paused(
        &self,
        id: &str,
        expected: i64,
        paused: bool,
    ) -> Result<ScheduleDefinition> {
        self.policy()?;
        let old = self.observed_schedule(id, expected).await?;
        self.authorize_schedule(
            if paused {
                DispatchAction::Pause
            } else {
                DispatchAction::Resume
            },
            &old.def,
            old.target.as_ref().ok_or_else(stale)?,
        )?;
        let mut row = self
            .dispatcher()?
            .set_schedule_paused(id, expected, paused)
            .await?;
        row.def.project_timezone();
        if row.paused != paused
            || row.enabled != old.enabled
            || row.target != old.target
            || row.def != old.def
        {
            return Err(JobLoomError::OutcomeUnknown);
        }
        written(
            &row,
            id,
            expected + i64::from(old.paused != paused),
            ScheduleKind::Enqueue,
            false,
        )
    }

    /// Retire a live definition without cancelling any already admitted Job.
    /// Drain an active callback before retiring it.
    pub async fn unregister_schedule(&self, id: &str, expected: i64) -> Result<ScheduleDefinition> {
        self.retire(id, expected, false).await
    }

    pub(crate) async fn retire(
        &self,
        id: &str,
        expected: i64,
        enqueue_only: bool,
    ) -> Result<ScheduleDefinition> {
        if enqueue_only {
            self.policy()?;
        }
        let old = self.observed_schedule(id, expected).await?;
        if old.target_kind == ScheduleKind::Enqueue {
            self.authorize_schedule(
                DispatchAction::Unregister,
                &old.def,
                old.target.as_ref().ok_or_else(corrupt)?,
            )?;
        } else if enqueue_only {
            return Err(stale());
        }
        let row = self.dispatcher()?.unregister_schedule(id, expected).await?;
        let view = written(&row, id, expected + 1, old.target_kind, true)?;
        if old.target_kind == ScheduleKind::Callback {
            let mut bindings = self
                .schedule_handlers
                .write()
                .expect("schedule registry poisoned");
            if bindings.get(id).is_some_and(|b| b.revision <= expected) {
                bindings.remove(id);
                if bindings.is_empty() {
                    self.runtime.callbacks_removed();
                }
            }
        }
        Ok(view)
    }

    /// Manually deliver the *persisted* target. A retained request ID is
    /// idempotent only for the same schedule and current revision.
    pub async fn dispatch_schedule_now(
        &self,
        id: &str,
        expected: i64,
        request_id: &str,
    ) -> Result<ScheduleDelivery> {
        let req = DispatchRequest::manual(id, expected, &self.instance_id, request_id);
        req.validate()?;
        self.policy()?;
        let mut row = self.observed_schedule(id, expected).await?;
        row.def.normalize_stored()?;
        self.authorize_schedule(
            DispatchAction::Manual,
            &row.def,
            row.target.as_ref().ok_or_else(stale)?,
        )?;
        self.deliver(req).await
    }

    pub(crate) async fn deliver(&self, req: DispatchRequest) -> Result<ScheduleDelivery> {
        let delivery = self.dispatcher()?.dispatch_schedule(req.clone()).await?;
        req.check_receipt(&delivery)?;
        self.runtime
            .emit(Observation::ScheduleSettled(ScheduleRunStatus::Completed));
        Ok(delivery)
    }

    /// Return live public definitions, or an exact match including a tombstone.
    pub async fn list_schedule_definitions(
        &self,
        id: Option<&str>,
    ) -> Result<Vec<ScheduleDefinition>> {
        let rows = self
            .backend
            .dispatch_reader()
            .ok_or_else(unsupported)?
            .list_schedule_definitions(id)
            .await?;
        check_definitions(&rows, id)?;
        Ok(rows)
    }

    /// Return the retained Enqueue receipts and the current associated Job status.
    pub async fn list_schedule_deliveries(
        &self,
        id: &str,
        page: Page,
    ) -> Result<Vec<ScheduleDelivery>> {
        let rows = self
            .backend
            .dispatch_reader()
            .ok_or_else(unsupported)?
            .list_schedule_deliveries(id, page.clone())
            .await?;
        check_deliveries(&rows, id, &page)?;
        Ok(rows)
    }

    /// Return the last 16 immutable terminal generations and live associations.
    pub async fn list_run_finishes(&self, id: &str) -> Result<RunFinishHistory> {
        let history = self
            .backend
            .run_finish_store()
            .ok_or_else(unsupported)?
            .list_run_finishes(id)
            .await?;
        history.check(id)?;
        Ok(history)
    }
}

fn written(
    row: &ScheduleRecord,
    id: &str,
    revision: i64,
    kind: ScheduleKind,
    deleted: bool,
) -> Result<ScheduleDefinition> {
    let view = ScheduleDefinition::from(row);
    if view.id != id
        || view.revision != revision
        || view.kind != kind
        || view.deleted != deleted
        || view.check().is_err()
    {
        return Err(JobLoomError::OutcomeUnknown);
    }
    Ok(view)
}

pub(crate) fn check_definitions(rows: &[ScheduleDefinition], id: Option<&str>) -> Result<()> {
    let mut last = None;
    for row in rows {
        row.check()?;
        if last.is_some_and(|s: &str| s >= row.id.as_str())
            || id.map_or(row.deleted, |id| row.id != id)
        {
            return Err(corrupt());
        }
        last = Some(row.id.as_str());
    }
    Ok(())
}

pub(crate) fn check_deliveries(rows: &[ScheduleDelivery], id: &str, page: &Page) -> Result<()> {
    if rows.len() > page.limit {
        return Err(corrupt());
    }
    let mut last = page
        .before
        .as_ref()
        .map(|c| (c.before_ms, c.before_id.as_str()));
    for row in rows {
        row.check(id)?;
        let key = (row.started_at.timestamp_millis(), row.id.as_str());
        if last.is_some_and(|upper| key >= upper) {
            return Err(corrupt());
        }
        last = Some(key);
    }
    Ok(())
}
