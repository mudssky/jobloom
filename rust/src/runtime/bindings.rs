//! Process-local callbacks are fenced by the definition revision, never by
//! next_run_at, pause state or the presence of an active execution.
use std::sync::Arc;

use crate::{
    CancellationToken, DispatchStore, JobLoom, JobLoomError, Result, ScheduleKind, ScheduleRecord,
};

fn conflict(
    stage: &str,
    id: &str,
    bound: Option<i64>,
    observed: Option<&ScheduleRecord>,
) -> Option<JobLoomError> {
    let reason = match observed {
        None => "missing",
        Some(row) if row.def.id != id || row.target_kind != ScheduleKind::Callback => {
            "incompatible definition"
        }
        Some(row) if row.deleted => "retired",
        Some(row) if bound.is_none() && row.retired_once => "guarded registration required",
        Some(row) if bound.is_some_and(|n| n != row.revision) => "revision mismatch",
        _ => return None,
    };
    let bound = bound.map_or_else(|| "unguarded".to_owned(), |v| v.to_string());
    let actual = observed.map_or_else(|| "missing".to_owned(), |r| r.revision.to_string());
    Some(JobLoomError::InvalidStateTransition(format!(
        "{stage} callback {id:?}: {reason}, bound={bound}, observed={actual}"
    )))
}

impl JobLoom {
    pub(crate) fn callback_store(&self, stage: &str, id: &str) -> Result<&dyn DispatchStore> {
        self.backend.dispatch_store().ok_or_else(|| {
            JobLoomError::BackendUnavailable(format!(
                "{stage} callback {id:?} requires DispatchStore::list_due_schedules"
            ))
        })
    }

    // Read only on a definitive rejection. A later observation must never
    // turn an ambiguous commit, transport failure or busy slot into a conflict.
    pub(crate) async fn callback_error(
        &self,
        stage: &str,
        id: &str,
        expected: Option<i64>,
        error: JobLoomError,
    ) -> JobLoomError {
        if matches!(
            error,
            JobLoomError::InvalidStateTransition(_) | JobLoomError::NotFound(_)
        ) && let Some(store) = self.backend.dispatch_store()
            && let Ok(row) = store.schedule_record(id).await
            && let Some(detail) = conflict(stage, id, expected, row.as_ref())
        {
            return detail;
        }
        error
    }

    pub(super) async fn preflight_callbacks(&self, stop: &CancellationToken) -> Result<()> {
        let ids: Vec<_> = self
            .schedule_handlers
            .read()
            .expect("schedule registry poisoned")
            .keys()
            .cloned()
            .collect();
        // One exact lookup at a time. Do not hold a registry lock across
        // storage I/O or reject a replacement using the previous read.
        for id in ids {
            while let Some(binding) = self.schedule_handler(&id) {
                let result = tokio::select! {
                    biased;
                    () = stop.cancelled() => return Ok(()),
                    result = self.callback_store("start", &id)?.schedule_record(&id) => result,
                };
                if self
                    .schedule_handler(&id)
                    .is_none_or(|b| !Arc::ptr_eq(&b.handler, &binding.handler))
                {
                    continue;
                }
                let row = match result {
                    Err(JobLoomError::NotFound(_)) => None,
                    other => other?,
                };
                if let Some(error) = conflict("start", &id, Some(binding.revision), row.as_ref()) {
                    return Err(error);
                }
                break;
            }
        }
        Ok(())
    }
}
