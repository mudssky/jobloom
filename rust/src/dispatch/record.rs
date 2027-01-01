use std::ops::{Deref, DerefMut};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{DeliveryOutcome, EnqueueTarget, ScheduleDelivery, stale};
use crate::backend::{instant, invalid, validate_nonempty};
use crate::types::optional_time;
use crate::{
    Job, JobLoomError, LeaderGuard, Result, ScheduleDef, ScheduleMode, ScheduleRun,
    ScheduleRunStatus, ScheduleState, TriggerSource,
};

type Time = DateTime<Utc>;

/// Durable destination kind; changing election mode cannot change this identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    Callback,
    Enqueue,
}

/// Private storage record including the policy input. Use
/// [super::ScheduleDefinition] for all ordinary listing and HTTP responses.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScheduleRecord {
    #[serde(flatten)]
    pub state: ScheduleState,
    pub target_kind: ScheduleKind,
    #[serde(rename = "target_json", alias = "target")]
    pub target: Option<EnqueueTarget>,
    pub deleted: bool,
    pub retired_once: bool,
    #[serde(serialize_with = "optional_time")]
    pub last_scheduled_for: Option<Time>,
}

impl Deref for ScheduleRecord {
    type Target = ScheduleState;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl DerefMut for ScheduleRecord {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

/// One seek position in the immutable-cutoff sweep.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DueCursor {
    pub next_run_at: Time,
    pub id: String,
}

/// Request one page, no lookahead. The runtime, not storage, keeps the cursor.
#[derive(Clone, Debug)]
pub struct DueSchedules {
    pub cutoff: Time,
    pub after: Option<DueCursor>,
    pub limit: usize,
}

impl DueSchedules {
    /// Start a 64-row sweep using an authority clock sample.
    pub fn new(cutoff: Time) -> Self {
        Self {
            cutoff,
            after: None,
            limit: 64,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        instant(self.cutoff)?;
        if !(1..=64).contains(&self.limit) {
            return Err(invalid("due page must contain 1..=64 rows"));
        }
        if let Some(after) = &self.after {
            instant(after.next_run_at)?;
            validate_id(&after.id)?;
        }
        Ok(())
    }
}

/// Manual and automatic proofs are disjoint. Neither supplies Job input.
#[derive(Clone, Debug)]
pub enum DispatchTrigger {
    Manual {
        request_id: String,
    },
    Automatic {
        scheduled_for: Time,
        next_run_at: Time,
        generation: Option<i64>,
    },
}

/// A request to admit the stored Enqueue target for exactly one occurrence.
#[derive(Clone, Debug)]
pub struct DispatchRequest {
    pub schedule_id: String,
    pub expected_revision: i64,
    pub instance_id: String,
    pub trigger: DispatchTrigger,
}

pub(crate) fn valid_intent(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn validate_id(id: &str) -> Result<()> {
    validate_nonempty(id, "invalid schedule ID")?;
    if matches!(id, "." | "..") || id.contains(['/', '\\']) {
        return Err(invalid("invalid schedule ID"));
    }
    Ok(())
}

pub(crate) fn revision(value: i64, create: bool) -> Result<()> {
    if !((if create { 0 } else { 1 })..=i32::MAX as i64).contains(&value) {
        return Err(invalid("invalid schedule revision"));
    }
    Ok(())
}

impl DispatchRequest {
    /// A manual intent. Retain the same identity for reconciliation.
    pub fn manual(
        id: impl Into<String>,
        expected_revision: i64,
        instance_id: impl Into<String>,
        request_id: impl Into<String>,
    ) -> Self {
        Self {
            schedule_id: id.into(),
            expected_revision,
            instance_id: instance_id.into(),
            trigger: DispatchTrigger::Manual {
                request_id: request_id.into(),
            },
        }
    }

    /// An observed automatic tick and a coalesced proposed cursor.
    pub fn automatic(
        observed: &ScheduleState,
        instance_id: impl Into<String>,
        next_run_at: Time,
        generation: Option<i64>,
    ) -> Result<Self> {
        let scheduled_for = observed.next_run_at.ok_or_else(stale)?;
        Ok(Self {
            schedule_id: observed.def.id.clone(),
            expected_revision: observed.revision,
            instance_id: instance_id.into(),
            trigger: DispatchTrigger::Automatic {
                scheduled_for,
                next_run_at,
                generation,
            },
        })
    }

    pub(crate) fn validate(&self) -> Result<()> {
        validate_id(&self.schedule_id)?;
        revision(self.expected_revision, false)?;
        validate_nonempty(&self.instance_id, "invalid dispatch instance")?;
        match &self.trigger {
            DispatchTrigger::Manual { request_id } if !valid_intent(request_id) => {
                return Err(invalid("invalid manual request ID"));
            }
            DispatchTrigger::Automatic {
                scheduled_for,
                next_run_at,
                ..
            } => {
                instant(*scheduled_for)?;
                instant(*next_run_at)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn run_id(&self) -> String {
        match &self.trigger {
            DispatchTrigger::Manual { request_id } => format!("srun_{request_id}"),
            DispatchTrigger::Automatic { .. } => Uuid::new_v4().to_string(),
        }
    }

    pub(crate) fn prior(&self, delivery: &ScheduleDelivery) -> Result<()> {
        if !matches!(self.trigger, DispatchTrigger::Manual { .. })
            || self.schedule_id != delivery.schedule_id
            || self.expected_revision != delivery.revision
            || delivery.trigger_source != TriggerSource::Manual
            || delivery.id != self.run_id()
        {
            return Err(JobLoomError::AlreadyExists(
                "request ID already bound".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn check_receipt(&self, delivery: &ScheduleDelivery) -> Result<()> {
        let matches = match self.trigger {
            DispatchTrigger::Manual { .. } => self.prior(delivery).is_ok(),
            DispatchTrigger::Automatic { scheduled_for, .. } => {
                delivery.trigger_source == TriggerSource::Schedule
                    && delivery.scheduled_for == Some(scheduled_for)
            }
        };
        if !matches
            || delivery.revision != self.expected_revision
            || delivery.check(&self.schedule_id).is_err()
        {
            return Err(JobLoomError::OutcomeUnknown);
        }
        Ok(())
    }
}

impl ScheduleRecord {
    pub(crate) fn check_callback(&self, expected: Option<i64>) -> Result<()> {
        if crate::canonical_timezone(&self.def.timezone).is_err()
            || self.deleted
            || self.target_kind != ScheduleKind::Callback
            || (self.retired_once || expected.is_some()) && expected != Some(self.revision)
        {
            return Err(stale());
        }
        Ok(())
    }

    pub(crate) fn observed(&self, expected: i64) -> Result<()> {
        revision(expected, false)?;
        if self.deleted || self.revision != expected {
            return Err(stale());
        }
        Ok(())
    }

    fn bump(&mut self) -> Result<()> {
        if self.revision >= i32::MAX as i64 {
            return Err(stale());
        }
        self.revision += 1;
        Ok(())
    }

    /// Validate and construct a detached replacement. Never mutate the live
    /// Memory row before all checks have passed.
    pub(crate) fn write(
        old: Option<Self>,
        def: ScheduleDef,
        target: Option<EnqueueTarget>,
        expected: Option<i64>,
        initial: Option<Time>,
        now: Time,
    ) -> Result<Self> {
        let def = def.normalized()?;
        let next = initial.map(instant).transpose()?;
        if let Some(expected) = expected {
            revision(expected, true)?;
            if expected != old.as_ref().map_or(0, |s| s.revision) {
                return Err(stale());
            }
        }
        let kind = if let Some(target) = &target {
            target.validate()?;
            if def.allow_concurrent || expected.is_none() || next.is_none() {
                return Err(invalid("invalid Enqueue definition"));
            }
            if next <= Some(now) || next <= old.as_ref().and_then(|s| s.last_scheduled_for) {
                return Err(stale());
            }
            ScheduleKind::Enqueue
        } else {
            ScheduleKind::Callback
        };
        if let Some(mut row) = old {
            row.def.project_timezone();
            if row.target_kind != kind || row.retired_once && expected.is_none() {
                return Err(stale());
            }
            if !row.deleted && kind == ScheduleKind::Callback && row.def == def {
                return Ok(row);
            }
            row.bump()?;
            if row.deleted {
                row.deleted = false;
                row.enabled = true;
                row.paused = false;
            }
            row.def = def;
            row.target = target;
            row.next_run_at = next;
            row.updated_at = now;
            return Ok(row);
        }
        Ok(Self {
            state: ScheduleState {
                def,
                revision: 1,
                enabled: true,
                paused: false,
                running_run_id: None,
                next_run_at: next,
                last_run_at: None,
                last_status: None,
                last_duration_ms: None,
                last_summary: None,
                last_error: None,
                consecutive_failures: 0,
                updated_at: now,
            },
            target_kind: kind,
            target,
            deleted: false,
            retired_once: false,
            last_scheduled_for: None,
        })
    }

    pub(crate) fn set_pause(
        &mut self,
        expected: Option<i64>,
        paused: bool,
        now: Time,
    ) -> Result<()> {
        match expected {
            Some(revision) => {
                self.observed(revision)?;
                if self.target_kind != ScheduleKind::Enqueue {
                    return Err(stale());
                }
                if self.paused == paused {
                    return Ok(());
                }
                self.bump()?;
            }
            None if self.deleted || self.target_kind != ScheduleKind::Callback => {
                return Err(stale());
            }
            None => {}
        }
        self.paused = paused;
        self.updated_at = now;
        Ok(())
    }

    pub(crate) fn retire(&mut self, expected: i64, busy: bool, now: Time) -> Result<()> {
        self.observed(expected)?;
        if busy {
            return Err(JobLoomError::ScheduleAlreadyRunning(self.def.id.clone()));
        }
        self.bump()?;
        self.deleted = true;
        self.retired_once = true;
        self.enabled = false;
        self.paused = false;
        self.target = None;
        self.next_run_at = None;
        self.running_run_id = None;
        self.updated_at = now;
        Ok(())
    }

    pub(crate) fn check_dispatch(
        &self,
        req: &DispatchRequest,
        guard: Option<&LeaderGuard>,
        now: Time,
    ) -> Result<&EnqueueTarget> {
        self.observed(req.expected_revision)?;
        if !self.enabled
            || crate::canonical_timezone(&self.def.timezone).is_err()
            || self.target_kind != ScheduleKind::Enqueue
            || self.def.id != req.schedule_id
        {
            return Err(stale());
        }
        if let DispatchTrigger::Automatic {
            scheduled_for,
            next_run_at,
            ..
        } = req.trigger
        {
            if self.paused
                || self.next_run_at != Some(scheduled_for)
                || scheduled_for > now
                || next_run_at <= now
                || self
                    .last_scheduled_for
                    .is_some_and(|last| last >= scheduled_for)
            {
                return Err(stale());
            }
            self.check_dispatch_guard(req, guard, now)?;
        }
        self.target.as_ref().ok_or_else(super::corrupt)
    }

    pub(crate) fn check_dispatch_guard(
        &self,
        req: &DispatchRequest,
        guard: Option<&LeaderGuard>,
        now: Time,
    ) -> Result<()> {
        if let DispatchTrigger::Automatic {
            generation,
            next_run_at,
            ..
        } = req.trigger
        {
            if self.def.mode == ScheduleMode::Leader
                && guard.is_none_or(|g| {
                    g.lock_name != "scheduler"
                        || g.holder_id != req.instance_id
                        || Some(g.generation) != generation
                        || g.expires_at <= now
                })
            {
                return Err(JobLoomError::FencingMismatch {
                    job_id: req.schedule_id.clone(),
                });
            }
            if next_run_at <= now {
                return Err(stale());
            }
        }
        Ok(())
    }

    /// Construct a completed admission receipt, not an execution lease.
    pub(crate) fn deliver(
        &mut self,
        req: &DispatchRequest,
        id: String,
        job: &Job,
        outcome: DeliveryOutcome,
        now: Time,
    ) -> (ScheduleRun, ScheduleDelivery) {
        let (trigger_source, scheduled_for) = match req.trigger {
            DispatchTrigger::Manual { .. } => (TriggerSource::Manual, None),
            DispatchTrigger::Automatic {
                scheduled_for,
                next_run_at,
                ..
            } => {
                self.last_scheduled_for = Some(scheduled_for);
                self.next_run_at = Some(next_run_at);
                (TriggerSource::Schedule, Some(scheduled_for))
            }
        };
        let run = ScheduleRun {
            id: id.clone(),
            schedule_id: self.def.id.clone(),
            scheduled_for,
            locked_until: None,
            trigger_source,
            instance_id: req.instance_id.clone(),
            status: ScheduleRunStatus::Completed,
            summary: None,
            error_message: None,
            started_at: now,
            finished_at: Some(now),
            duration_ms: Some(0),
        };
        self.last_run_at = Some(now);
        self.last_status = Some(ScheduleRunStatus::Completed);
        self.last_duration_ms = Some(0);
        self.last_summary = None;
        self.last_error = None;
        self.consecutive_failures = 0;
        self.updated_at = now;
        let receipt = ScheduleDelivery {
            id,
            schedule_id: self.def.id.clone(),
            revision: self.revision,
            trigger_source,
            scheduled_for,
            started_at: now,
            outcome,
            job_id: job.id.clone(),
            job_status: Some(job.status),
        };
        (run, receipt)
    }
}
