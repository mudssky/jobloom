//! Optional atomic Schedule delivery, Run finishes and host authorization.
//! Input targets are private. The read capability exposes only projections.
mod api;
mod record;
mod target;
mod views;
pub use api::*;
pub use record::*;
pub use target::*;
pub use views::*;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::{Page, Result, ScheduleDef, ScheduleState};

/// Public-safe discovery and receipt reads, without any write capability.
#[async_trait]
pub trait DispatchReader: Send + Sync {
    /// Return live definitions by ID; an exact lookup includes the tombstone.
    async fn list_schedule_definitions(&self, id: Option<&str>) -> Result<Vec<ScheduleDefinition>>;
    /// Read retained deliveries by (started_at, id) descending with live Job status.
    async fn list_schedule_deliveries(&self, id: &str, page: Page)
    -> Result<Vec<ScheduleDelivery>>;
}

/// A store offering this capability honors an immutable on_finish target
/// in submit_run and every terminal transition, without a local registry.
#[async_trait]
pub trait RunFinishStore: Send + Sync {
    /// Read at most the last 16 terminal generations, newest first.
    async fn list_run_finishes(&self, run_id: &str) -> Result<RunFinishHistory>;
}

/// Trusted storage boundary. Public controllers must use [crate::JobLoom]
/// to authorize the exact target outside the storage transaction.
#[async_trait]
pub trait DispatchStore: Send + Sync {
    /// False for legacy fallback handles which support only callback discovery.
    fn can_enqueue(&self) -> bool {
        true
    }
    /// Private exact lookup for policy evaluation. Not an Ops projection.
    async fn schedule_record(&self, id: &str) -> Result<Option<ScheduleRecord>>;
    /// One indexed page, without lookahead or wraparound.
    async fn list_due_schedules(&self, request: DueSchedules) -> Result<Vec<ScheduleRecord>>;
    /// Create, replace or explicitly recreate an Enqueue at the given revision.
    async fn declare_schedule(
        &self,
        def: ScheduleDef,
        target: EnqueueTarget,
        expected_revision: i64,
        initial: DateTime<Utc>,
    ) -> Result<ScheduleRecord>;
    /// Guard a callback registration, including rebind after retirement.
    async fn register_callback(
        &self,
        def: ScheduleDef,
        expected_revision: i64,
        initial: DateTime<Utc>,
    ) -> Result<ScheduleState>;
    /// Conditional Enqueue pause, preserving the cursor and incrementing only on change.
    async fn set_schedule_paused(
        &self,
        id: &str,
        expected_revision: i64,
        paused: bool,
    ) -> Result<ScheduleRecord>;
    /// Retain the identity and high-water mark, never a reusable absent row.
    async fn unregister_schedule(&self, id: &str, expected_revision: i64)
    -> Result<ScheduleRecord>;
    /// Commit cursor, completed receipt, summary and Job decision atomically.
    async fn dispatch_schedule(&self, request: DispatchRequest) -> Result<ScheduleDelivery>;
}

pub(crate) fn unsupported() -> crate::JobLoomError {
    crate::JobLoomError::BackendUnavailable("dispatch capability not supported".into())
}

pub(crate) fn stale() -> crate::JobLoomError {
    crate::JobLoomError::InvalidStateTransition("stale or incompatible schedule".into())
}

pub(crate) fn corrupt() -> crate::JobLoomError {
    crate::JobLoomError::Internal("invalid dispatch projection".into())
}
