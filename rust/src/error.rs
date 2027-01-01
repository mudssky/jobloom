use thiserror::Error;

/// Stable machine-readable error codes defined in `spec/v1/README.md`.
#[derive(Debug, Error)]
pub enum JobLoomError {
    #[error("resource not found: {0}")]
    NotFound(String),

    #[error("resource already exists: {0}")]
    AlreadyExists(String),

    #[error("fencing token mismatch for job {job_id}: expected active attempt/token")]
    FencingMismatch { job_id: String },

    #[error("schedule `{0}` is already running")]
    ScheduleAlreadyRunning(String),

    #[error("invalid state transition: {0}")]
    InvalidStateTransition(String),

    #[error("rate limited on resource `{0}`")]
    RateLimited(String),

    #[error("backend unavailable: {0}")]
    BackendUnavailable(String),

    /// SQLite requires the transaction owner to decide whether to restart.
    #[error("SQLite write contention (extended code {code})")]
    SqliteBusy { code: i32 },

    #[error("submission or commit outcome unknown")]
    OutcomeUnknown,

    /// Error propagated by an owner operation, not by the step callback.
    /// The underlying machine code remains unchanged.
    #[error("{source}")]
    StepStorage {
        source: Box<JobLoomError>,
        committing: bool,
    },

    #[error("authentication required")]
    Unauthorized,

    #[error("operation forbidden")]
    Forbidden,

    #[error("handler registry not configured for `{0}`")]
    RegistryNotConfigured(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

impl JobLoomError {
    /// Returns the stable wire error code matching `spec/v1/openapi.yaml`.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::AlreadyExists(_) => "already_exists",
            Self::FencingMismatch { .. } => "fencing_mismatch",
            Self::ScheduleAlreadyRunning(_) => "schedule_already_running",
            Self::InvalidStateTransition(_) => "invalid_state_transition",
            Self::RateLimited(_) => "rate_limited",
            Self::BackendUnavailable(_) | Self::SqliteBusy { .. } => "backend_unavailable",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::StepStorage { source, .. } => source.code(),
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::RegistryNotConfigured(_) => "registry_not_configured",
            Self::InvalidArgument(_) => "invalid_argument",
            Self::Serialization(_) => "invalid_argument",
            Self::Internal(_) => "internal_error",
        }
    }
}

pub type Result<T> = std::result::Result<T, JobLoomError>;
