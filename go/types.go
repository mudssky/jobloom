package jobloom

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Priority is a signed integer where higher values are claimed first.
type Priority int32

const (
	PriorityLow    Priority = -10
	PriorityNormal Priority = 0
	PriorityHigh   Priority = 10
	PriorityUrgent Priority = 100
)

// JobStatus is the lifecycle state of a queue item.
type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusRunning   JobStatus = "running"
	JobStatusRetryWait JobStatus = "retry_wait"
	JobStatusCompleted JobStatus = "completed"
	JobStatusDead      JobStatus = "dead"
	JobStatusCancelled JobStatus = "cancelled"
)

// AttemptStatus describes one claim, not the lifetime of its job.
type AttemptStatus string

const (
	AttemptStatusRunning   AttemptStatus = "running"
	AttemptStatusCompleted AttemptStatus = "completed"
	AttemptStatusRetry     AttemptStatus = "retry"
	AttemptStatusFailed    AttemptStatus = "failed"
	AttemptStatusLost      AttemptStatus = "lost"
)

// RunStatus is the lifecycle of a batch, independent of its control status.
type RunStatus string

const (
	RunStatusPending       RunStatus = "pending"
	RunStatusRunning       RunStatus = "running"
	RunStatusCompleted     RunStatus = "completed"
	RunStatusFailed        RunStatus = "failed"
	RunStatusPartialFailed RunStatus = "partial_failed"
	RunStatusCancelled     RunStatus = "cancelled"
)

// RunControlStatus governs whether a batch can issue new claims.
type RunControlStatus string

const (
	RunControlActive    RunControlStatus = "active"
	RunControlPaused    RunControlStatus = "paused"
	RunControlCancelled RunControlStatus = "cancelled"
)

// ScheduleMode selects CAS-only or leader-guarded CAS dispatch.
type ScheduleMode string

const (
	ScheduleModeCAS    ScheduleMode = "cas"
	ScheduleModeLeader ScheduleMode = "leader"
)

// TriggerSource identifies why an execution was admitted.
type TriggerSource string

const (
	TriggerSchedule TriggerSource = "schedule"
	TriggerManual   TriggerSource = "manual"
	TriggerEvent    TriggerSource = "event"
)

// ScheduleRunStatus is the state of one schedule execution.
type ScheduleRunStatus string

const (
	ScheduleRunRunning   ScheduleRunStatus = "running"
	ScheduleRunCompleted ScheduleRunStatus = "completed"
	ScheduleRunFailed    ScheduleRunStatus = "failed"
	ScheduleRunSkipped   ScheduleRunStatus = "skipped"
)

// BackendMode is the currently active storage mode.
type BackendMode string

const (
	BackendModeMemory              BackendMode = "memory"
	BackendModeSQLite              BackendMode = "sqlite"
	BackendModePostgres            BackendMode = "postgres"
	BackendModeRedis               BackendMode = "redis"
	BackendModeRedisMemoryFallback BackendMode = "redis_memory_fallback"
)

// LeadershipState reports the current local scheduler role.
type LeadershipState string

const (
	LeadershipSingle      LeadershipState = "single"
	LeadershipLeader      LeadershipState = "leader"
	LeadershipStandby     LeadershipState = "standby"
	LeadershipUnavailable LeadershipState = "unavailable"
)

// FallbackPolicy specifies whether new disposable work may use local memory.
type FallbackPolicy string

const (
	FallbackFailClosed FallbackPolicy = "fail_closed"
	FallbackMemory     FallbackPolicy = "fallback_memory"
)

// WorkerStatus is the presence state of a registered worker instance.
type WorkerStatus string

const (
	WorkerStatusOnline   WorkerStatus = "online"
	WorkerStatusDraining WorkerStatus = "draining"
	WorkerStatusOffline  WorkerStatus = "offline"
)

// CodedError carries a stable spec/v1 machine error code.
type CodedError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *CodedError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Stable API errors may be wrapped. Use errors.Is or IsCode rather than
// comparing serialized error messages.
var (
	ErrInvalidArgument        = &CodedError{Code: "invalid_argument", Message: "invalid argument"}
	ErrRateLimited            = &CodedError{Code: "rate_limited", Message: "rate limit exceeded"}
	ErrOutcomeUnknown         = &CodedError{Code: "outcome_unknown", Message: "write outcome unknown"}
	ErrUnauthorized           = &CodedError{Code: "unauthorized", Message: "authentication required"}
	ErrForbidden              = &CodedError{Code: "forbidden", Message: "operation forbidden"}
	ErrInternal               = &CodedError{Code: "internal_error", Message: "internal error"}
	ErrNotFound               = &CodedError{Code: "not_found", Message: "resource not found"}
	ErrAlreadyExists          = &CodedError{Code: "already_exists", Message: "resource already exists"}
	ErrFencingMismatch        = &CodedError{Code: "fencing_mismatch", Message: "fencing token or active attempt mismatch"}
	ErrScheduleAlreadyRunning = &CodedError{Code: "schedule_already_running", Message: "schedule is already running"}
	ErrInvalidTransition      = &CodedError{Code: "invalid_state_transition", Message: "invalid state transition"}
	ErrBackendUnavailable     = &CodedError{Code: "backend_unavailable", Message: "backend unavailable"}
	ErrRegistryNotConfigured  = &CodedError{Code: "registry_not_configured", Message: "handler registry not configured"}
)

// IsCode recognizes a stable code even on a wrapped backend error.
func IsCode(err error, code string) bool {
	var ce *CodedError
	if errors.As(err, &ce) && ce != nil {
		return ce.Code == code
	}
	return false
}

// Run is a batch snapshot with disjoint terminal counters.
type Run struct {
	TerminalGeneration int64            `json:"terminal_generation,string,omitempty"`
	ID                 string           `json:"id"`
	TaskType           string           `json:"task_type"`
	Queue              string           `json:"queue"`
	Status             RunStatus        `json:"status"`
	ControlStatus      RunControlStatus `json:"control_status"`
	ParentRunID        string           `json:"parent_run_id,omitempty"`
	RerunKind          string           `json:"rerun_kind,omitempty"`
	RerunReason        string           `json:"rerun_reason,omitempty"`
	RunningItems       int64            `json:"running_items"`
	Metadata           json.RawMessage  `json:"metadata_json,omitempty"`
	RunConcurrency     int              `json:"run_concurrency"`
	TotalItems         int64            `json:"total_items"`
	CompletedItems     int64            `json:"completed_items"`
	FailedItems        int64            `json:"failed_items"`
	CancelledItems     int64            `json:"cancelled_items"`
	CreatedAt          time.Time        `json:"created_at"`
	StartedAt          *time.Time       `json:"started_at,omitempty"`
	FinishedAt         *time.Time       `json:"finished_at,omitempty"`
	UpdatedAt          time.Time        `json:"updated_at"`
}

// Job is a private worker record; never serialize it as a public Ops view.
type Job struct {
	ID               string          `json:"id"`
	RunID            string          `json:"run_id,omitempty"`
	Queue            string          `json:"queue"`
	JobType          string          `json:"job_type"`
	ItemKey          string          `json:"item_key,omitempty"`
	DedupKey         string          `json:"dedup_key,omitempty"`
	ConcurrencyKey   string          `json:"concurrency_key,omitempty"`
	SubmissionID     string          `json:"submission_id,omitempty"`
	TraceParent      string          `json:"trace_parent,omitempty"`
	CacheKey         string          `json:"cache_key,omitempty"`
	Priority         Priority        `json:"priority"`
	Status           JobStatus       `json:"status"`
	Payload          json.RawMessage `json:"payload_json"`
	Result           json.RawMessage `json:"result_json,omitempty"`
	Phase            string          `json:"phase,omitempty"`
	Attempts         int             `json:"attempts"`
	MaxAttempts      int             `json:"max_attempts"`
	FencingToken     int64           `json:"fencing_token,string"`
	ActiveAttemptID  string          `json:"active_attempt_id,omitempty"`
	LockedBy         string          `json:"locked_by,omitempty"`
	ExecutionTimeout *time.Duration  `json:"execution_timeout,omitempty"`
	ExpiresAt        *time.Time      `json:"expires_at,omitempty"`
	LockedUntil      *time.Time      `json:"locked_until,omitempty"`
	RunAt            time.Time       `json:"run_at"`
	LastErrorCode    string          `json:"last_error_code,omitempty"`
	LastErrorMessage string          `json:"last_error_message,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
	StartedAt        *time.Time      `json:"started_at,omitempty"`
	FinishedAt       *time.Time      `json:"finished_at,omitempty"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

// Attempt records one lifetime execution of a Job.
type Attempt struct {
	ID                string          `json:"id"`
	JobID             string          `json:"job_id"`
	AttemptNo         int64           `json:"attempt_no,string"`
	FencingToken      int64           `json:"fencing_token,string"`
	WorkerID          string          `json:"worker_id"`
	Status            AttemptStatus   `json:"status"`
	Phase             string          `json:"phase,omitempty"`
	ErrorCode         string          `json:"error_code,omitempty"`
	ErrorMessage      string          `json:"error_message,omitempty"`
	Result            json.RawMessage `json:"result_json,omitempty"`
	ExecutionDeadline *time.Time      `json:"execution_deadline,omitempty"`
	StartedAt         time.Time       `json:"started_at"`
	FinishedAt        *time.Time      `json:"finished_at,omitempty"`
}

// ScheduleDef declares one interval or cron schedule.
type ScheduleDef struct {
	ID              string       `json:"id"`
	Name            string       `json:"name"`
	Description     string       `json:"description,omitempty"`
	CronExpr        string       `json:"cron_expr,omitempty"`
	IntervalSeconds int64        `json:"interval_seconds,omitempty"`
	Timezone        string       `json:"timezone"`
	Mode            ScheduleMode `json:"mode"`
	AllowConcurrent bool         `json:"allow_concurrent"`
}

// Every creates an interval definition. Registration requires positive whole seconds.
func Every(id string, d time.Duration) ScheduleDef {
	secs := int64(d / time.Second)
	if d%time.Second != 0 {
		secs = 0
	}
	return ScheduleDef{
		ID:              id,
		Name:            id,
		IntervalSeconds: secs,
		Timezone:        "UTC",
		Mode:            ScheduleModeCAS,
	}
}

// Cron creates a UTC cron definition. Override Timezone with an IANA name if needed.
func Cron(id, expr string) ScheduleDef {
	return ScheduleDef{
		ID:       id,
		Name:     id,
		CronExpr: expr,
		Timezone: "UTC",
		Mode:     ScheduleModeCAS,
	}
}

// ScheduleState contains the persisted definition, cursor and last outcome.
type ScheduleState struct {
	ScheduleDef
	Kind                ScheduleKind      `json:"target_kind,omitempty"`
	Target              *DispatchTarget   `json:"-"`
	Deleted             bool              `json:"deleted,omitempty"`
	RetiredOnce         bool              `json:"retired_once,omitempty"`
	LastScheduledFor    *time.Time        `json:"last_scheduled_for,omitempty"`
	Revision            int64             `json:"revision"`
	Enabled             bool              `json:"enabled"`
	Paused              bool              `json:"paused"`
	RunningRunID        string            `json:"running_run_id,omitempty"`
	NextRunAt           *time.Time        `json:"next_run_at,omitempty"`
	LastRunAt           *time.Time        `json:"last_run_at,omitempty"`
	LastStatus          ScheduleRunStatus `json:"last_status,omitempty"`
	LastDurationMs      *int64            `json:"last_duration_ms,omitempty"`
	LastSummary         string            `json:"last_summary,omitempty"`
	LastError           string            `json:"last_error,omitempty"`
	ConsecutiveFailures int               `json:"consecutive_failures"`
	UpdatedAt           time.Time         `json:"updated_at"`
}

// ScheduleRun records one leased schedule execution.
type ScheduleRun struct {
	ScheduleRevision int64             `json:"schedule_revision,omitempty"`
	DeliveryOutcome  DispatchOutcome   `json:"delivery_outcome,omitempty"`
	JobID            string            `json:"job_id,omitempty"`
	ScheduledFor     *time.Time        `json:"scheduled_for,omitempty"`
	LockedUntil      *time.Time        `json:"locked_until,omitempty"`
	ID               string            `json:"id"`
	ScheduleID       string            `json:"schedule_id"`
	TriggerSource    TriggerSource     `json:"trigger_source"`
	InstanceID       string            `json:"instance_id"`
	Status           ScheduleRunStatus `json:"status"`
	Summary          string            `json:"summary,omitempty"`
	ErrorMessage     string            `json:"error_message,omitempty"`
	StartedAt        time.Time         `json:"started_at"`
	FinishedAt       *time.Time        `json:"finished_at,omitempty"`
	DurationMs       *int64            `json:"duration_ms,omitempty"`
}

// HealthSnapshot describes one instance and its storage mode.
type HealthSnapshot struct {
	ServiceName    string          `json:"service_name"`
	InstanceID     string          `json:"instance_id"`
	BackendMode    BackendMode     `json:"backend_mode"`
	Degraded       bool            `json:"degraded"`
	DegradedReason string          `json:"degraded_reason,omitempty"`
	Leadership     LeadershipState `json:"leadership"`
	SpecVersion    string          `json:"spec_version"`
	Timestamp      time.Time       `json:"timestamp"`
}

// QueueStats reports retained job counts by status.
type QueueStats struct {
	Queue     string `json:"queue"`
	Pending   int64  `json:"pending"`
	Running   int64  `json:"running"`
	RetryWait int64  `json:"retry_wait"`
	Completed int64  `json:"completed"`
	Dead      int64  `json:"dead"`
	Cancelled int64  `json:"cancelled"`
}

// Worker is a private storage record of a registered worker instance.
// Never serialize it directly as a public Ops view (metadata_json is host-only).
type Worker struct {
	WorkerID        string          `json:"worker_id"`
	ServiceName     string          `json:"service_name"`
	Queues          []string        `json:"queues"`
	JobTypes        []string        `json:"job_types"`
	Concurrency     int             `json:"concurrency"`
	Metadata        json.RawMessage `json:"metadata_json,omitempty"`
	Status          WorkerStatus    `json:"status"`
	StartedAt       time.Time       `json:"started_at"`
	LastHeartbeatAt time.Time       `json:"last_heartbeat_at"`
	ExpiresAt       time.Time       `json:"expires_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

// ResourceLimit configures cross-worker concurrency and minimum start interval
// for jobs sharing a concurrency_key. At least one of MaxConcurrency (>0) or
// MinInterval (>=0, whole milliseconds) must be set.
type ResourceLimit struct {
	ResourceKey    string         `json:"resource_key"`
	MaxConcurrency *int           `json:"max_concurrency,omitempty"`
	MinInterval    *time.Duration `json:"min_interval,omitempty"`
	CooldownUntil  *time.Time     `json:"cooldown_until,omitempty"`
	NextAllowedAt  *time.Time     `json:"next_allowed_at,omitempty"`
	UpdatedAt      time.Time      `json:"updated_at"`
}
