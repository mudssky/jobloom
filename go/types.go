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

type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusRunning   JobStatus = "running"
	JobStatusRetryWait JobStatus = "retry_wait"
	JobStatusCompleted JobStatus = "completed"
	JobStatusDead      JobStatus = "dead"
	JobStatusCancelled JobStatus = "cancelled"
)

type AttemptStatus string

const (
	AttemptStatusRunning   AttemptStatus = "running"
	AttemptStatusCompleted AttemptStatus = "completed"
	AttemptStatusRetry     AttemptStatus = "retry"
	AttemptStatusFailed    AttemptStatus = "failed"
	AttemptStatusLost      AttemptStatus = "lost"
)

type RunStatus string

const (
	RunStatusPending       RunStatus = "pending"
	RunStatusRunning       RunStatus = "running"
	RunStatusCompleted     RunStatus = "completed"
	RunStatusFailed        RunStatus = "failed"
	RunStatusPartialFailed RunStatus = "partial_failed"
	RunStatusCancelled     RunStatus = "cancelled"
)

type RunControlStatus string

const (
	RunControlActive    RunControlStatus = "active"
	RunControlPaused    RunControlStatus = "paused"
	RunControlCancelled RunControlStatus = "cancelled"
)

type ScheduleMode string

const (
	ScheduleModeCAS    ScheduleMode = "cas"
	ScheduleModeLeader ScheduleMode = "leader"
)

type TriggerSource string

const (
	TriggerSchedule TriggerSource = "schedule"
	TriggerManual   TriggerSource = "manual"
	TriggerEvent    TriggerSource = "event"
)

type ScheduleRunStatus string

const (
	ScheduleRunRunning   ScheduleRunStatus = "running"
	ScheduleRunCompleted ScheduleRunStatus = "completed"
	ScheduleRunFailed    ScheduleRunStatus = "failed"
	ScheduleRunSkipped   ScheduleRunStatus = "skipped"
)

type BackendMode string

const (
	BackendModeMemory              BackendMode = "memory"
	BackendModeSQLite              BackendMode = "sqlite"
	BackendModePostgres            BackendMode = "postgres"
	BackendModeRedis               BackendMode = "redis"
	BackendModeRedisMemoryFallback BackendMode = "redis_memory_fallback"
)

type LeadershipState string

const (
	LeadershipSingle      LeadershipState = "single"
	LeadershipLeader      LeadershipState = "leader"
	LeadershipStandby     LeadershipState = "standby"
	LeadershipUnavailable LeadershipState = "unavailable"
)

type FallbackPolicy string

const (
	FallbackFailClosed FallbackPolicy = "fail_closed"
	FallbackMemory     FallbackPolicy = "fallback_memory"
)

// CodedError carries a stable spec/v1 machine error code.
type CodedError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *CodedError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

var (
	ErrNotFound               = &CodedError{Code: "not_found", Message: "resource not found"}
	ErrAlreadyExists          = &CodedError{Code: "already_exists", Message: "resource already exists"}
	ErrFencingMismatch        = &CodedError{Code: "fencing_mismatch", Message: "fencing token or active attempt mismatch"}
	ErrScheduleAlreadyRunning = &CodedError{Code: "schedule_already_running", Message: "schedule is already running"}
	ErrInvalidTransition      = &CodedError{Code: "invalid_state_transition", Message: "invalid state transition"}
	ErrBackendUnavailable     = &CodedError{Code: "backend_unavailable", Message: "backend unavailable"}
	ErrRegistryNotConfigured  = &CodedError{Code: "registry_not_configured", Message: "handler registry not configured"}
)

func IsCode(err error, code string) bool {
	var ce *CodedError
	if errors.As(err, &ce) {
		return ce.Code == code
	}
	return false
}

// DatabaseNamingConfig isolates JobLoom tables inside a host application database.
type DatabaseNamingConfig struct {
	Schema      string `json:"schema,omitempty"`
	TablePrefix string `json:"table_prefix"`
}

func DefaultDatabaseNaming() DatabaseNamingConfig {
	return DatabaseNamingConfig{TablePrefix: "jobloom_"}
}

func (c DatabaseNamingConfig) Table(logical string) string {
	prefix := c.TablePrefix
	if prefix == "" {
		prefix = "jobloom_"
	}
	base := prefix + logical
	if c.Schema != "" {
		return c.Schema + "." + base
	}
	return base
}

type Run struct {
	ID             string           `json:"id"`
	TaskType       string           `json:"task_type"`
	Queue          string           `json:"queue"`
	Status         RunStatus        `json:"status"`
	ControlStatus  RunControlStatus `json:"control_status"`
	ParentRunID    string           `json:"parent_run_id,omitempty"`
	RerunKind      string           `json:"rerun_kind,omitempty"`
	RerunReason    string           `json:"rerun_reason,omitempty"`
	RunConcurrency int              `json:"run_concurrency"`
	TotalItems     int64            `json:"total_items"`
	CompletedItems int64            `json:"completed_items"`
	FailedItems    int64            `json:"failed_items"`
	CancelledItems int64            `json:"cancelled_items"`
	CreatedAt      time.Time        `json:"created_at"`
	StartedAt      *time.Time       `json:"started_at,omitempty"`
	FinishedAt     *time.Time       `json:"finished_at,omitempty"`
	UpdatedAt      time.Time        `json:"updated_at"`
}

type Job struct {
	ID               string          `json:"id"`
	RunID            string          `json:"run_id,omitempty"`
	Queue            string          `json:"queue"`
	JobType          string          `json:"job_type"`
	ItemKey          string          `json:"item_key,omitempty"`
	DedupKey         string          `json:"dedup_key,omitempty"`
	Priority         Priority        `json:"priority"`
	Status           JobStatus       `json:"status"`
	Payload          json.RawMessage `json:"payload_json"`
	Result           json.RawMessage `json:"result_json,omitempty"`
	Phase            string          `json:"phase,omitempty"`
	Attempts         int             `json:"attempts"`
	MaxAttempts      int             `json:"max_attempts"`
	FencingToken     int64           `json:"fencing_token"`
	ActiveAttemptID  string          `json:"active_attempt_id,omitempty"`
	LockedBy         string          `json:"locked_by,omitempty"`
	LockedUntil      *time.Time      `json:"locked_until,omitempty"`
	RunAt            time.Time       `json:"run_at"`
	LastErrorCode    string          `json:"last_error_code,omitempty"`
	LastErrorMessage string          `json:"last_error_message,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
	StartedAt        *time.Time      `json:"started_at,omitempty"`
	FinishedAt       *time.Time      `json:"finished_at,omitempty"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

type Attempt struct {
	ID           string          `json:"id"`
	JobID        string          `json:"job_id"`
	AttemptNo    int             `json:"attempt_no"`
	FencingToken int64           `json:"fencing_token"`
	WorkerID     string          `json:"worker_id"`
	Status       AttemptStatus   `json:"status"`
	Phase        string          `json:"phase,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
	ErrorMessage string          `json:"error_message,omitempty"`
	Result       json.RawMessage `json:"result_json,omitempty"`
	StartedAt    time.Time       `json:"started_at"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
}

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

func Every(id string, d time.Duration) ScheduleDef {
	secs := int64(d.Seconds())
	if secs < 1 {
		secs = 1
	}
	return ScheduleDef{
		ID:              id,
		Name:            id,
		IntervalSeconds: secs,
		Timezone:        "UTC",
		Mode:            ScheduleModeCAS,
	}
}

func Cron(id, expr string) ScheduleDef {
	return ScheduleDef{
		ID:       id,
		Name:     id,
		CronExpr: expr,
		Timezone: "UTC",
		Mode:     ScheduleModeCAS,
	}
}

type ScheduleState struct {
	ID                  string            `json:"id"`
	Name                string            `json:"name"`
	CronExpr            string            `json:"cron_expr,omitempty"`
	IntervalSeconds     int64             `json:"interval_seconds,omitempty"`
	Timezone            string            `json:"timezone"`
	Mode                ScheduleMode      `json:"mode"`
	AllowConcurrent     bool              `json:"allow_concurrent"`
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

type ScheduleRun struct {
	ID            string            `json:"id"`
	ScheduleID    string            `json:"schedule_id"`
	TriggerSource TriggerSource     `json:"trigger_source"`
	InstanceID    string            `json:"instance_id"`
	Status        ScheduleRunStatus `json:"status"`
	Summary       string            `json:"summary,omitempty"`
	ErrorMessage  string            `json:"error_message,omitempty"`
	StartedAt     time.Time         `json:"started_at"`
	FinishedAt    *time.Time        `json:"finished_at,omitempty"`
	DurationMs    *int64            `json:"duration_ms,omitempty"`
}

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

type QueueStats struct {
	Queue     string `json:"queue"`
	Pending   int64  `json:"pending"`
	Running   int64  `json:"running"`
	RetryWait int64  `json:"retry_wait"`
	Completed int64  `json:"completed"`
	Dead      int64  `json:"dead"`
	Cancelled int64  `json:"cancelled"`
}
