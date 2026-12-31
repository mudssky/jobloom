package jobloom

import (
	"context"
	"encoding/json"
	"time"
)

type EnqueueRequest struct {
	Queue       string
	JobType     string
	Payload     json.RawMessage
	RunID       string
	ItemKey     string
	DedupKey    string
	Priority    Priority
	MaxAttempts int
	RunAt       time.Time
}

type EnqueueOutcome struct {
	Job            Job  `json:"job"`
	Deduplicated   bool `json:"deduplicated"`
	PriorityBumped bool `json:"priority_bumped"`
}

type ClaimRequest struct {
	Queue         string
	WorkerID      string
	Limit         int
	LeaseDuration time.Duration
	Now           time.Time
}

type ClaimedJob struct {
	Job     Job
	Attempt Attempt
}

type JobFilter struct {
	Queue  string
	Status JobStatus
	RunID  string
	Limit  int
}

type SubmitRunItem struct {
	ItemKey  string
	DedupKey string
	Payload  json.RawMessage
	Priority Priority
}

type SubmitRunRequest struct {
	TaskType       string
	Queue          string
	RunConcurrency int
	MaxAttempts    int
	Items          []SubmitRunItem
}

// Backend is the unified storage & dispatch interface for Memory, SQLite, PostgreSQL, and Redis.
type Backend interface {
	Mode() BackendMode
	DegradedReason() string

	Enqueue(ctx context.Context, req EnqueueRequest) (EnqueueOutcome, error)
	Claim(ctx context.Context, req ClaimRequest) ([]ClaimedJob, error)
	Heartbeat(ctx context.Context, jobID, attemptID string, fencingToken int64, lease time.Duration, phase string, now time.Time) error
	Complete(ctx context.Context, jobID, attemptID string, fencingToken int64, result json.RawMessage, now time.Time) (Job, error)
	FailOrRetry(ctx context.Context, jobID, attemptID string, fencingToken int64, errCode, errMsg string, retryAt *time.Time, now time.Time) (Job, error)
	RescueExpiredLeases(ctx context.Context, now time.Time) ([]string, error)
	RetryDeadJob(ctx context.Context, jobID string, now time.Time) (Job, error)
	CancelJob(ctx context.Context, jobID string, now time.Time) (Job, error)
	GetJob(ctx context.Context, jobID string) (Job, error)
	ListJobs(ctx context.Context, filter JobFilter) ([]Job, error)
	QueueStats(ctx context.Context) ([]QueueStats, error)

	SubmitRun(ctx context.Context, req SubmitRunRequest, now time.Time) (Run, error)
	GetRun(ctx context.Context, runID string) (Run, error)
	ListRuns(ctx context.Context, limit int) ([]Run, error)
	PauseRun(ctx context.Context, runID string, now time.Time) (Run, error)
	ResumeRun(ctx context.Context, runID string, now time.Time) (Run, error)
	CancelRun(ctx context.Context, runID string, now time.Time) (Run, error)
	RerunFailed(ctx context.Context, sourceRunID, reason string, now time.Time) (Run, error)
	CloneRun(ctx context.Context, sourceRunID, reason string, now time.Time) (Run, error)

	UpsertSchedule(ctx context.Context, def ScheduleDef, initialNext *time.Time, now time.Time) (ScheduleState, error)
	ListSchedules(ctx context.Context) ([]ScheduleState, error)
	PauseSchedule(ctx context.Context, scheduleID string, now time.Time) (ScheduleState, error)
	ResumeSchedule(ctx context.Context, scheduleID string, now time.Time) (ScheduleState, error)
	ClaimScheduleRun(ctx context.Context, scheduleID string, trigger TriggerSource, instanceID string, nextRunAt *time.Time, now time.Time) (ScheduleRun, error)
	FinishScheduleRun(ctx context.Context, scheduleID, runID string, status ScheduleRunStatus, summary, errMsg string, now time.Time) (ScheduleRun, error)
	ListScheduleRuns(ctx context.Context, scheduleID string, limit int) ([]ScheduleRun, error)
}

// LeaderLock supports ScheduleModeLeader (compatible with PostgreSQL advisory lock / lease table).
type LeaderLock interface {
	TryAcquire(ctx context.Context, lockName, holderID string, ttl time.Duration) (bool, error)
	Renew(ctx context.Context, lockName, holderID string, ttl time.Duration) (bool, error)
	Release(ctx context.Context, lockName, holderID string) error
}
