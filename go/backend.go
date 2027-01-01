package jobloom

import (
	"context"
	"encoding/json"
	"time"
)

// EnqueueRequest describes a standalone job. SubmissionID is a retained request
// receipt; DedupKey only protects active work. Only an explicitly Disposable
// admission may be considered for opt-in Redis fallback before any send.
type EnqueueRequest struct {
	Queue          string
	JobType        string
	Payload        json.RawMessage
	ItemKey        string
	DedupKey       string
	ConcurrencyKey string
	SubmissionID   string
	TraceParent    string
	CacheKey       string
	Disposable     bool
	Priority       Priority
	MaxAttempts    int
	RunAt          time.Time
	// ExecutionTimeout is per Attempt; ExpiresAt bars new starts only.
	ExecutionTimeout *time.Duration
	ExpiresAt        *time.Time
}

// EnqueueOutcome describes a fresh admission or reuse of an existing job.
type EnqueueOutcome struct {
	Job            Job  `json:"job"`
	Deduplicated   bool `json:"deduplicated"`
	PriorityBumped bool `json:"priority_bumped"`
}

// ClaimRequest reserves up to Limit jobs. A nil AcceptedJobTypes explicitly
// allows any type at the low-level API; an empty non-nil slice accepts none.
type ClaimRequest struct {
	Queue            string
	WorkerID         string
	Limit            int
	LeaseDuration    time.Duration
	AcceptedJobTypes []string
}

// ClaimedJob holds the original identity for all fenced worker writes.
type ClaimedJob struct {
	Job     Job
	Attempt Attempt
}

// PageCursor is an exclusive (millisecond timestamp, bytewise ID) boundary.
type PageCursor struct {
	Time time.Time
	ID   string
}

// Page selects a descending slice of rows, not a numeric offset.
type Page struct {
	Limit  int
	Before *PageCursor
}

// JobFilter combines exact predicates before applying the page boundary.
type JobFilter struct {
	Queue   string
	JobType string
	Status  JobStatus
	RunID   string
	Page
}

// RunFilter selects a page of batches by lifecycle status.
type RunFilter struct {
	Status RunStatus
	Page
}

// SubmitRunItem is one independent input in an atomic batch.
type SubmitRunItem struct {
	ItemKey          string
	DedupKey         string
	ConcurrencyKey   string
	Payload          json.RawMessage
	Priority         Priority
	TraceParent      string
	CacheKey         string
	ExecutionTimeout *time.Duration
	ExpiresAt        *time.Time
}

// SubmitRunRequest describes a nonempty batch with a single queue and type.
type SubmitRunRequest struct {
	OnFinish       *RunFinishPolicy
	TaskType       string
	Queue          string
	RunConcurrency int
	MaxAttempts    int
	Items          []SubmitRunItem
	Metadata       json.RawMessage
}

// ScheduleClaim consumes an observed tick, or admits a manual/event execution.
// Only automatic dispatch may advance the cursor. Both observed values and
// the leader proof (where applicable) are checked inside the same operation.
type ScheduleClaim struct {
	ScheduleID       string
	TriggerSource    TriggerSource
	InstanceID       string
	LeaseDuration    time.Duration
	ExpectedRevision int64
	ScheduledFor     *time.Time
	NextRunAt        *time.Time
	Leader           *LeaderGuard
}

// ScheduleOwner fences the execution separately from its parent definition.
type ScheduleOwner struct {
	ScheduleID string
	RunID      string
	InstanceID string
}

// Owner returns the exact execution tuple to retain for heartbeat and finish.
func (r ScheduleRun) Owner() ScheduleOwner {
	return ScheduleOwner{ScheduleID: r.ScheduleID, RunID: r.ID, InstanceID: r.InstanceID}
}

// BackendInfo exposes the store's mode and authoritative clock. The clock
// helps plan ticks; it does not authorize a write or replace an in-lock check.
type BackendInfo interface {
	Mode() BackendMode
	DegradedReason() string
	Now(context.Context) (time.Time, error)
}

// OpsReader is sufficient to inspect a store without a handler registry.
type OpsReader interface {
	GetJob(ctx context.Context, jobID string) (Job, error)
	ListJobs(ctx context.Context, filter JobFilter) ([]Job, error)
	ListAttempts(ctx context.Context, jobID string, page Page) ([]Attempt, error)
	QueueStats(ctx context.Context) ([]QueueStats, error)
	GetRun(ctx context.Context, runID string) (Run, error)
	ListRuns(ctx context.Context, filter RunFilter) ([]Run, error)
	GetSchedule(ctx context.Context, scheduleID string) (ScheduleState, error)
	ListSchedules(ctx context.Context) ([]ScheduleState, error)
	ListScheduleRuns(ctx context.Context, scheduleID string, page Page) ([]ScheduleRun, error)
}

// QueueStore transitions a job, attempt, dedup key and any Run slot atomically.
type QueueStore interface {
	Enqueue(ctx context.Context, req EnqueueRequest) (EnqueueOutcome, error)
	Claim(ctx context.Context, req ClaimRequest) ([]ClaimedJob, error)
	Heartbeat(ctx context.Context, jobID, attemptID string, fencingToken int64, lease time.Duration, phase string) error
	Complete(ctx context.Context, jobID, attemptID string, fencingToken int64, result json.RawMessage) (Job, error)
	FailOrRetry(ctx context.Context, jobID, attemptID string, fencingToken int64, errCode, errMsg string, retryAt *time.Time) (Job, error)
	RescueExpiredLeases(ctx context.Context) ([]string, error)
	RetryDeadJob(ctx context.Context, jobID string) (Job, error)
	CancelJob(ctx context.Context, jobID string) (Job, error)
}

// RunStore owns atomic batch admission, controls and child creation.
type RunStore interface {
	SubmitRun(ctx context.Context, req SubmitRunRequest) (Run, error)
	PauseRun(ctx context.Context, runID string) (Run, error)
	ResumeRun(ctx context.Context, runID string) (Run, error)
	CancelRun(ctx context.Context, runID string) (Run, error)
	RerunFailed(ctx context.Context, sourceRunID, reason string) (Run, error)
	CloneRun(ctx context.Context, sourceRunID, reason string) (Run, error)
}

// ScheduleStore admits, renews and finalizes leased schedule executions.
type ScheduleStore interface {
	UpsertSchedule(ctx context.Context, def ScheduleDef, initialNext *time.Time) (ScheduleState, error)
	PauseSchedule(ctx context.Context, scheduleID string) (ScheduleState, error)
	ResumeSchedule(ctx context.Context, scheduleID string) (ScheduleState, error)
	ClaimScheduleRun(ctx context.Context, req ScheduleClaim) (ScheduleRun, error)
	HeartbeatScheduleRun(ctx context.Context, owner ScheduleOwner, lease time.Duration) error
	FinishScheduleRun(ctx context.Context, owner ScheduleOwner, status ScheduleRunStatus, summary, errMsg string) (ScheduleRun, error)
	RescueScheduleLeases(ctx context.Context) ([]string, error)
}

// Backend combines the required v1 capabilities. Optional features must not
// be emulated by splitting a single atomic operation across stores.
type Backend interface {
	BackendInfo
	OpsReader
	QueueStore
	RunStore
	ScheduleStore
}

// BatchEnqueuer admits standalone jobs in one atomic operation. It rejects
// duplicate active keys or receipts rather than reusing work.
type BatchEnqueuer interface {
	EnqueueBatch(ctx context.Context, items []EnqueueRequest) ([]Job, error)
}

// CacheStore provides optional versioned result caching; nil means a miss.
type CacheStore interface {
	CacheGet(ctx context.Context, key string) (json.RawMessage, error)
	CacheSet(ctx context.Context, key string, value json.RawMessage, expiresAt *time.Time) error
}

// LeaderGuard proves an acquisition, not simply a holder name. Each new
// acquisition receives a higher generation. LostSignal is process-local.
type LeaderGuard struct {
	LockName   string          `json:"lock_name"`
	HolderID   string          `json:"holder_id"`
	Generation int64           `json:"generation,string"`
	ExpiresAt  time.Time       `json:"expires_at"`
	LostSignal <-chan struct{} `json:"-"`
}

// Lost signals detected loss of this acquisition. It is a cancellation hint;
// the authority must still check the generation at dispatch.
func (g LeaderGuard) Lost() <-chan struct{} { return g.LostSignal }

// LeaderLock returns nil guards on contention/loss, never on success.
type LeaderLock interface {
	TryAcquire(ctx context.Context, lockName, holderID string, ttl time.Duration) (*LeaderGuard, error)
	Renew(ctx context.Context, guard LeaderGuard, ttl time.Duration) (*LeaderGuard, error)
	Release(ctx context.Context, guard LeaderGuard) (bool, error)
}

// JobClock keeps retry deadlines anchored to the original admission
// authority, including local jobs draining after Redis has recovered.
type JobClock interface {
	JobNow(ctx context.Context, jobID string) (time.Time, error)
}

// JobCacheProvider pins cache access by origin. Returning nil opts out of
// shared cache reads and writes for this job (for example, local fallback).
type JobCacheProvider interface {
	JobCache(jobID string) CacheStore
}

// WakeupSource is an optional lossy notification hint, not a work queue.
// Workers also poll on a bounded interval even when notifications stop.
type WakeupSource interface {
	Wakeups() <-chan struct{}
}

// ScheduleAuthority distinguishes reachability of the original scheduling
// authority from degraded health while disconnected local jobs drain. A true
// signal never substitutes for an atomic ownership check at the authority.
type ScheduleAuthority interface {
	ScheduleAvailable() bool
}

// WorkerRegistration supplies presence and capability fields for registering
// or refreshing a worker instance.
type WorkerRegistration struct {
	WorkerID    string
	ServiceName string
	Queues      []string
	JobTypes    []string
	Concurrency int
	Metadata    json.RawMessage
	Status      WorkerStatus
	TTL         time.Duration
}

// WorkerFilter applies exact conjunctive predicates when listing workers.
type WorkerFilter struct {
	Status  WorkerStatus
	Queue   string
	JobType string
}

// WorkerReader inspects registered workers without modifying them.
type WorkerReader interface {
	ListWorkers(ctx context.Context, filter WorkerFilter) ([]Worker, error)
}

// WorkerStore manages worker presence and discovery records (revision 0002).
type WorkerStore interface {
	WorkerReader
	UpsertWorker(ctx context.Context, reg WorkerRegistration) (Worker, error)
	HeartbeatWorker(ctx context.Context, reg WorkerRegistration) (Worker, error)
	DeregisterWorker(ctx context.Context, workerID string) (bool, error)
}

// ResourceLimitStore manages durable cross-worker concurrency_key quotas (revision 0002).
type ResourceLimitStore interface {
	SetResourceLimit(ctx context.Context, limit ResourceLimit) (ResourceLimit, error)
	DeleteResourceLimit(ctx context.Context, resourceKey string) (bool, error)
	GetResourceLimit(ctx context.Context, resourceKey string) (*ResourceLimit, error)
	ListResourceLimits(ctx context.Context) ([]ResourceLimit, error)
}

// ConfigReader inspects dynamic configuration entries and schemas without modifying them (revision 0003).
type ConfigReader interface {
	GetConfig(ctx context.Context, scopeType ConfigScopeType, scopeID, namespace string) (*ConfigEntry, error)
	ListConfigs(ctx context.Context, filter ConfigFilter) ([]ConfigEntry, error)
	GetConfigSchema(ctx context.Context, namespace string) (*ConfigSchema, error)
	ListConfigSchemas(ctx context.Context) ([]ConfigSchema, error)
}

// ConfigStore manages layered dynamic configuration entries and schemas (revision 0003).
type ConfigStore interface {
	ConfigReader
	UpsertConfig(ctx context.Context, req UpsertConfigRequest) (ConfigEntry, error)
	DeleteConfig(ctx context.Context, scopeType ConfigScopeType, scopeID, namespace string) (bool, error)
	UpsertConfigSchema(ctx context.Context, namespace string, schema json.RawMessage, description string) (ConfigSchema, error)
}
