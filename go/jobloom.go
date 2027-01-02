// Package jobloom provides the framework-independent v1 job and schedule API.
package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mudssky/jobloom/go/internal/timezone"
)

// JobHandler processes a snapshot, never a mutable backend record. Set
// job.Result to a JSON value on success. Return RetryAfter or Permanent to
// override normal retry behavior. Honor ctx cancellation on lease loss.
type JobHandler func(context.Context, *Job) error

// ScheduleHandler returns an optional private summary.
type ScheduleHandler func(context.Context) (summary string, err error)

// Option configures a Loom instance.
type Option func(*Loom)

// WithServiceName identifies this service to Ops clients.
func WithServiceName(name string) Option {
	return func(l *Loom) {
		if name != "" {
			l.serviceName = name
		}
	}
}

// WithBackend embeds an existing backend. Its lifetime belongs to the caller.
func WithBackend(b Backend) Option {
	return func(l *Loom) {
		if b != nil {
			l.backend = b
		}
	}
}

// WithMemory selects a fresh local store, also the default for New.
func WithMemory() Option { return func(l *Loom) { l.backend = NewMemoryBackend() } }

// WithWorkerMetadata attaches optional non-sensitive host JSON metadata to
// this Loom's worker registration. It is stored for host-side SDK reads and
// is never exposed by public Ops HTTP views.
func WithWorkerMetadata(meta json.RawMessage) Option {
	return func(l *Loom) {
		l.options.WorkerMetadata = bytes.Clone(meta)
	}
}

// Loom is the Go facade for queues, runs, schedules and the Ops API.
type Loom struct {
	serviceName string
	instanceID  string
	backend     Backend
	options     RuntimeOptions
	events      chan Observation
	monitor     atomic.Pointer[monitorState]
	queues      *queueRotation
	fills       cacheFills
	maintenance *maintenanceOptions

	mu         sync.RWMutex
	leadership LeadershipState
	running    *runGroup
	// Explicit-policy calls admitted before Start also occupy capacity.
	standaloneSlots   int
	jobHandlers       map[string]registeredJob
	scheduleHandlers  map[string]scheduleBinding
	dispatchNamespace string
	dispatchPolicy    DispatchPolicy
	dispatchLeader    bool
	configSubscribers map[string][]ConfigChangeHandler
	registerSchedule  sync.Mutex
}

// New constructs an instance. It starts no workers or network listeners.
func New(opts ...Option) *Loom {
	l := &Loom{serviceName: "default", instanceID: newID("inst"), leadership: LeadershipSingle, events: make(chan Observation, 256),
		jobHandlers: make(map[string]registeredJob), scheduleHandlers: make(map[string]scheduleBinding)}
	for _, opt := range opts {
		opt(l)
	}
	if l.backend == nil {
		l.backend = NewMemoryBackend()
	}
	if l.queues != nil && l.queues.strategy != "" && l.options.Queue != "" {
		l.queues.invalid = true
	}
	l.options = l.options.defaultsFor(l.backend)
	return l
}

// RuntimeOptions returns a snapshot of the resolved runtime options, including backend-aware defaults.
func (l *Loom) RuntimeOptions() RuntimeOptions {
	opts := l.options
	opts.WorkerMetadata = bytes.Clone(opts.WorkerMetadata)
	return opts
}

// Backend exposes the store for advanced use and direct operations.
func (l *Loom) Backend() Backend { return l.backend }

// Health reports public state without exposing backend connection details.
func (l *Loom) Health() HealthSnapshot {
	mode := l.backend.Mode()
	degraded := mode == BackendModeRedisMemoryFallback || l.backend.DegradedReason() != ""
	reason := ""
	if mode == BackendModeRedisMemoryFallback {
		reason = "local memory fallback"
	} else if degraded {
		reason = "backend degraded"
	}
	l.mu.RLock()
	leadership := l.leadership
	l.mu.RUnlock()
	return HealthSnapshot{ServiceName: l.serviceName, InstanceID: l.instanceID, BackendMode: mode,
		Degraded: degraded, DegradedReason: reason, Leadership: leadership,
		SpecVersion: "v1", Timestamp: instant(time.Now())}
}

// RegisterJob registers a unique handler. Duplicate registration returns ErrAlreadyExists.
func (l *Loom) RegisterJob(jobType string, fn JobHandler, opts ...JobOption) error {
	if !l.queues.valid() || !validName(jobType) || fn == nil {
		return ErrInvalidArgument
	}
	var cfg jobOptions
	for _, opt := range opts {
		if opt == nil {
			return ErrInvalidArgument
		}
		opt(&cfg)
	}
	retry, err := cfg.retry.normalized()
	if err != nil {
		return err
	}
	registered := registeredJob{handler: fn, retry: retry}
	if cfg.cache != nil {
		_, ordinary := l.backend.(CacheStore)
		_, routed := l.backend.(JobCacheProvider)
		if !ordinary && !routed || cfg.cache.TTL < time.Millisecond || cfg.cache.TTL > 2147483647*time.Second {
			return ErrInvalidArgument
		}
		registered.cacheTTL = cfg.cache.TTL.Truncate(time.Millisecond)
		registered.coalesce = cfg.coalesce
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.jobHandlers[jobType]; exists {
		return ErrAlreadyExists
	}
	if cfg.rate != nil {
		registered.gate, err = l.sharedGate(*cfg.rate)
		if err != nil {
			return err
		}
	}
	l.jobHandlers[jobType] = registered
	return nil
}

// RegisterSchedule publishes a definition and binds its local callback.
// It requires DueScheduleStore. A failed registration never replaces a working handler.
func (l *Loom) RegisterSchedule(ctx context.Context, def ScheduleDef, fn ScheduleHandler) (ScheduleState, error) {
	return l.bindSchedule(ctx, def, fn, nil)
}

// RegisterScheduleAtRevision binds a callback only at the specified revision.
// After retirement, every writer must present the live or tombstone revision.
func (l *Loom) RegisterScheduleAtRevision(ctx context.Context, def ScheduleDef, fn ScheduleHandler, expectedRevision int64) (ScheduleState, error) {
	return l.bindSchedule(ctx, def, fn, &expectedRevision)
}

func (l *Loom) bindSchedule(ctx context.Context, def ScheduleDef, fn ScheduleHandler, expected *int64) (ScheduleState, error) {
	def, err := def.Normalize()
	if err != nil || fn == nil {
		return ScheduleState{}, ErrInvalidArgument
	}
	if _, ok := l.backend.(DueScheduleStore); !ok {
		return ScheduleState{}, fmt.Errorf("register schedule %q: backend must implement DueScheduleStore: %w", def.ID, ErrBackendUnavailable)
	}
	l.registerSchedule.Lock()
	defer l.registerSchedule.Unlock()
	now, err := l.backend.Now(ctx)
	if err != nil {
		return ScheduleState{}, err
	}
	next, err := def.NextAfter(now, now)
	if err != nil {
		return ScheduleState{}, err
	}
	var s ScheduleState
	if expected != nil {
		store, ok := l.backend.(DispatchStore)
		if !ok {
			return ScheduleState{}, ErrBackendUnavailable
		}
		s, err = store.UpsertScheduleAtRevision(ctx, def, &next, *expected)
		if err != nil {
			return ScheduleState{}, l.describeScheduleError(ctx, "register", def.ID, *expected, err)
		}
	} else {
		s, err = l.backend.UpsertSchedule(ctx, def, &next)
	}
	if err != nil {
		return ScheduleState{}, err
	}
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	if s.ScheduleDef != def || s.Deleted || s.Kind == ScheduleEnqueue {
		return ScheduleState{}, ErrOutcomeUnknown
	}
	l.mu.Lock()
	old := l.scheduleHandlers[def.ID]
	l.scheduleHandlers[def.ID] = scheduleBinding{handler: fn, revision: s.Revision, mode: s.Mode}
	if old.mode == ScheduleModeLeader && s.Mode != ScheduleModeLeader {
		l.leaderBindingRemoved()
	}
	l.mu.Unlock()
	return s, nil
}

// EnqueueOption specifies a per-submission override.
type EnqueueOption func(*EnqueueRequest)

// WithQueue selects a named queue instead of "default".
func WithQueue(q string) EnqueueOption { return func(r *EnqueueRequest) { r.Queue = q } }

// WithDedupKey reuses an active job with this key on the same queue.
func WithDedupKey(key string) EnqueueOption { return func(r *EnqueueRequest) { r.DedupKey = key } }

// WithConcurrencyKey binds the job to a shared cross-worker resource limit key.
func WithConcurrencyKey(key string) EnqueueOption {
	return func(r *EnqueueRequest) { r.ConcurrencyKey = key }
}

// WithSubmissionID attaches a retained request receipt.
func WithSubmissionID(id string) EnqueueOption {
	return func(r *EnqueueRequest) { r.SubmissionID = id }
}

// WithTraceParent passes through the host's W3C traceparent.
func WithTraceParent(parent string) EnqueueOption {
	return func(r *EnqueueRequest) { r.TraceParent = parent }
}

// WithCacheKey specifies a versioned result-cache key.
func WithCacheKey(key string) EnqueueOption { return func(r *EnqueueRequest) { r.CacheKey = key } }

// WithDisposable allows a new unsent job on an explicitly configured local fallback.
func WithDisposable() EnqueueOption { return func(r *EnqueueRequest) { r.Disposable = true } }

// WithPriority selects the job's signed priority.
func WithPriority(p Priority) EnqueueOption { return func(r *EnqueueRequest) { r.Priority = p } }

// WithMaxAttempts overrides the retry budget, including the initial claim.
func WithMaxAttempts(n int) EnqueueOption { return func(r *EnqueueRequest) { r.MaxAttempts = n } }

// WithRunAt defers eligibility until at least the provided instant.
func WithRunAt(t time.Time) EnqueueOption { return func(r *EnqueueRequest) { r.RunAt = t } }

// WithExecutionTimeout caps each Attempt, starting when storage assigns it.
func WithExecutionTimeout(d time.Duration) EnqueueOption {
	return func(r *EnqueueRequest) { r.ExecutionTimeout = &d }
}

// WithExpiresAt bars new starts at or after t without revoking a running Attempt.
func WithExpiresAt(t time.Time) EnqueueOption {
	return func(r *EnqueueRequest) { r.ExpiresAt = &t }
}

func (l *Loom) budget(typ string, override int) int {
	if override != 0 {
		return override
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if r, ok := l.jobHandlers[typ]; ok {
		return r.retry.MaxAttempts
	}
	return DefaultRetryPolicy().MaxAttempts
}

// Enqueue marshals a payload and submits an independent job.
func (l *Loom) Enqueue(ctx context.Context, jobType string, payload any, opts ...EnqueueOption) (EnqueueOutcome, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return EnqueueOutcome{}, ErrInvalidArgument
	}
	req := EnqueueRequest{JobType: jobType, Payload: raw}
	for _, opt := range opts {
		opt(&req)
	}
	req.MaxAttempts = l.budget(req.JobType, req.MaxAttempts)
	req, err = req.Normalize()
	if err != nil {
		return EnqueueOutcome{}, err
	}
	return l.backend.Enqueue(ctx, req)
}

// SubmitRun atomically creates a nonempty batch.
func (l *Loom) SubmitRun(ctx context.Context, req SubmitRunRequest) (Run, error) {
	req.MaxAttempts = l.budget(req.TaskType, req.MaxAttempts)
	if req.OnFinish != nil {
		store, ok := l.backend.(RunFinishStore)
		if !ok {
			return Run{}, ErrBackendUnavailable
		}
		prepared, err := req.Normalize()
		if err != nil {
			return Run{}, err
		}
		if err = l.authorizeDispatch(ctx, DispatchAuthorization{Action: DispatchRunFinish, RunType: prepared.TaskType, RunQueue: prepared.Queue,
			Target: prepared.OnFinish.Target, When: prepared.OnFinish.When}); err != nil {
			return Run{}, err
		}
		return store.SubmitRunWithFinish(ctx, prepared)
	}
	return l.backend.SubmitRun(ctx, req)
}

// RerunFailed creates a child Run containing only dead inputs.
func (l *Loom) RerunFailed(ctx context.Context, sourceRunID, reason string) (Run, error) {
	return l.backend.RerunFailed(ctx, sourceRunID, reason)
}

// EnqueueBatch atomically submits independent jobs, rejecting all duplicate
// active keys and receipts. It never emulates a transaction with single writes.
func (l *Loom) EnqueueBatch(ctx context.Context, items []EnqueueRequest) ([]Job, error) {
	store, ok := l.backend.(BatchEnqueuer)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	prepared := make([]EnqueueRequest, len(items))
	for i, item := range items {
		item.MaxAttempts = l.budget(item.JobType, item.MaxAttempts)
		prepared[i] = item
	}
	return store.EnqueueBatch(ctx, prepared)
}

// ListWorkers returns registered workers matching filter, ordered by worker_id ASC.
// Expired online or draining workers are projected as offline.
func (l *Loom) ListWorkers(ctx context.Context, filter WorkerFilter) ([]Worker, error) {
	store, ok := l.backend.(WorkerReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.ListWorkers(ctx, filter)
}

// SetResourceLimit creates or updates a shared cross-worker concurrency_key limit.
func (l *Loom) SetResourceLimit(ctx context.Context, limit ResourceLimit) (ResourceLimit, error) {
	store, ok := l.backend.(ResourceLimitStore)
	if !ok {
		return ResourceLimit{}, ErrBackendUnavailable
	}
	return store.SetResourceLimit(ctx, limit)
}

// DeleteResourceLimit removes a shared concurrency_key limit.
func (l *Loom) DeleteResourceLimit(ctx context.Context, resourceKey string) (bool, error) {
	store, ok := l.backend.(ResourceLimitStore)
	if !ok {
		return false, ErrBackendUnavailable
	}
	return store.DeleteResourceLimit(ctx, resourceKey)
}

// GetResourceLimit looks up a shared concurrency_key limit; returns nil if absent.
func (l *Loom) GetResourceLimit(ctx context.Context, resourceKey string) (*ResourceLimit, error) {
	store, ok := l.backend.(ResourceLimitStore)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.GetResourceLimit(ctx, resourceKey)
}

// ListResourceLimits lists all configured shared concurrency_key limits by key ASC.
func (l *Loom) ListResourceLimits(ctx context.Context) ([]ResourceLimit, error) {
	store, ok := l.backend.(ResourceLimitStore)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.ListResourceLimits(ctx)
}
