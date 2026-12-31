package jobloom

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

type JobHandler func(ctx context.Context, job *Job) error
type ScheduleHandler func(ctx context.Context) (summary string, err error)

type Option func(*Loom)

func WithServiceName(name string) Option {
	return func(l *Loom) {
		if name != "" {
			l.serviceName = name
		}
	}
}

func WithBackend(b Backend) Option {
	return func(l *Loom) {
		if b != nil {
			l.backend = b
		}
	}
}

func WithMemory() Option {
	return WithBackend(NewMemoryBackend())
}

// Loom is the primary Go facade unifying queue, batch runs, schedules, and Ops HTTP API.
type Loom struct {
	serviceName      string
	instanceID       string
	backend          Backend
	leaseDuration    time.Duration
	mu               sync.RWMutex
	jobHandlers      map[string]JobHandler
	scheduleHandlers map[string]ScheduleHandler
}

func New(opts ...Option) *Loom {
	l := &Loom{
		serviceName:      "default",
		instanceID:       newID("inst"),
		backend:          NewMemoryBackend(),
		leaseDuration:    30 * time.Second,
		jobHandlers:      make(map[string]JobHandler),
		scheduleHandlers: make(map[string]ScheduleHandler),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

func (l *Loom) Backend() Backend {
	return l.backend
}

func (l *Loom) Health() HealthSnapshot {
	reason := l.backend.DegradedReason()
	return HealthSnapshot{
		ServiceName:    l.serviceName,
		InstanceID:     l.instanceID,
		BackendMode:    l.backend.Mode(),
		Degraded:       reason != "",
		DegradedReason: reason,
		Leadership:     LeadershipSingle,
		SpecVersion:    "v1",
		Timestamp:      time.Now().UTC(),
	}
}

func (l *Loom) RegisterJob(jobType string, fn JobHandler) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.jobHandlers[jobType] = fn
}

func (l *Loom) RegisterSchedule(ctx context.Context, def ScheduleDef, fn ScheduleHandler) (ScheduleState, error) {
	l.mu.Lock()
	l.scheduleHandlers[def.ID] = fn
	l.mu.Unlock()

	now := time.Now().UTC()
	var next *time.Time
	if def.IntervalSeconds > 0 {
		t := now.Add(time.Duration(def.IntervalSeconds) * time.Second)
		next = &t
	}
	return l.backend.UpsertSchedule(ctx, def, next, now)
}

type EnqueueOption func(*EnqueueRequest)

func WithQueue(q string) EnqueueOption       { return func(r *EnqueueRequest) { r.Queue = q } }
func WithDedupKey(k string) EnqueueOption    { return func(r *EnqueueRequest) { r.DedupKey = k } }
func WithPriority(p Priority) EnqueueOption  { return func(r *EnqueueRequest) { r.Priority = p } }
func WithMaxAttempts(n int) EnqueueOption    { return func(r *EnqueueRequest) { r.MaxAttempts = n } }
func WithRunAt(t time.Time) EnqueueOption    { return func(r *EnqueueRequest) { r.RunAt = t } }

func (l *Loom) Enqueue(ctx context.Context, jobType string, payload any, opts ...EnqueueOption) (EnqueueOutcome, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return EnqueueOutcome{}, err
	}
	req := EnqueueRequest{
		Queue:       "default",
		JobType:     jobType,
		Payload:     raw,
		Priority:    PriorityNormal,
		MaxAttempts: 3,
	}
	for _, opt := range opts {
		opt(&req)
	}
	return l.backend.Enqueue(ctx, req)
}

// RunOnce claims and executes up to limit jobs on queue (deterministic worker step).
func (l *Loom) RunOnce(ctx context.Context, queue string, limit int) (int, error) {
	claimed, err := l.backend.Claim(ctx, ClaimRequest{
		Queue:         queue,
		WorkerID:      l.instanceID,
		Limit:         limit,
		LeaseDuration: l.leaseDuration,
		Now:           time.Now().UTC(),
	})
	if err != nil {
		return 0, err
	}
	for _, c := range claimed {
		l.mu.RLock()
		fn := l.jobHandlers[c.Job.JobType]
		l.mu.RUnlock()

		now := time.Now().UTC()
		if fn == nil {
			_, _ = l.backend.FailOrRetry(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "registry_not_configured", "no handler registered", nil, now)
			continue
		}
		jobCopy := c.Job
		if err := fn(ctx, &jobCopy); err != nil {
			retryAt := time.Now().UTC().Add(time.Second)
			_, _ = l.backend.FailOrRetry(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "handler_error", err.Error(), &retryAt, time.Now().UTC())
			continue
		}
		_, _ = l.backend.Complete(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil, time.Now().UTC())
	}
	return len(claimed), nil
}

// TriggerScheduleNow executes a registered schedule immediately with re-entrancy protection.
func (l *Loom) TriggerScheduleNow(ctx context.Context, scheduleID string) (ScheduleRun, error) {
	l.mu.RLock()
	fn := l.scheduleHandlers[scheduleID]
	l.mu.RUnlock()
	if fn == nil {
		return ScheduleRun{}, ErrRegistryNotConfigured
	}
	run, err := l.backend.ClaimScheduleRun(ctx, scheduleID, TriggerManual, l.instanceID, nil, time.Now().UTC())
	if err != nil {
		return ScheduleRun{}, err
	}
	summary, runErr := fn(ctx)
	if runErr != nil {
		return l.backend.FinishScheduleRun(ctx, scheduleID, run.ID, ScheduleRunFailed, "", runErr.Error(), time.Now().UTC())
	}
	return l.backend.FinishScheduleRun(ctx, scheduleID, run.ID, ScheduleRunCompleted, summary, "", time.Now().UTC())
}
