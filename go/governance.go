package jobloom

import (
	"context"
	"slices"
	"time"
	"unicode/utf8"
)

// QueuePauseState reports exactly the requested scope, not overall eligibility.
type QueuePauseState struct {
	Queue   string `json:"queue"`
	JobType string `json:"job_type,omitempty"`
	Paused  bool   `json:"paused"`
}

// QueuePause identifies an active pause. An empty JobType covers the queue.
type QueuePause struct {
	ID       string
	Queue    string
	JobType  string
	PausedAt time.Time
}

// QueuePauseFilter selects active pauses, newest first.
type QueuePauseFilter struct {
	Queue string
	Page
}

// Normalize validates the queue and applies the default page size.
func (f QueuePauseFilter) Normalize() (QueuePauseFilter, error) {
	if f.Queue != "" && !validName(f.Queue) {
		return QueuePauseFilter{}, ErrInvalidArgument
	}
	var err error
	f.Page, err = f.Page.Normalize()
	return f, err
}

// DeadJob describes one standalone death. LastErrorCode is private unless reviewed.
type DeadJob struct {
	ID, Queue, JobType, LastErrorCode string
	FinishedAt                        time.Time
	FencingToken                      int64
}

// DeadJobFilter selects standalone deaths in [FinishedFrom, FinishedBefore).
type DeadJobFilter struct {
	Queue, JobType, ErrorCode    string
	FinishedFrom, FinishedBefore *time.Time
	Page
}

// Normalize validates exact filters. A reader may fetch one extra row for pagination.
func (f DeadJobFilter) Normalize() (DeadJobFilter, error) {
	p, err := f.Page.Normalize()
	if err != nil || p.Limit > 101 || f.Queue != "" && !validName(f.Queue) ||
		f.JobType != "" && !validName(f.JobType) ||
		f.ErrorCode != "" && !errorCodePattern.MatchString(f.ErrorCode) ||
		f.FinishedFrom != nil && !exactInstant(*f.FinishedFrom) ||
		f.FinishedBefore != nil && !exactInstant(*f.FinishedBefore) ||
		f.FinishedFrom != nil && f.FinishedBefore != nil && !f.FinishedFrom.Before(*f.FinishedBefore) {
		return DeadJobFilter{}, ErrInvalidArgument
	}
	f.Page = p
	return f, nil
}

// ReplayTarget binds a confirmation to one observed death, not just a Job ID.
type ReplayTarget struct {
	ID           string `json:"id"`
	FencingToken int64  `json:"fencing_token,string"`
}

// ReplayRequest is a reviewed selection. Zero MaxPerSecond selects ten.
type ReplayRequest struct {
	Targets      []ReplayTarget `json:"targets"`
	MaxPerSecond int            `json:"max_per_second,omitempty"`
}

// ReplayResult records a single transition. Nil Err means requeued, not executed.
type ReplayResult struct {
	ID  string
	Err error
}

// Apply validates and snapshots the entire selection before starting any writes.
// Adapters must check each target atomically. Sleep outside transactions and
// anchor each wait to the last actual start, never to a catch-up schedule.
func (r ReplayRequest) Apply(ctx context.Context, retry func(context.Context, ReplayTarget) error) ([]ReplayResult, error) {
	if len(r.Targets) < 1 || len(r.Targets) > 100 || r.MaxPerSecond < 0 || r.MaxPerSecond > 100 || retry == nil {
		return nil, ErrInvalidArgument
	}
	selection := slices.Clone(r.Targets)
	seen := make(map[string]bool, len(selection))
	for _, t := range selection {
		if !validID(t.ID) || utf8.RuneCountInString(t.ID) > 255 || seen[t.ID] || t.FencingToken < 0 {
			return nil, ErrInvalidArgument
		}
		seen[t.ID] = true
	}
	if r.MaxPerSecond == 0 {
		r.MaxPerSecond = 10
	}
	gap := time.Duration((1000+r.MaxPerSecond-1)/r.MaxPerSecond) * time.Millisecond
	out := make([]ReplayResult, 0, len(selection))
	var next time.Time
	for _, t := range selection {
		if d := time.Until(next); d > 0 {
			select {
			case <-ctx.Done():
				return out, ctx.Err()
			case <-time.After(d):
			}
		}
		if err := ctx.Err(); err != nil {
			return out, err
		}
		next = time.Now().Add(gap)
		out = append(out, ReplayResult{ID: t.ID, Err: retry(ctx, t)})
	}
	return out, nil
}

// GovernanceReader supplies projections independently of a controller or registry.
type GovernanceReader interface {
	ListQueuePauses(context.Context, QueuePauseFilter) ([]QueuePause, error)
	PreviewDeadJobs(context.Context, DeadJobFilter) ([]DeadJob, error)
}

// QueueController controls future claims only, never active attempts.
type QueueController interface {
	PauseQueue(ctx context.Context, queue string) (QueuePauseState, error)
	ResumeQueue(ctx context.Context, queue string) (QueuePauseState, error)
	PauseJobType(ctx context.Context, queue, jobType string) (QueuePauseState, error)
	ResumeJobType(ctx context.Context, queue, jobType string) (QueuePauseState, error)
}

// JobExpirer settles waiting Jobs without deleting history. Zero selects 16.
type JobExpirer interface {
	ExpireJobs(ctx context.Context, limit int) (int, error)
}

// DeadJobReplayer conditionally retries standalone deaths in input order.
type DeadJobReplayer interface {
	ReplayDeadJobs(context.Context, ReplayRequest) ([]ReplayResult, error)
}

// DedupStore guards cancellation against both a new owner and a new claim.
type DedupStore interface {
	GetJobByDedupKey(ctx context.Context, queue, key string) (*Job, error)
	CancelByDedupKey(ctx context.Context, queue, key, id string, token int64) (Job, error)
}

// ResourceCooldown extends a configured resource's independent start gate.
type ResourceCooldown interface {
	CooldownResource(ctx context.Context, key string, delay time.Duration) (time.Time, error)
}

// Non-governed disposable Redis handles must not issue automatic shared writes.
func (l *Loom) governanceEnabled() bool {
	mode, ok := l.backend.(interface{ GovernanceEnabled() bool })
	return !ok || mode.GovernanceEnabled()
}

// GovernanceStore groups the optional M8 capabilities of the built-in adapters.
type GovernanceStore interface {
	GovernanceReader
	QueueController
	JobExpirer
	DeadJobReplayer
	DedupStore
	ResourceCooldown
}

// ValidGovernanceDelay checks the exact 1 ms to 24 h timeout/cooldown range.
func ValidGovernanceDelay(d time.Duration) bool {
	return d >= time.Millisecond && d <= 24*time.Hour && d%time.Millisecond == 0
}

func exactInstant(t time.Time) bool { return ValidInstant(t) && t.Equal(instant(t)) }

// ValidAdmissionTime checks authority-relative bounds after resolving a receipt.
func (r EnqueueRequest) ValidAdmissionTime(now time.Time) bool {
	return r.ExpiresAt == nil || r.ExpiresAt.After(now) && r.ExpiresAt.After(r.RunAt)
}

// Expired reports whether another start is prohibited. Running owners keep their lease.
func (j Job) Expired(now time.Time) bool { return j.ExpiresAt != nil && !j.ExpiresAt.After(now) }

// ExecutionDeadline computes the immutable cutoff of a new Attempt.
func (j Job) ExecutionDeadline(now time.Time) (*time.Time, error) {
	if j.ExecutionTimeout == nil {
		return nil, nil
	}
	t := now.Add(*j.ExecutionTimeout)
	if !ValidInstant(t) {
		return nil, ErrInvalidArgument
	}
	return &t, nil
}

// Blocked reports whether capacity or either independent start gate is closed.
func (l ResourceLimit) Blocked(now time.Time, running int) bool {
	return l.MaxConcurrency != nil && running >= *l.MaxConcurrency ||
		l.MinInterval != nil && *l.MinInterval > 0 && l.NextAllowedAt != nil && l.NextAllowedAt.After(now) ||
		l.CooldownUntil != nil && l.CooldownUntil.After(now)
}

// NormalizeExpiryLimit validates the inspection budget of one expiry pass.
func NormalizeExpiryLimit(limit int) (int, error) {
	if limit == 0 {
		return 16, nil
	}
	if limit < 1 || limit > 64 {
		return 0, ErrInvalidArgument
	}
	return limit, nil
}

// PauseQueue prevents new starts on queue.
func (l *Loom) PauseQueue(ctx context.Context, queue string) (QueuePauseState, error) {
	store, ok := l.backend.(QueueController)
	if !ok {
		return QueuePauseState{}, ErrBackendUnavailable
	}
	return store.PauseQueue(ctx, queue)
}

// ResumeQueue removes only the queue-wide restriction.
func (l *Loom) ResumeQueue(ctx context.Context, queue string) (QueuePauseState, error) {
	store, ok := l.backend.(QueueController)
	if !ok {
		return QueuePauseState{}, ErrBackendUnavailable
	}
	return store.ResumeQueue(ctx, queue)
}

// PauseJobType prevents new starts of one type within queue.
func (l *Loom) PauseJobType(ctx context.Context, queue, jobType string) (QueuePauseState, error) {
	store, ok := l.backend.(QueueController)
	if !ok {
		return QueuePauseState{}, ErrBackendUnavailable
	}
	return store.PauseJobType(ctx, queue, jobType)
}

// ResumeJobType removes only this queue-local type pause.
func (l *Loom) ResumeJobType(ctx context.Context, queue, jobType string) (QueuePauseState, error) {
	store, ok := l.backend.(QueueController)
	if !ok {
		return QueuePauseState{}, ErrBackendUnavailable
	}
	return store.ResumeJobType(ctx, queue, jobType)
}

// ListQueuePauses lists active scopes, including empty queues.
func (l *Loom) ListQueuePauses(ctx context.Context, filter QueuePauseFilter) ([]QueuePause, error) {
	store, ok := l.backend.(GovernanceReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.ListQueuePauses(ctx, filter)
}

// PreviewDeadJobs lists standalone dead Jobs without reserving them.
func (l *Loom) PreviewDeadJobs(ctx context.Context, filter DeadJobFilter) ([]DeadJob, error) {
	store, ok := l.backend.(GovernanceReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.PreviewDeadJobs(ctx, filter)
}

// ReplayDeadJobs paces guarded retries of a confirmed selection.
func (l *Loom) ReplayDeadJobs(ctx context.Context, req ReplayRequest) ([]ReplayResult, error) {
	store, ok := l.backend.(DeadJobReplayer)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.ReplayDeadJobs(ctx, req)
}

// CooldownResource atomically extends a shared start gate.
func (l *Loom) CooldownResource(ctx context.Context, key string, delay time.Duration) (time.Time, error) {
	store, ok := l.backend.(ResourceCooldown)
	if !ok {
		return time.Time{}, ErrBackendUnavailable
	}
	return store.CooldownResource(ctx, key, delay)
}

// GetJobByDedupKey returns the active binding or nil.
func (l *Loom) GetJobByDedupKey(ctx context.Context, queue, key string) (*Job, error) {
	store, ok := l.backend.(DedupStore)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store.GetJobByDedupKey(ctx, queue, key)
}

// CancelByDedupKey cancels only a still-current ID and token.
func (l *Loom) CancelByDedupKey(ctx context.Context, queue, key, id string, token int64) (Job, error) {
	store, ok := l.backend.(DedupStore)
	if !ok {
		return Job{}, ErrBackendUnavailable
	}
	return store.CancelByDedupKey(ctx, queue, key, id, token)
}

// ExpireJobs settles a bounded page of elapsed waiting Jobs.
func (l *Loom) ExpireJobs(ctx context.Context, limit int) (int, error) {
	store, ok := l.backend.(JobExpirer)
	if !ok {
		return 0, ErrBackendUnavailable
	}
	return store.ExpireJobs(ctx, limit)
}
