package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"slices"
	"time"

	"github.com/mudssky/jobloom/go/internal/opswire"
	"github.com/mudssky/jobloom/go/internal/timezone"
)

// ScheduleKind selects the action, independently of CAS or leader election.
type ScheduleKind string

const (
	ScheduleCallback ScheduleKind = "callback"
	ScheduleEnqueue  ScheduleKind = "enqueue"
)

// DispatchTarget is a private, immediate standalone admission template.
// Payload is validated as supplied, not decoded into floating point numbers.
type DispatchTarget struct {
	Queue, JobType           string
	Payload                  json.RawMessage
	DedupKey, ConcurrencyKey string
}

// Normalize validates and detaches the complete private target.
func (t DispatchTarget) Normalize() (DispatchTarget, error) {
	if t.Payload == nil {
		t.Payload = json.RawMessage("{}")
	}
	if !validName(t.Queue) || !validName(t.JobType) || len(t.Payload) > 16<<10 || !validJSON(t.Payload) ||
		t.DedupKey != "" && !validName(t.DedupKey) || t.ConcurrencyKey != "" && !validName(t.ConcurrencyKey) {
		return DispatchTarget{}, ErrInvalidArgument
	}
	t.Payload = bytes.Clone(t.Payload)
	return t, nil
}

// Request builds an immediate Job without invoking any local retry policies.
func (t DispatchTarget) Request() EnqueueRequest {
	return EnqueueRequest{Queue: t.Queue, JobType: t.JobType, Payload: bytes.Clone(t.Payload), DedupKey: t.DedupKey, ConcurrencyKey: t.ConcurrencyKey, MaxAttempts: 3}
}

// ScheduleDeclaration replaces the entire Enqueue definition. Zero means create only.
type ScheduleDeclaration struct {
	Definition       ScheduleDef
	Target           DispatchTarget
	ExpectedRevision int64
}

// Normalize validates the proposed calendar and private target.
func (d ScheduleDeclaration) Normalize() (ScheduleDeclaration, error) {
	def, err := d.Definition.Normalize()
	if err != nil || def.AllowConcurrent || d.ExpectedRevision < 0 || d.ExpectedRevision > math.MaxInt32 {
		return ScheduleDeclaration{}, ErrInvalidArgument
	}
	d.Definition = def
	d.Target, err = d.Target.Normalize()
	return d, err
}

// ScheduleDefinition is a sanitized live definition or a revision-only tombstone.
type ScheduleDefinition struct {
	ID       string         `json:"id"`
	Revision int64          `json:"revision"`
	Kind     ScheduleKind   `json:"kind"`
	Deleted  bool           `json:"deleted"`
	Schedule *ScheduleState `json:"schedule,omitempty"`
	Queue    string         `json:"queue,omitempty"`
	JobType  string         `json:"job_type,omitempty"`
}

// Definition omits all private inputs, keys and callback diagnostics.
func (s ScheduleState) Definition() ScheduleDefinition {
	d := ScheduleDefinition{ID: s.ID, Revision: s.Revision, Kind: s.Kind, Deleted: s.Deleted}
	if !s.Deleted {
		if s.Target != nil {
			d.Queue, d.JobType = s.Target.Queue, s.Target.JobType
		}
		s.Timezone, _ = timezone.Lookup(s.Timezone)
		s.Target, s.LastScheduledFor = nil, nil
		s.Description, s.LastSummary, s.LastError = "", "", ""
		s.RetiredOnce = false
		d.Schedule = &s
	}
	return d
}

// DueScheduleFilter selects one ascending, exclusive page in a fixed sweep.
type DueScheduleFilter struct {
	Cutoff time.Time
	After  *PageCursor
	Limit  int
}

// Normalize applies the bounded scheduler page size, without a lookahead.
func (f DueScheduleFilter) Normalize() (DueScheduleFilter, error) {
	if f.Limit == 0 {
		f.Limit = 64
	}
	if !exactInstant(f.Cutoff) || f.Limit < 1 || f.Limit > 64 || f.After != nil && (!exactInstant(f.After.Time) || !validID(f.After.ID)) {
		return DueScheduleFilter{}, ErrInvalidArgument
	}
	return f, nil
}

// ScheduleDispatch identifies a stored definition and occurrence. It cannot
// substitute another target, payload or Job ID after authorization.
type ScheduleDispatch struct {
	ScheduleID, InstanceID, RequestID string
	ExpectedRevision                  int64
	TriggerSource                     TriggerSource
	ScheduledFor, NextRunAt           *time.Time
	Leader                            *LeaderGuard
}

// Validate checks the trigger-specific envelope, not storage authority.
func (r ScheduleDispatch) Validate() error {
	if !validID(r.ScheduleID) || !validName(r.InstanceID) || r.ExpectedRevision < 1 || r.ExpectedRevision > math.MaxInt32 {
		return ErrInvalidArgument
	}
	switch r.TriggerSource {
	case TriggerManual:
		if !opswire.ValidIntent(r.RequestID) || r.ScheduledFor != nil || r.NextRunAt != nil || r.Leader != nil {
			return ErrInvalidArgument
		}
	case TriggerSchedule:
		if r.RequestID != "" || r.ScheduledFor == nil || r.NextRunAt == nil || !exactInstant(*r.ScheduledFor) || !exactInstant(*r.NextRunAt) {
			return ErrInvalidArgument
		}
	default:
		return ErrInvalidArgument
	}
	return nil
}

// Matches rechecks the exact occurrence and revision under the storage lock.
// A leader proof still requires a live, authoritative generation check.
func (r ScheduleDispatch) Matches(s ScheduleState, now time.Time) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if _, err := s.ScheduleDef.Normalize(); err != nil || s.Timezone == "" || s.Kind != ScheduleEnqueue || s.Deleted || !s.Enabled || s.Target == nil || s.Revision != r.ExpectedRevision || s.ID != r.ScheduleID {
		return ErrInvalidTransition
	}
	if r.TriggerSource == TriggerManual {
		return nil
	}
	if s.Paused || s.NextRunAt == nil || !s.NextRunAt.Equal(*r.ScheduledFor) || r.ScheduledFor.After(now) || !r.NextRunAt.After(now) ||
		s.LastScheduledFor != nil && !r.ScheduledFor.After(*s.LastScheduledFor) {
		return ErrInvalidTransition
	}
	if s.Mode == ScheduleModeLeader && (r.Leader == nil || r.Leader.LockName != "scheduler" || r.Leader.HolderID != r.InstanceID || r.Leader.Generation <= 0) {
		return ErrFencingMismatch
	}
	return nil
}

// DispatchOutcome is an admission result, not the eventual execution status.
type DispatchOutcome string

const (
	DispatchEnqueued     DispatchOutcome = "enqueued"
	DispatchDeduplicated DispatchOutcome = "deduplicated"
	DispatchSkipped      DispatchOutcome = "skipped"
)

// ScheduleDelivery associates an immutable receipt with a live Job projection.
// JobStatus is empty if the independent Job was removed.
type ScheduleDelivery struct {
	ID            string          `json:"id"`
	ScheduleID    string          `json:"schedule_id"`
	Revision      int64           `json:"revision"`
	TriggerSource TriggerSource   `json:"trigger_source"`
	ScheduledFor  *time.Time      `json:"scheduled_for"`
	StartedAt     time.Time       `json:"started_at"`
	Outcome       DispatchOutcome `json:"outcome"`
	JobID         string          `json:"job_id"`
	JobStatus     JobStatus       `json:"job_status"`
}

// RunFinishPolicy selects the terminal generations that admit an independent
// Job. A nil When selects all four terminal states. No dedup key is allowed.
type RunFinishPolicy struct {
	Target DispatchTarget
	When   []RunStatus
}

// Normalize validates all possible effects before any member is admitted.
func (p RunFinishPolicy) Normalize() (RunFinishPolicy, error) {
	t, err := p.Target.Normalize()
	if err != nil || t.DedupKey != "" || p.When != nil && (len(p.When) == 0 || len(p.When) > 4) {
		return RunFinishPolicy{}, ErrInvalidArgument
	}
	for i, v := range p.When {
		if !v.Terminal() || slices.Contains(p.When[:i], v) {
			return RunFinishPolicy{}, ErrInvalidArgument
		}
	}
	p.Target = t
	p.When = slices.Clone(p.When)
	return p, nil
}

// Terminal reports whether a Run status seals a configured generation.
func (s RunStatus) Terminal() bool {
	return s == RunStatusCompleted || s == RunStatusFailed || s == RunStatusPartialFailed || s == RunStatusCancelled
}

// RunFinish records the transition as it occurred, even after a Run reopens.
type RunFinish struct {
	RunID              string          `json:"run_id"`
	TerminalGeneration int64           `json:"terminal_generation,string"`
	Status             RunStatus       `json:"status"`
	TotalItems         int64           `json:"total_items"`
	CompletedItems     int64           `json:"completed_items"`
	FailedItems        int64           `json:"failed_items"`
	CancelledItems     int64           `json:"cancelled_items"`
	FinishedAt         time.Time       `json:"finished_at"`
	Outcome            DispatchOutcome `json:"outcome"`
	JobID              string          `json:"job_id,omitempty"`
	JobStatus          JobStatus       `json:"job_status,omitempty"`
}

// RunFinishHistory contains the latest 16 generations in descending order.
type RunFinishHistory struct {
	Finishes  []RunFinish `json:"finishes"`
	Truncated bool        `json:"truncated"`
}

// Seal builds the immutable snapshot and optional Job for an already
// incremented terminal generation. Splice prevalidated private JSON into
// the envelope verbatim, preserving numbers, whitespace and object shape.
func (p RunFinishPolicy) Seal(r Run) (RunFinish, *EnqueueRequest) {
	f := RunFinish{RunID: r.ID, TerminalGeneration: r.TerminalGeneration, Status: r.Status, TotalItems: r.TotalItems,
		CompletedItems: r.CompletedItems, FailedItems: r.FailedItems, CancelledItems: r.CancelledItems,
		FinishedAt: *r.FinishedAt, Outcome: DispatchSkipped}
	if p.When != nil && !slices.Contains(p.When, r.Status) {
		return f, nil
	}
	snapshot, _ := json.Marshal(struct {
		ID         string    `json:"run_id"`
		Generation int64     `json:"terminal_generation,string"`
		Status     RunStatus `json:"status"`
		Total      int64     `json:"total_items"`
		Completed  int64     `json:"completed_items"`
		Failed     int64     `json:"failed_items"`
		Cancelled  int64     `json:"cancelled_items"`
		At         int64     `json:"finished_at_ms"`
	}{r.ID, r.TerminalGeneration, r.Status, r.TotalItems, r.CompletedItems, r.FailedItems, r.CancelledItems, r.FinishedAt.UnixMilli()})
	req := p.Target.Request()
	req.Payload = json.RawMessage(`{"input":` + string(req.Payload) + `,"run":` + string(snapshot) + "}")
	f.Outcome = DispatchEnqueued
	return f, &req
}

// DispatchReader exposes only public associations, independent of any registry.
type DispatchReader interface {
	ListScheduleDefinitions(ctx context.Context, id string) ([]ScheduleDefinition, error)
	ListScheduleDeliveries(ctx context.Context, id string, p Page) ([]ScheduleDelivery, error)
	ListRunFinishes(ctx context.Context, id string) (RunFinishHistory, error)
}

// DueScheduleStore supplies private definitions to a trusted scheduler.
type DueScheduleStore interface {
	ListDueSchedules(context.Context, DueScheduleFilter) ([]ScheduleState, error)
}

// DispatchStore is optional. Each write is one atomic authority operation;
// application policy must be evaluated outside the storage guard.
type DispatchStore interface {
	DispatchReader
	DueScheduleStore
	DeclareSchedule(context.Context, ScheduleDeclaration, time.Time) (ScheduleState, error)
	SetSchedulePaused(ctx context.Context, id string, expectedRevision int64, paused bool) (ScheduleState, error)
	UnregisterSchedule(ctx context.Context, id string, expectedRevision int64) (ScheduleState, error)
	DispatchSchedule(context.Context, ScheduleDispatch) (ScheduleDelivery, error)
	UpsertScheduleAtRevision(ctx context.Context, def ScheduleDef, next *time.Time, expectedRevision int64) (ScheduleState, error)
}

// RunFinishStore marks adapters which atomically honor SubmitRun.OnFinish.
type RunFinishStore interface {
	SubmitRunWithFinish(context.Context, SubmitRunRequest) (Run, error)
	ListRunFinishes(ctx context.Context, id string) (RunFinishHistory, error)
}
