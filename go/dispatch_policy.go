package jobloom

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/mudssky/jobloom/go/internal/timezone"
)

// DispatchAction distinguishes declaration, control and delivery authority.
type DispatchAction string

const (
	DispatchDeclare    DispatchAction = "declare"
	DispatchPause      DispatchAction = "pause"
	DispatchResume     DispatchAction = "resume"
	DispatchUnregister DispatchAction = "unregister"
	DispatchAutomatic  DispatchAction = "automatic"
	DispatchManual     DispatchAction = "manual"
	DispatchRunFinish  DispatchAction = "run_finish"
)

// DispatchAuthorization is a detached policy input. On replacement the
// policy must approve both the Current definition and its proposed successor.
type DispatchAuthorization struct {
	Namespace         string
	Action            DispatchAction
	ScheduleID        string
	Definition        ScheduleDef
	Revision          int64
	Current           bool
	Target            DispatchTarget
	RunType, RunQueue string
	When              []RunStatus
}

// DispatchPolicy is the host's independent allowlist, called outside storage
// locks. Return nil only for the exact namespace, action and private input.
type DispatchPolicy func(context.Context, DispatchAuthorization) error

// WithDispatchPolicy enables only the actions explicitly approved by policy.
// Namespace is a host-supplied nonsecret identity, never a connection string.
func WithDispatchPolicy(namespace string, policy DispatchPolicy) Option {
	return func(l *Loom) { l.dispatchNamespace, l.dispatchPolicy = namespace, policy }
}

// WithDispatchLeadership opts into leader election for Enqueue definitions.
// All contenders must authorize the same set of leader targets.
func WithDispatchLeadership() Option { return func(l *Loom) { l.dispatchLeader = true } }

func (l *Loom) authorizeDispatch(ctx context.Context, a DispatchAuthorization) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	if l.dispatchPolicy == nil || !validName(l.dispatchNamespace) {
		return ErrForbidden
	}
	a.Namespace = l.dispatchNamespace
	a.ScheduleID = a.Definition.ID
	a.Target.Payload = bytes.Clone(a.Target.Payload)
	a.When = slices.Clone(a.When)
	defer func() {
		if recover() != nil {
			err = ErrForbidden
		}
	}()
	if l.dispatchPolicy(ctx, a) != nil {
		return ErrForbidden
	}
	return ctx.Err()
}

func (l *Loom) authorizeCurrent(ctx context.Context, action DispatchAction, s ScheduleState) error {
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	// Repair and retirement still require approval of the exact legacy
	// input. Execution, however, must stop before invoking host policy.
	if s.Kind != ScheduleEnqueue || s.Deleted || s.Target == nil {
		return ErrInvalidTransition
	}
	if action == DispatchAutomatic || action == DispatchManual {
		if _, err := s.ScheduleDef.Normalize(); err != nil || s.Timezone == "" {
			return ErrInvalidTransition
		}
	}
	return l.authorizeDispatch(ctx, DispatchAuthorization{Action: action, Definition: s.ScheduleDef, Target: *s.Target, Revision: s.Revision, Current: true})
}

func sameTarget(actual *DispatchTarget, want DispatchTarget) bool {
	return actual != nil && actual.Queue == want.Queue && actual.JobType == want.JobType &&
		actual.ConcurrencyKey == want.ConcurrencyKey && actual.DedupKey == want.DedupKey && bytes.Equal(actual.Payload, want.Payload)
}

func (l *Loom) dispatchStore() (DispatchStore, error) {
	store, ok := l.backend.(DispatchStore)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	if l.dispatchPolicy == nil || !validName(l.dispatchNamespace) {
		return nil, ErrForbidden
	}
	return store, nil
}

// DeclareSchedule conditionally creates, replaces or recreates an Enqueue
// schedule. The first occurrence never rewinds behind its last automatic fire.
func (l *Loom) DeclareSchedule(ctx context.Context, req ScheduleDeclaration) (ScheduleDefinition, error) {
	return l.declareSchedule(ctx, req, false)
}

func (l *Loom) declareSchedule(ctx context.Context, req ScheduleDeclaration, ops bool) (ScheduleDefinition, error) {
	var zero ScheduleDefinition
	store, err := l.dispatchStore()
	if err != nil {
		return zero, err
	}
	req, err = req.Normalize()
	if err != nil {
		return zero, err
	}
	if err = l.authorizeDispatch(ctx, DispatchAuthorization{Action: DispatchDeclare, Definition: req.Definition, Revision: req.ExpectedRevision, Target: req.Target}); err != nil {
		return zero, err
	}
	current, err := l.backend.GetSchedule(ctx, req.Definition.ID)
	if errors.Is(err, ErrNotFound) {
		current = ScheduleState{}
	} else if err != nil {
		return zero, err
	}
	if req.ExpectedRevision != current.Revision || current.Revision > 0 && (current.Kind != ScheduleEnqueue || current.ID != req.Definition.ID) {
		return zero, ErrInvalidTransition
	}
	if current.Revision > 0 && !current.Deleted {
		if err = l.authorizeCurrent(ctx, DispatchDeclare, current); err != nil {
			return zero, err
		}
		if ops && (current.Target.DedupKey != "" || current.Target.ConcurrencyKey != "") {
			return zero, ErrInvalidTransition
		}
	}
	now, err := l.backend.Now(ctx)
	if err != nil {
		return zero, err
	}
	if current.LastScheduledFor != nil && current.LastScheduledFor.After(now) {
		now = *current.LastScheduledFor
	}
	next, err := req.Definition.NextAfter(now, now)
	if err != nil {
		return zero, err
	}
	s, err := store.DeclareSchedule(ctx, req, next)
	if err != nil {
		return zero, err
	}
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	if s.ID != req.Definition.ID || s.Revision != req.ExpectedRevision+1 || s.Kind != ScheduleEnqueue || s.Deleted ||
		s.ScheduleDef != req.Definition || !sameTarget(s.Target, req.Target) || s.NextRunAt == nil || !s.NextRunAt.Equal(next) ||
		s.Paused != (!current.Deleted && current.Paused) || s.Enabled != (current.Revision == 0 || current.Deleted || current.Enabled) {
		return zero, ErrOutcomeUnknown
	}
	return s.Definition(), nil
}

func (l *Loom) observed(ctx context.Context, id string, revision int64) (ScheduleState, error) {
	if !validID(id) || revision < 1 || revision > math.MaxInt32 {
		return ScheduleState{}, ErrInvalidArgument
	}
	s, err := l.backend.GetSchedule(ctx, id)
	if err != nil {
		return ScheduleState{}, err
	}
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	if s.Deleted || s.Revision != revision || s.ID != id {
		return ScheduleState{}, ErrInvalidTransition
	}
	return s, nil
}

// SetSchedulePaused changes only an observed Enqueue revision.
func (l *Loom) SetSchedulePaused(ctx context.Context, id string, revision int64, paused bool) (ScheduleDefinition, error) {
	var zero ScheduleDefinition
	store, err := l.dispatchStore()
	if err != nil {
		return zero, err
	}
	s, err := l.observed(ctx, id, revision)
	if err != nil {
		return zero, err
	}
	action := DispatchResume
	if paused {
		action = DispatchPause
	}
	if err = l.authorizeCurrent(ctx, action, s); err != nil {
		return zero, err
	}
	updated, err := store.SetSchedulePaused(ctx, id, revision, paused)
	if err != nil {
		return zero, err
	}
	if s.Paused != paused {
		revision++
	}
	updated.Timezone, _ = timezone.Lookup(updated.Timezone)
	if updated.ID != id || updated.Kind != ScheduleEnqueue || updated.Deleted || updated.Paused != paused || updated.Revision != revision ||
		updated.ScheduleDef != s.ScheduleDef || !sameTarget(updated.Target, *s.Target) {
		return zero, ErrOutcomeUnknown
	}
	return updated.Definition(), nil
}

// UnregisterSchedule retires one definition and preserves its history.
// Callbacks must drain first; previously admitted Jobs are independent.
func (l *Loom) UnregisterSchedule(ctx context.Context, id string, revision int64) (ScheduleDefinition, error) {
	return l.unregisterSchedule(ctx, id, revision, false)
}

func (l *Loom) unregisterSchedule(ctx context.Context, id string, revision int64, ops bool) (ScheduleDefinition, error) {
	var zero ScheduleDefinition
	store, ok := l.backend.(DispatchStore)
	if !ok {
		return zero, ErrBackendUnavailable
	}
	s, err := l.observed(ctx, id, revision)
	if err != nil {
		return zero, err
	}
	if ops || s.Kind == ScheduleEnqueue {
		if err = l.authorizeCurrent(ctx, DispatchUnregister, s); err != nil {
			return zero, err
		}
	}
	if s.Kind == ScheduleCallback {
		// Serialize the local unbind with the post-upsert registry update.
		// No policy callback executes under this registry guard.
		l.registerSchedule.Lock()
		defer l.registerSchedule.Unlock()
	}
	updated, err := store.UnregisterSchedule(ctx, id, revision)
	if err != nil {
		return zero, err
	}
	if updated.ID != id || updated.Kind != s.Kind || !updated.Deleted || updated.Revision != revision+1 || updated.Target != nil || updated.NextRunAt != nil || updated.Enabled {
		return zero, ErrOutcomeUnknown
	}
	l.mu.Lock()
	if binding, ok := l.scheduleHandlers[id]; ok && binding.revision <= revision {
		delete(l.scheduleHandlers, id)
		if len(l.scheduleHandlers) == 0 && l.dispatchPolicy == nil && l.running != nil {
			l.running.scan = scanProgress{}
		}
		if binding.mode == ScheduleModeLeader {
			l.leaderBindingRemoved()
		}
	}
	l.mu.Unlock()
	return updated.Definition(), nil
}

// DispatchScheduleNow submits one manual intent. Reuse the request ID only
// to reconcile the same retained intent, never to retry an ambiguous write.
func (l *Loom) DispatchScheduleNow(ctx context.Context, id string, revision int64, requestID string) (ScheduleDelivery, error) {
	store, err := l.dispatchStore()
	if err != nil {
		return ScheduleDelivery{}, err
	}
	req := ScheduleDispatch{ScheduleID: id, ExpectedRevision: revision, InstanceID: l.instanceID, TriggerSource: TriggerManual, RequestID: requestID}
	if err = req.Validate(); err != nil {
		return ScheduleDelivery{}, err
	}
	s, err := l.observed(ctx, id, revision)
	if err != nil {
		return ScheduleDelivery{}, err
	}
	if err = l.authorizeCurrent(ctx, DispatchManual, s); err != nil {
		return ScheduleDelivery{}, err
	}
	d, err := store.DispatchSchedule(ctx, req)
	if err != nil {
		return ScheduleDelivery{}, err
	}
	if !validDelivery(d, id) || d.ID != "srun_"+requestID || d.Revision != revision || d.ScheduleID != id || d.TriggerSource != TriggerManual || d.ScheduledFor != nil {
		return ScheduleDelivery{}, ErrOutcomeUnknown
	}
	l.emit(Observation{Kind: ObservedSchedule, ScheduleStatus: ScheduleRunCompleted})
	return d, nil
}

// ListScheduleDefinitions returns the live inventory, or includes a tombstone for an exact ID.
func (l *Loom) ListScheduleDefinitions(ctx context.Context, id string) ([]ScheduleDefinition, error) {
	reader, ok := l.backend.(DispatchReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return reader.ListScheduleDefinitions(ctx, id)
}

// ListScheduleDeliveries reads retained deliveries with current target status.
func (l *Loom) ListScheduleDeliveries(ctx context.Context, id string, p Page) ([]ScheduleDelivery, error) {
	reader, ok := l.backend.(DispatchReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return reader.ListScheduleDeliveries(ctx, id, p)
}

// ListRunFinishes reads immutable terminal snapshots without invoking a target.
func (l *Loom) ListRunFinishes(ctx context.Context, id string) (RunFinishHistory, error) {
	reader, ok := l.backend.(DispatchReader)
	if !ok {
		return RunFinishHistory{}, ErrBackendUnavailable
	}
	return reader.ListRunFinishes(ctx, id)
}
