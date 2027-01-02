package jobloom

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"
)

func (l *Loom) scheduleAvailable() bool {
	if original, ok := l.backend.(ScheduleAuthority); ok {
		return original.ScheduleAvailable()
	}
	return l.backend.Mode() != BackendModeRedisMemoryFallback
}

type scheduleBinding struct {
	handler  ScheduleHandler
	revision int64
	mode     ScheduleMode
}

func (l *Loom) scheduleHandler(id string) scheduleBinding {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.scheduleHandlers[id]
}

// Read once per local ID, never once per due row. A registration can
// change while the read is in flight; don't hold the registry lock over I/O
// or use an old snapshot to reject the replacement.
func (l *Loom) checkScheduleBindings(ctx context.Context) error {
	l.mu.RLock()
	if l.running != nil {
		l.mu.RUnlock()
		return ErrAlreadyExists
	}
	ids := slices.Collect(maps.Keys(l.scheduleHandlers))
	l.mu.RUnlock()
	for _, id := range ids {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			binding := l.scheduleHandler(id)
			if binding.handler == nil {
				break
			}
			state, err := l.backend.GetSchedule(ctx, id)
			if l.scheduleHandler(id).revision != binding.revision {
				continue
			}
			if err := bindingError("start", id, binding.revision, state, err); err != nil {
				return err
			}
			break
		}
	}
	return ctx.Err()
}

func bindingError(stage, id string, expected int64, state ScheduleState, err error) error {
	if IsCode(err, ErrNotFound.Code) {
		return fmt.Errorf("%s schedule %q: expected revision %d, definition missing: %w", stage, id, expected, ErrInvalidTransition)
	}
	if err != nil {
		return err
	}
	if state.ID != id || state.Deleted || state.Kind != ScheduleCallback || state.Revision != expected {
		return fmt.Errorf("%s schedule %q: expected callback revision %d, observed revision %d (kind=%q, deleted=%t): %w", stage, id, expected, state.Revision, state.Kind, state.Deleted, ErrInvalidTransition)
	}
	return nil
}

// Only enrich definitive rejections. A diagnostic read is not a retry,
// and a failed read cannot change the outcome of an earlier write.
func (l *Loom) describeScheduleError(ctx context.Context, stage, id string, expected int64, err error) error {
	if !IsCode(err, ErrInvalidTransition.Code) && !IsCode(err, ErrNotFound.Code) {
		return err
	}
	state, readErr := l.backend.GetSchedule(ctx, id)
	if readErr == nil || IsCode(readErr, ErrNotFound.Code) {
		if conflict := bindingError(stage, id, expected, state, readErr); conflict != nil {
			return conflict
		}
	}
	return err
}

func (l *Loom) claimManual(ctx context.Context, id string) (ScheduleRun, ScheduleHandler, error) {
	if err := l.options.validate(); err != nil {
		return ScheduleRun{}, nil, err
	}
	binding := l.scheduleHandler(id)
	if binding.handler == nil {
		if _, ok := l.backend.(DispatchStore); ok {
			if s, err := l.backend.GetSchedule(ctx, id); err == nil {
				if _, err := s.ScheduleDef.Normalize(); err != nil || s.Timezone == "" || s.Kind == ScheduleEnqueue {
					return ScheduleRun{}, nil, ErrInvalidTransition
				}
			}
		}
		return ScheduleRun{}, nil, ErrRegistryNotConfigured
	}
	if !l.scheduleAvailable() {
		return ScheduleRun{}, nil, ErrBackendUnavailable
	}
	r, err := l.backend.ClaimScheduleRun(ctx, ScheduleClaim{ScheduleID: id, TriggerSource: TriggerManual,
		InstanceID: l.instanceID, LeaseDuration: l.options.LeaseDuration, ExpectedRevision: binding.revision})
	return r, binding.handler, l.describeScheduleError(ctx, "manual", id, binding.revision, err)
}

func callSchedule(ctx context.Context, fn ScheduleHandler) (summary string, err error) {
	defer func() {
		if recover() != nil {
			summary, err = "", ErrInternal
		}
	}()
	return fn(ctx)
}

func (l *Loom) executeSchedule(ctx context.Context, r ScheduleRun, fn ScheduleHandler) (ScheduleRun, error) {
	var summary string
	var callbackErr error
	err := l.leased(ctx, func(beat context.Context) error {
		return l.backend.HeartbeatScheduleRun(beat, r.Owner(), l.options.LeaseDuration)
	}, func(active context.Context) error {
		summary, callbackErr = callSchedule(active, fn)
		return nil
	})
	if err != nil {
		return ScheduleRun{}, err
	}
	status, message := ScheduleRunCompleted, ""
	if callbackErr != nil {
		status, summary, message = ScheduleRunFailed, "", callbackErr.Error()
	}
	settled, err := l.backend.FinishScheduleRun(ctx, r.Owner(), status, summary, message)
	if err == nil {
		l.emit(Observation{Kind: ObservedSchedule, ScheduleStatus: settled.Status})
	}
	return settled, err
}

// TriggerScheduleNow waits for the manual execution's terminal status.
func (l *Loom) TriggerScheduleNow(ctx context.Context, id string) (ScheduleRun, error) {
	r, fn, err := l.claimManual(ctx, id)
	if err != nil {
		return ScheduleRun{}, err
	}
	settled, err := l.executeSchedule(ctx, r, fn)
	l.observeError(err)
	return settled, err
}

// AcceptScheduleNow returns the initial running row after successful admission.
// Its callback does not inherit browser cancellation or credentials. When a
// runtime is active the callback participates in the same graceful shutdown;
// otherwise the dedicated lease governs completion. Observe reports errors.
func (l *Loom) AcceptScheduleNow(ctx context.Context, id string) (ScheduleRun, error) {
	work := context.Background()
	l.mu.RLock()
	g := l.running
	if g != nil {
		if g.stopping || g.admit.Err() != nil {
			l.mu.RUnlock()
			return ScheduleRun{}, ErrBackendUnavailable
		}
		g.wg.Add(1)
		work = g.work
	}
	l.mu.RUnlock()
	if g != nil {
		// Only the pending claim belongs to both the request and admission
		// lifetimes. An accepted callback drains under g.work as before.
		admission, cancel := context.WithCancel(ctx)
		unlink := context.AfterFunc(g.admit, cancel)
		defer func() { unlink(); cancel() }()
		ctx = admission
	}
	r, fn, err := l.claimManual(ctx, id)
	if err != nil {
		if g != nil {
			g.wg.Done()
			if err == context.Canceled && g.admit.Err() != nil {
				return ScheduleRun{}, ErrBackendUnavailable
			}
		}
		return ScheduleRun{}, err
	}
	go func() {
		if g != nil {
			defer g.wg.Done()
		}
		_, err := l.executeSchedule(work, r, fn)
		l.observeError(err)
	}()
	return r, nil
}

func (l *Loom) setLeadership(g *runGroup, role LeadershipState) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running == g && l.leadership != role {
		l.leadership = role
		l.emit(Observation{Kind: ObservedLeadership, Leadership: role})
	}
}

type scheduler struct {
	*Loom
	group      *runGroup
	authority  LeaderLock
	guard      *LeaderGuard
	generation atomic.Int64
}

// The election loop owns the guard. A single independent page task owns
// the sweep continuation, so a slow policy or a busy page never delays
// renewal, and missed ticks cannot queue an unbounded number of pages.
func (l *Loom) scheduler(g *runGroup) {
	authority, _ := l.backend.(LeaderLock)
	s := scheduler{Loom: l, group: g, authority: authority}
	defer s.release()
	l.mu.RLock()
	period := g.schedule
	l.mu.RUnlock()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	var sweep DueScheduleFilter
	var pending <-chan error
	var pageGeneration int64
	tick := true
	for g.admit.Err() == nil {
		if tick {
			tick = false
			registered, leader := l.schedulerRoles()
			switch {
			case !registered:
				s.release()
				s.setLeadership(g, LeadershipSingle)
			case !l.scheduleAvailable():
				s.drop()
			default:
				if leader {
					s.elect()
				} else {
					s.release()
					s.setLeadership(g, LeadershipSingle)
				}
				if pending == nil && g.admit.Err() == nil {
					done := make(chan error, 1)
					pending = done
					proof := clonePtr(s.guard)
					pageGeneration = s.generation.Load()
					g.launch(func() { done <- s.tick(&sweep, proof) })
				}
			}
		}
		var lost <-chan struct{}
		if s.guard != nil {
			lost = s.guard.Lost()
		}
		select {
		case <-g.admit.Done():
			return
		case <-g.scheduleChanged:
			l.mu.RLock()
			ticker.Reset(g.schedule)
			l.mu.RUnlock()
		case <-g.rolesChanged:
			// A retiring callback must not hold leadership until the next
			// page, or reset another contender's renewal cadence.
			if _, leader := l.schedulerRoles(); !leader {
				s.release()
				s.setLeadership(g, LeadershipSingle)
			}
		case <-lost:
			s.drop()
		case err := <-pending:
			pending = nil
			if err != nil && g.admit.Err() == nil {
				if IsCode(err, ErrFencingMismatch.Code) && pageGeneration == s.generation.Load() {
					s.drop()
				}
				l.observeError(err)
			}
		case <-ticker.C:
			tick = true
		}
	}
}

// Called with Loom.mu held. Coalesce removals; election always consults the
// current bindings rather than an old role carried by a notification.
func (l *Loom) leaderBindingRemoved() {
	if g := l.running; g != nil {
		select {
		case g.rolesChanged <- struct{}{}:
		default:
		}
	}
}

func (l *Loom) schedulerRoles() (registered, leader bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	registered = len(l.scheduleHandlers) > 0 || l.dispatchPolicy != nil
	if l.dispatchLeader {
		return registered, true
	}
	for _, b := range l.scheduleHandlers {
		if b.mode == ScheduleModeLeader {
			return registered, true
		}
	}
	return registered, false
}

func (s *scheduler) drop() {
	s.generation.Store(0)
	s.guard = nil
	s.setLeadership(s.group, LeadershipUnavailable)
}

func (s *scheduler) release() {
	s.generation.Store(0)
	if s.guard == nil {
		return
	}
	ctx, stop := context.WithTimeout(s.group.work, s.options.LeaderTTL/3)
	defer stop()
	_, err := s.authority.Release(ctx, *s.guard)
	s.guard = nil
	s.observeError(err)
}

func (s *scheduler) ready() bool {
	if s.guard == nil {
		return false
	}
	select {
	case <-s.guard.Lost():
		s.drop()
		return false
	default:
		return true
	}
}

func (s *scheduler) elect() {
	if !s.scheduleAvailable() {
		s.drop()
		return
	}
	if s.authority == nil {
		s.drop()
		s.observeError(ErrBackendUnavailable)
		return
	}
	ctx, stop := context.WithTimeout(s.group.admit, s.options.LeaderTTL/3)
	defer stop()
	var proof *LeaderGuard
	var err error
	if s.ready() {
		proof, err = s.authority.Renew(ctx, *s.guard, s.options.LeaderTTL)
	} else {
		proof, err = s.authority.TryAcquire(ctx, "scheduler", s.instanceID, s.options.LeaderTTL)
	}
	if err != nil || ctx.Err() != nil {
		// Retain the previous proof only for shutdown release if the
		// admission context was cancelled while waiting on the lock.
		if s.group.admit.Err() != nil {
			return
		}
		if err == nil {
			err = ErrBackendUnavailable
		}
		s.drop()
		s.observeError(err)
		return
	}
	s.guard = proof
	if s.guard == nil {
		s.generation.Store(0)
		s.setLeadership(s.group, LeadershipStandby)
	} else if s.ready() {
		s.generation.Store(proof.Generation)
		s.setLeadership(s.group, LeadershipLeader)
	}
}

func (s *scheduler) active(proof *LeaderGuard) bool {
	if proof == nil || proof.Generation != s.generation.Load() {
		return false
	}
	select {
	case <-proof.Lost():
		return false
	default:
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.running == s.group && s.leadership == LeadershipLeader
}

type scanProgress struct {
	started  time.Time
	failures uint64
	partial  bool
}

func (s *scheduler) tick(sweep *DueScheduleFilter, proof *LeaderGuard) (err error) {
	ctx := s.group.admit
	if ctx.Err() != nil {
		return ctx.Err()
	}
	scan := &s.group.scan
	s.mu.Lock()
	scan.started = time.Now()
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if scan.started.IsZero() { // last local binding was removed
			return
		}
		scan.started = time.Time{}
		if err != nil {
			scan.failures++
			scan.partial = sweep.After != nil
		} else if sweep.Cutoff.IsZero() {
			// The cursor advanced before a failed claim. Its empty tail
			// cannot prove that a subsequent sweep can now write.
			if !scan.partial {
				scan.failures = 0
			}
			scan.partial = false
		}
	}()
	if sweep.Cutoff.IsZero() {
		now, err := s.backend.Now(ctx)
		if err != nil {
			return err
		}
		*sweep = DueScheduleFilter{Cutoff: now, Limit: 64}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	store, ok := s.backend.(DueScheduleStore)
	if !ok {
		return ErrBackendUnavailable
	}
	rows, err := store.ListDueSchedules(ctx, *sweep)
	if err != nil {
		return err
	}
	if len(rows) > sweep.Limit {
		return ErrInternal
	}
	for _, state := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !s.scheduleAvailable() {
			return ErrBackendUnavailable
		}
		if !state.Enabled || state.Deleted || state.Paused || state.NextRunAt == nil || state.NextRunAt.After(sweep.Cutoff) {
			continue
		}
		sweep.After = &PageCursor{ID: state.ID, Time: *state.NextRunAt}
		// Diagnose a legacy calendar locally. Its persisted cursor and
		// authorization must not be touched, nor other rows discarded.
		def, err := state.ScheduleDef.Normalize()
		if err != nil || state.Timezone == "" {
			s.observeError(ErrInvalidTransition)
			continue
		}
		state.ScheduleDef = def
		err = s.inspect(ctx, state, proof)
		if err != nil && !IsCode(err, ErrInvalidTransition.Code) && !IsCode(err, ErrScheduleAlreadyRunning.Code) && !IsCode(err, ErrNotFound.Code) {
			return err
		}
	}
	if len(rows) < sweep.Limit {
		*sweep = DueScheduleFilter{}
	}
	return nil
}

func (s *scheduler) inspect(ctx context.Context, state ScheduleState, proof *LeaderGuard) error {
	// Check before role and policy filtering: the replacement may itself
	// have switched modes. A newer binding can overtake an in-flight page.
	b := s.scheduleHandler(state.ID)
	if b.handler != nil && (state.Kind != ScheduleCallback || b.revision != state.Revision) {
		if state.Revision >= b.revision {
			s.observeError(ErrInvalidTransition)
		}
		return nil
	}
	if state.Mode == ScheduleModeLeader && !s.active(proof) {
		return nil
	}
	if state.Kind == ScheduleEnqueue {
		if s.dispatchPolicy == nil || state.Mode == ScheduleModeLeader && !s.dispatchLeader {
			return nil
		}
		if err := s.authorizeCurrent(ctx, DispatchAutomatic, state); err != nil {
			if IsCode(err, ErrForbidden.Code) {
				return nil
			}
			return err
		}
	} else if b.handler == nil || !state.AllowConcurrent && state.RunningRunID != "" {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	now, err := s.backend.Now(ctx)
	if err != nil {
		return err
	}
	next, err := state.ScheduleDef.NextAfter(*state.NextRunAt, now)
	if err != nil {
		s.observeError(err)
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if state.Mode == ScheduleModeLeader {
		if !s.active(proof) {
			return nil
		}
	} else {
		proof = nil
	}
	if !s.scheduleAvailable() {
		return ErrBackendUnavailable
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if state.Kind == ScheduleEnqueue {
		store, ok := s.backend.(DispatchStore)
		if !ok {
			return ErrBackendUnavailable
		}
		receipt, err := store.DispatchSchedule(ctx, ScheduleDispatch{ScheduleID: state.ID, InstanceID: s.instanceID,
			TriggerSource: TriggerSchedule, ExpectedRevision: state.Revision, ScheduledFor: state.NextRunAt, NextRunAt: &next, Leader: proof})
		if err == nil && (!validDelivery(receipt, state.ID) || receipt.Revision != state.Revision || receipt.TriggerSource != TriggerSchedule || !receipt.ScheduledFor.Equal(*state.NextRunAt)) {
			return ErrOutcomeUnknown
		}
		if err == nil {
			s.emit(Observation{Kind: ObservedSchedule, ScheduleStatus: ScheduleRunCompleted})
		}
		return err
	}
	run, err := s.backend.ClaimScheduleRun(ctx, ScheduleClaim{ScheduleID: state.ID, InstanceID: s.instanceID, TriggerSource: TriggerSchedule,
		ExpectedRevision: state.Revision, ScheduledFor: state.NextRunAt, NextRunAt: &next, LeaseDuration: s.options.LeaseDuration, Leader: proof})
	if err != nil {
		return err
	}
	s.group.launch(func() { _, err := s.executeSchedule(s.group.work, run, b.handler); s.observeError(err) })
	return nil
}
