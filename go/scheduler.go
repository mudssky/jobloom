package jobloom

import (
	"context"
	"time"
)

func (l *Loom) scheduleAvailable() bool {
	if original, ok := l.backend.(ScheduleAuthority); ok {
		return original.ScheduleAvailable()
	}
	return l.backend.Mode() != BackendModeRedisMemoryFallback
}

func (l *Loom) scheduleHandler(id string) ScheduleHandler {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.scheduleHandlers[id]
}

func (l *Loom) claimManual(ctx context.Context, id string) (ScheduleRun, ScheduleHandler, error) {
	if err := l.options.validate(); err != nil {
		return ScheduleRun{}, nil, err
	}
	fn := l.scheduleHandler(id)
	if fn == nil {
		return ScheduleRun{}, nil, ErrRegistryNotConfigured
	}
	if !l.scheduleAvailable() {
		return ScheduleRun{}, nil, ErrBackendUnavailable
	}
	r, err := l.backend.ClaimScheduleRun(ctx, ScheduleClaim{ScheduleID: id, TriggerSource: TriggerManual,
		InstanceID: l.instanceID, LeaseDuration: l.options.LeaseDuration})
	return r, fn, err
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
	r, fn, err := l.claimManual(ctx, id)
	if err != nil {
		if g != nil {
			g.wg.Done()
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
	group     *runGroup
	authority LeaderLock
	guard     *LeaderGuard
}

func (l *Loom) scheduler(g *runGroup) {
	authority, _ := l.backend.(LeaderLock)
	s := scheduler{Loom: l, group: g, authority: authority}
	defer s.release()
	period := l.effectiveSchedulerInterval()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for g.admit.Err() == nil {
		if nextPeriod := l.effectiveSchedulerInterval(); nextPeriod != period {
			period = nextPeriod
			ticker.Reset(period)
		}
		if err := s.tick(); err != nil && g.admit.Err() == nil {
			l.observeError(err)
			l.setLeadership(g, LeadershipUnavailable)
		}
		var lost <-chan struct{}
		if s.guard != nil {
			lost = s.guard.Lost()
		}
		select {
		case <-g.admit.Done():
			return
		case <-lost:
			s.drop()
			// Do not spin on an already-closed Lost channel.
			select {
			case <-g.admit.Done():
				return
			case <-ticker.C:
			}
		case <-ticker.C:
		}
	}
}

func (s *scheduler) drop() {
	s.guard = nil
	s.setLeadership(s.group, LeadershipUnavailable)
}

func (s *scheduler) release() {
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
		s.setLeadership(s.group, LeadershipStandby)
	} else if s.ready() {
		s.setLeadership(s.group, LeadershipLeader)
	}
}

func (s *scheduler) tick() error {
	ctx := s.group.admit
	s.mu.RLock()
	registered := len(s.scheduleHandlers) > 0
	s.mu.RUnlock()
	if !registered {
		return nil
	}
	if !s.scheduleAvailable() {
		// The in-process fallback is not a schedule or leader authority.
		s.drop()
		return nil
	}
	schedules, err := s.backend.ListSchedules(ctx)
	if err != nil {
		return err
	}
	needsGuard := false
	for _, state := range schedules {
		if state.Mode == ScheduleModeLeader && s.scheduleHandler(state.ID) != nil {
			needsGuard = true
			break
		}
	}
	if needsGuard {
		s.elect()
	} else {
		s.release()
		s.setLeadership(s.group, LeadershipSingle)
	}
	now, err := s.backend.Now(ctx)
	if err != nil {
		return err
	}
	for _, state := range schedules {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !s.scheduleAvailable() {
			s.drop()
			return nil
		}
		if !state.Enabled || state.Paused || state.NextRunAt == nil || state.NextRunAt.After(now) {
			continue
		}
		fn := s.scheduleHandler(state.ID)
		if fn == nil {
			continue
		}
		if state.Mode == ScheduleModeLeader && !s.ready() {
			continue
		}
		next, err := state.ScheduleDef.NextAfter(*state.NextRunAt, now)
		if err != nil {
			s.observeError(err)
			continue
		}
		req := ScheduleClaim{ScheduleID: state.ID, TriggerSource: TriggerSchedule, InstanceID: s.instanceID,
			ExpectedRevision: state.Revision, ScheduledFor: state.NextRunAt, NextRunAt: &next, LeaseDuration: s.options.LeaseDuration}
		if state.Mode == ScheduleModeLeader {
			if !s.ready() {
				continue
			}
			req.Leader = s.guard
		}
		// Health and Lost are only hints. The backend still verifies the
		// current generation together with the observed occurrence CAS.
		run, err := s.backend.ClaimScheduleRun(ctx, req)
		if err != nil {
			if IsCode(err, "invalid_state_transition") || IsCode(err, "schedule_already_running") {
				continue
			}
			if state.Mode == ScheduleModeLeader && IsCode(err, "fencing_mismatch") {
				s.drop()
			}
			s.observeError(err)
			continue
		}
		s.group.launch(func() {
			_, err := s.executeSchedule(s.group.work, run, fn)
			s.observeError(err)
		})
	}
	return nil
}
