package jobloom

import (
	"bytes"
	"context"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/mudssky/jobloom/go/internal/timezone"
)

func (s ScheduleState) snapshot() ScheduleState {
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	s.LastScheduledFor = clonePtr(s.LastScheduledFor)
	if s.Target != nil {
		s.Target = clonePtr(s.Target)
		s.Target.Payload = bytes.Clone(s.Target.Payload)
	}
	s.NextRunAt = clonePtr(s.NextRunAt)
	s.LastRunAt = clonePtr(s.LastRunAt)
	s.LastDurationMs = clonePtr(s.LastDurationMs)
	return s
}

func (s ScheduleRun) snapshot() ScheduleRun {
	s.ScheduledFor = clonePtr(s.ScheduledFor)
	s.LockedUntil = clonePtr(s.LockedUntil)
	s.FinishedAt = clonePtr(s.FinishedAt)
	s.DurationMs = clonePtr(s.DurationMs)
	return s
}

func (m *MemoryBackend) UpsertSchedule(ctx context.Context, def ScheduleDef, initialNext *time.Time) (ScheduleState, error) {
	return m.upsertCallback(ctx, def, initialNext, nil)
}

// UpsertScheduleAtRevision conditionally binds a callback after retirement.
func (m *MemoryBackend) UpsertScheduleAtRevision(ctx context.Context, def ScheduleDef, next *time.Time, expected int64) (ScheduleState, error) {
	return m.upsertCallback(ctx, def, next, &expected)
}

func (m *MemoryBackend) upsertCallback(ctx context.Context, def ScheduleDef, initialNext *time.Time, expected *int64) (ScheduleState, error) {
	if expected != nil && (*expected < 0 || *expected > math.MaxInt32) {
		return ScheduleState{}, ErrInvalidArgument
	}
	if initialNext != nil && !ValidInstant(*initialNext) {
		return ScheduleState{}, ErrInvalidArgument
	}
	def, err := def.Normalize()
	if err != nil {
		return ScheduleState{}, err
	}
	return locked(m, ctx, func(now time.Time) (ScheduleState, error) {
		s := m.schedules[def.ID]
		if s != nil && (s.Kind != ScheduleCallback || s.RetiredOnce && expected == nil) ||
			expected != nil && (s == nil && *expected != 0 || s != nil && s.Revision != *expected) {
			return ScheduleState{}, ErrInvalidTransition
		}
		if s == nil {
			s = &ScheduleState{Enabled: true, Kind: ScheduleCallback}
			m.schedules[def.ID] = s
			m.occurrences[def.ID] = make(map[int64]bool)
		} else if !s.Deleted && s.snapshot().ScheduleDef == def {
			return s.snapshot(), nil
		}
		if s.Revision == math.MaxInt32 {
			return ScheduleState{}, ErrInvalidTransition
		}
		m.removeDue(s)
		if s.Deleted {
			s.Deleted, s.Enabled, s.Paused = false, true, false
		}
		s.ScheduleDef = def
		s.Revision++
		s.NextRunAt = nil
		if initialNext != nil {
			t := instant(*initialNext)
			s.NextRunAt = &t
		}
		s.UpdatedAt = now
		m.addDue(s)
		return s.snapshot(), nil
	})
}

func (m *MemoryBackend) GetSchedule(ctx context.Context, id string) (ScheduleState, error) {
	return locked(m, ctx, func(time.Time) (ScheduleState, error) {
		s := m.schedules[id]
		if s == nil {
			return ScheduleState{}, ErrNotFound
		}
		return s.snapshot(), nil
	})
}

func (m *MemoryBackend) ListSchedules(ctx context.Context) ([]ScheduleState, error) {
	return locked(m, ctx, func(time.Time) ([]ScheduleState, error) {
		rows := make([]ScheduleState, 0, len(m.schedules))
		for _, s := range m.schedules {
			if !s.Deleted {
				row := s.snapshot()
				row.Target = nil
				rows = append(rows, row)
			}
		}
		slices.SortFunc(rows, func(a, b ScheduleState) int { return strings.Compare(a.ID, b.ID) })
		return rows, nil
	})
}

func (m *MemoryBackend) PauseSchedule(ctx context.Context, id string) (ScheduleState, error) {
	return m.pauseSchedule(ctx, id, true)
}

func (m *MemoryBackend) ResumeSchedule(ctx context.Context, id string) (ScheduleState, error) {
	return m.pauseSchedule(ctx, id, false)
}

func (m *MemoryBackend) pauseSchedule(ctx context.Context, id string, paused bool) (ScheduleState, error) {
	return locked(m, ctx, func(now time.Time) (ScheduleState, error) {
		s := m.schedules[id]
		if s == nil {
			return ScheduleState{}, ErrNotFound
		}
		if s.Deleted || s.Kind != ScheduleCallback {
			return ScheduleState{}, ErrInvalidTransition
		}
		m.removeDue(s)
		s.Paused, s.UpdatedAt = paused, now
		m.addDue(s)
		return s.snapshot(), nil
	})
}

func (m *MemoryBackend) ClaimScheduleRun(ctx context.Context, req ScheduleClaim) (ScheduleRun, error) {
	lease, err := NormalizeLease(req.LeaseDuration)
	if err != nil || !validName(req.InstanceID) {
		return ScheduleRun{}, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (ScheduleRun, error) {
		s := m.schedules[req.ScheduleID]
		if s == nil {
			return ScheduleRun{}, ErrNotFound
		}
		if _, err := s.ScheduleDef.Normalize(); err != nil || s.Timezone == "" || !s.Enabled || s.Deleted || s.Kind != ScheduleCallback || (s.RetiredOnce || req.ExpectedRevision != 0) && s.Revision != req.ExpectedRevision {
			return ScheduleRun{}, ErrInvalidTransition
		}
		var tick *time.Time
		switch req.TriggerSource {
		case TriggerSchedule:
			if req.ScheduledFor == nil || req.NextRunAt == nil || req.ExpectedRevision <= 0 || !ValidInstant(*req.ScheduledFor) || !ValidInstant(*req.NextRunAt) {
				return ScheduleRun{}, ErrInvalidArgument
			}
			when := instant(*req.ScheduledFor)
			tick = &when
			if s.Paused || s.NextRunAt == nil || !s.NextRunAt.Equal(when) || s.Revision != req.ExpectedRevision ||
				when.After(now) || !instant(*req.NextRunAt).After(now) || m.occurrences[s.ID][when.UnixMilli()] {
				return ScheduleRun{}, ErrInvalidTransition
			}
			if s.Mode == ScheduleModeLeader {
				if req.Leader == nil || req.Leader.HolderID != req.InstanceID || req.Leader.LockName != "scheduler" || !m.ownsLeader(*req.Leader, now) {
					return ScheduleRun{}, ErrFencingMismatch
				}
			}
		case TriggerManual, TriggerEvent:
			if req.ScheduledFor != nil || req.NextRunAt != nil {
				return ScheduleRun{}, ErrInvalidArgument
			}
		default:
			return ScheduleRun{}, ErrInvalidArgument
		}
		if !s.AllowConcurrent {
			// A definition may have changed from concurrent to exclusive
			// while older executions still hold leases.
			for _, r := range m.live {
				if r.ScheduleID == s.ID {
					return ScheduleRun{}, ErrScheduleAlreadyRunning
				}
			}
		}
		until := now.Add(lease)
		if !ValidInstant(until) {
			return ScheduleRun{}, ErrInvalidArgument
		}
		r := &ScheduleRun{ID: newID("srun"), ScheduleID: s.ID, TriggerSource: req.TriggerSource, InstanceID: req.InstanceID,
			Status: ScheduleRunRunning, StartedAt: now, LockedUntil: &until, ScheduledFor: tick}
		if tick != nil {
			m.occurrences[s.ID][tick.UnixMilli()] = true
			m.removeDue(s)
			next := instant(*req.NextRunAt)
			s.NextRunAt = &next
			m.addDue(s)
		}
		if !s.AllowConcurrent {
			s.RunningRunID = r.ID
		}
		m.live[r.ID] = r
		if m.history[s.ID] == nil {
			m.history[s.ID] = make(map[string]*ScheduleRun)
		}
		m.history[s.ID][r.ID] = r
		m.scheduleRecords[r.ID] = r
		s.UpdatedAt = now
		return r.snapshot(), nil
	})
}

func (m *MemoryBackend) execution(owner ScheduleOwner, now time.Time) (*ScheduleRun, error) {
	if m.schedules[owner.ScheduleID] == nil {
		return nil, ErrNotFound
	}
	r := m.live[owner.RunID]
	if r == nil || r.Owner() != owner || !r.LockedUntil.After(now) {
		return nil, ErrFencingMismatch
	}
	return r, nil
}

func (m *MemoryBackend) HeartbeatScheduleRun(ctx context.Context, owner ScheduleOwner, lease time.Duration) error {
	lease, err := NormalizeLease(lease)
	if err != nil {
		return err
	}
	_, err = locked(m, ctx, func(now time.Time) (struct{}, error) {
		r, err := m.execution(owner, now)
		if err != nil {
			return struct{}{}, err
		}
		if until := now.Add(lease); !ValidInstant(until) {
			return struct{}{}, ErrInvalidArgument
		} else if until.After(*r.LockedUntil) {
			r.LockedUntil = &until
		}
		return struct{}{}, nil
	})
	return err
}

func (m *MemoryBackend) finishExecution(r *ScheduleRun, status ScheduleRunStatus, summary, message string, now time.Time) {
	delete(m.live, r.ID)
	m.finishedSchedules.set(r.ID, now)
	dur := max(int64(0), now.Sub(r.StartedAt).Milliseconds())
	r.Status, r.Summary, r.ErrorMessage = status, summary, message
	r.LockedUntil, r.FinishedAt, r.DurationMs = nil, &now, &dur
	s := m.schedules[r.ScheduleID]
	if s.RunningRunID == r.ID {
		s.RunningRunID = ""
	}
	s.LastRunAt, s.LastDurationMs, s.LastStatus = &now, &dur, status
	s.LastSummary, s.LastError, s.UpdatedAt = summary, message, now
	switch status {
	case ScheduleRunFailed:
		s.ConsecutiveFailures++
	case ScheduleRunCompleted:
		s.ConsecutiveFailures = 0
	}
	m.trimSchedule(s.ID)
}

func (m *MemoryBackend) FinishScheduleRun(ctx context.Context, owner ScheduleOwner, status ScheduleRunStatus, summary, message string) (ScheduleRun, error) {
	return locked(m, ctx, func(now time.Time) (ScheduleRun, error) {
		r, err := m.execution(owner, now)
		if err != nil {
			return ScheduleRun{}, err
		}
		if status != ScheduleRunCompleted && status != ScheduleRunFailed && status != ScheduleRunSkipped {
			return ScheduleRun{}, ErrInvalidArgument
		}
		m.finishExecution(r, status, summary, message, now)
		return r.snapshot(), nil
	})
}

func (m *MemoryBackend) RescueScheduleLeases(ctx context.Context) ([]string, error) {
	return locked(m, ctx, func(now time.Time) ([]string, error) {
		out := []string{}
		for id, r := range m.live {
			if !r.LockedUntil.After(now) {
				m.finishExecution(r, ScheduleRunFailed, "", "lease_expired", now)
				out = append(out, id)
			}
		}
		slices.Sort(out)
		return out, nil
	})
}

func (m *MemoryBackend) ListScheduleRuns(ctx context.Context, id string, p Page) ([]ScheduleRun, error) {
	p, err := p.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(time.Time) ([]ScheduleRun, error) {
		if m.schedules[id] == nil {
			return nil, ErrNotFound
		}
		return pageRows(slices.Collect(maps.Values(m.history[id])), p, func(r *ScheduleRun) (time.Time, string) { return r.StartedAt, r.ID }, ScheduleRun.snapshot), nil
	})
}

type memoryLeader struct {
	guard LeaderGuard
	lost  chan struct{}
}

func (g *memoryLeader) lose() {
	if g.lost != nil {
		close(g.lost)
		g.lost = nil
	}
}

func (m *MemoryBackend) ownsLeader(proof LeaderGuard, now time.Time) bool {
	g := m.leaders[proof.LockName]
	if g == nil || g.lost == nil {
		return false
	}
	if !g.guard.ExpiresAt.After(now) {
		g.lose()
		return false
	}
	return g.guard.Generation == proof.Generation && g.guard.HolderID == proof.HolderID
}

func (m *MemoryBackend) TryAcquire(ctx context.Context, name, holder string, ttl time.Duration) (*LeaderGuard, error) {
	if !validName(name) || !validName(holder) || ttl < time.Millisecond {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (*LeaderGuard, error) {
		if !ValidInstant(now.Add(ttl)) {
			return nil, ErrInvalidArgument
		}
		old := m.leaders[name]
		generation := int64(1)
		if old != nil {
			if m.ownsLeader(old.guard, now) {
				return nil, nil
			}
			if old.guard.Generation == math.MaxInt64 {
				return nil, ErrInvalidTransition
			}
			generation = old.guard.Generation + 1
		}
		ch := make(chan struct{})
		g := LeaderGuard{LockName: name, HolderID: holder, Generation: generation, ExpiresAt: instant(now.Add(ttl)), LostSignal: ch}
		m.leaders[name] = &memoryLeader{guard: g, lost: ch}
		return &g, nil
	})
}

func (m *MemoryBackend) Renew(ctx context.Context, guard LeaderGuard, ttl time.Duration) (*LeaderGuard, error) {
	if ttl < time.Millisecond {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (*LeaderGuard, error) {
		if !m.ownsLeader(guard, now) {
			return nil, nil
		}
		g := m.leaders[guard.LockName]
		until := instant(now.Add(ttl))
		if !ValidInstant(until) {
			return nil, ErrInvalidArgument
		}
		if until.After(g.guard.ExpiresAt) {
			g.guard.ExpiresAt = until
		}
		return clonePtr(&g.guard), nil
	})
}

func (m *MemoryBackend) Release(ctx context.Context, guard LeaderGuard) (bool, error) {
	return locked(m, ctx, func(now time.Time) (bool, error) {
		if !m.ownsLeader(guard, now) {
			return false, nil
		}
		m.leaders[guard.LockName].lose()
		return true, nil
	})
}
