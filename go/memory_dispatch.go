package jobloom

import (
	"context"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/mudssky/jobloom/go/internal/claimstats"
)

func compareDue(a, b PageCursor) int {
	if c := a.Time.Compare(b.Time); c != 0 {
		return c
	}
	return strings.Compare(a.ID, b.ID)
}

// Maintain the time/ID order at mutation time. Discovery is a binary seek
// plus at most one bounded page, even with a large future-only inventory.
func (m *MemoryBackend) removeDue(s *ScheduleState) {
	if s.NextRunAt == nil {
		return
	}
	i, ok := slices.BinarySearchFunc(m.dueSchedules, PageCursor{Time: *s.NextRunAt, ID: s.ID}, compareDue)
	if ok {
		m.dueSchedules = slices.Delete(m.dueSchedules, i, i+1)
	}
}
func (m *MemoryBackend) addDue(s *ScheduleState) {
	if s.Deleted || !s.Enabled || s.Paused || s.NextRunAt == nil {
		return
	}
	item := PageCursor{Time: *s.NextRunAt, ID: s.ID}
	i, ok := slices.BinarySearchFunc(m.dueSchedules, item, compareDue)
	if !ok {
		m.dueSchedules = slices.Insert(m.dueSchedules, i, item)
	}
}

// ListDueSchedules reads one indexed private scheduler page.
func (m *MemoryBackend) ListDueSchedules(ctx context.Context, f DueScheduleFilter) ([]ScheduleState, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(now time.Time) ([]ScheduleState, error) {
		start := 0
		if f.After != nil {
			i, ok := slices.BinarySearchFunc(m.dueSchedules, *f.After, compareDue)
			start = i
			if ok {
				start++
			}
		}
		rows := make([]ScheduleState, 0, f.Limit)
		for _, item := range m.dueSchedules[start:] {
			if len(rows) >= f.Limit || item.Time.After(f.Cutoff) || item.Time.After(now) {
				break
			}
			rows = append(rows, m.schedules[item.ID].snapshot())
		}
		if d := claimstats.DueFrom(ctx); d != nil {
			d.Rows, d.Seeks = len(rows), 1
		}
		return rows, nil
	})
}

// DeclareSchedule conditionally writes a fresh Enqueue calendar cursor.
func (m *MemoryBackend) DeclareSchedule(ctx context.Context, d ScheduleDeclaration, next time.Time) (ScheduleState, error) {
	d, err := d.Normalize()
	if err != nil || !exactInstant(next) {
		return ScheduleState{}, ErrInvalidArgument
	}
	if m.mode == BackendModeRedisMemoryFallback {
		return ScheduleState{}, ErrInvalidTransition
	}
	return locked(m, ctx, func(now time.Time) (ScheduleState, error) {
		id := d.Definition.ID
		s := m.schedules[id]
		if !next.After(now) || d.ExpectedRevision >= math.MaxInt32 || s == nil && d.ExpectedRevision != 0 ||
			s != nil && (s.Kind != ScheduleEnqueue || s.Revision != d.ExpectedRevision || s.LastScheduledFor != nil && !next.After(*s.LastScheduledFor)) {
			return ScheduleState{}, ErrInvalidTransition
		}
		if s == nil {
			s = &ScheduleState{Kind: ScheduleEnqueue, Enabled: true}
			m.schedules[id] = s
		}
		m.removeDue(s)
		if s.Deleted {
			s.Enabled, s.Paused, s.Deleted = true, false, false
		}
		s.ScheduleDef, s.Target, s.Revision, s.UpdatedAt = d.Definition, &d.Target, d.ExpectedRevision+1, now
		t := instant(next)
		s.NextRunAt = &t
		m.addDue(s)
		return s.snapshot(), nil
	})
}

// SetSchedulePaused changes an exact Enqueue revision without moving its cursor.
func (m *MemoryBackend) SetSchedulePaused(ctx context.Context, id string, expected int64, paused bool) (ScheduleState, error) {
	return m.changeSchedule(ctx, id, expected, &paused)
}

// UnregisterSchedule retires a live definition, retaining kind and history.
func (m *MemoryBackend) UnregisterSchedule(ctx context.Context, id string, expected int64) (ScheduleState, error) {
	return m.changeSchedule(ctx, id, expected, nil)
}

func (m *MemoryBackend) changeSchedule(ctx context.Context, id string, expected int64, paused *bool) (ScheduleState, error) {
	if !validID(id) || expected <= 0 || expected > math.MaxInt32 {
		return ScheduleState{}, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (ScheduleState, error) {
		s := m.schedules[id]
		if s == nil {
			return ScheduleState{}, ErrNotFound
		}
		if s.Deleted || s.Revision != expected || paused != nil && s.Kind != ScheduleEnqueue {
			return ScheduleState{}, ErrInvalidTransition
		}
		if paused != nil && *paused == s.Paused {
			return s.snapshot(), nil
		}
		if paused == nil {
			for _, run := range m.live {
				if run.ScheduleID == id {
					return ScheduleState{}, ErrScheduleAlreadyRunning
				}
			}
		}
		if s.Revision >= math.MaxInt32 {
			return ScheduleState{}, ErrInvalidTransition
		}
		m.removeDue(s)
		if paused != nil {
			s.Paused = *paused
		} else {
			s.Deleted, s.RetiredOnce, s.Enabled, s.Paused = true, true, false, false
			s.Target, s.NextRunAt, s.RunningRunID = nil, nil, ""
		}
		s.Revision++
		s.UpdatedAt = now
		m.addDue(s)
		return s.snapshot(), nil
	})
}

// ListScheduleDefinitions includes a tombstone only on exact lookup.
func (m *MemoryBackend) ListScheduleDefinitions(ctx context.Context, id string) ([]ScheduleDefinition, error) {
	if id != "" && !validID(id) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) ([]ScheduleDefinition, error) {
		rows := []ScheduleDefinition{}
		if id != "" {
			if s := m.schedules[id]; s != nil {
				rows = append(rows, s.snapshot().Definition())
			}
			return rows, nil
		}
		for _, s := range m.schedules {
			if !s.Deleted {
				rows = append(rows, s.snapshot().Definition())
			}
		}
		slices.SortFunc(rows, func(a, b ScheduleDefinition) int { return strings.Compare(a.ID, b.ID) })
		return rows, nil
	})
}

func (m *MemoryBackend) forgetScheduleRun(r *ScheduleRun) {
	delete(m.history[r.ScheduleID], r.ID)
	delete(m.scheduleRecords, r.ID)
	m.finishedSchedules.remove(r.ID)
}

func (m *MemoryBackend) trimSchedule(id string) {
	if len(m.history[id]) <= m.historyLimit {
		return
	}
	var oldest *ScheduleRun
	n := 0
	for _, r := range m.history[id] {
		if r.FinishedAt == nil {
			continue
		}
		n++
		if oldest == nil || r.StartedAt.Before(oldest.StartedAt) || r.StartedAt.Equal(oldest.StartedAt) && r.ID < oldest.ID {
			oldest = r
		}
	}
	if n > m.historyLimit {
		m.forgetScheduleRun(oldest)
	}
}

func (m *MemoryBackend) jobStatus(id string) JobStatus {
	if j := m.jobs[id]; j != nil {
		return j.Status
	}
	return ""
}

func (m *MemoryBackend) delivery(r ScheduleRun) ScheduleDelivery {
	return ScheduleDelivery{ID: r.ID, ScheduleID: r.ScheduleID, Revision: r.ScheduleRevision, TriggerSource: r.TriggerSource,
		ScheduledFor: clonePtr(r.ScheduledFor), StartedAt: r.StartedAt, Outcome: r.DeliveryOutcome, JobID: r.JobID, JobStatus: m.jobStatus(r.JobID)}
}

// DispatchSchedule validates all proofs and conflicts before the first write.
func (m *MemoryBackend) DispatchSchedule(ctx context.Context, req ScheduleDispatch) (ScheduleDelivery, error) {
	if m.mode == BackendModeRedisMemoryFallback {
		return ScheduleDelivery{}, ErrInvalidTransition
	}
	if err := req.Validate(); err != nil {
		return ScheduleDelivery{}, err
	}
	return locked(m, ctx, func(now time.Time) (ScheduleDelivery, error) {
		var zero ScheduleDelivery
		s := m.schedules[req.ScheduleID]
		if s == nil {
			return zero, ErrNotFound
		}
		if err := req.Matches(*s, now); err != nil {
			return zero, err
		}
		id := newID("srun")
		if req.TriggerSource == TriggerManual {
			id = "srun_" + req.RequestID
		} else if s.Mode == ScheduleModeLeader && !m.ownsLeader(*req.Leader, now) {
			return zero, ErrFencingMismatch
		}
		if old := m.scheduleRecords[id]; old != nil {
			if req.TriggerSource != TriggerManual || old.TriggerSource != TriggerManual || old.ScheduleID != s.ID || old.ScheduleRevision != s.Revision {
				return zero, ErrAlreadyExists
			}
			return m.delivery(*old), nil
		}
		r := &ScheduleRun{ID: id, ScheduleID: s.ID, ScheduleRevision: s.Revision, InstanceID: req.InstanceID,
			TriggerSource: req.TriggerSource, StartedAt: now, ScheduledFor: clonePtr(req.ScheduledFor)}
		t := s.Target
		j := m.active[queueKey{t.Queue, t.DedupKey}]
		if j != nil {
			if j.RunID != "" || j.JobType != t.JobType || j.Expired(now) {
				return zero, ErrAlreadyExists
			}
			r.DeliveryOutcome = DispatchDeduplicated
		} else {
			j = m.insert(t.Request(), "", now)
			r.DeliveryOutcome = DispatchEnqueued
		}
		r.JobID = j.ID
		if req.TriggerSource == TriggerSchedule {
			m.removeDue(s)
			s.NextRunAt = clonePtr(req.NextRunAt)
			s.LastScheduledFor = clonePtr(req.ScheduledFor)
			m.addDue(s)
		}
		if m.history[s.ID] == nil {
			m.history[s.ID] = make(map[string]*ScheduleRun)
		}
		m.history[s.ID][id] = r
		m.scheduleRecords[id] = r
		m.finishExecution(r, ScheduleRunCompleted, "", "", now)
		return m.delivery(*r), nil
	})
}

// ListScheduleDeliveries joins retained receipts to the current Job status.
func (m *MemoryBackend) ListScheduleDeliveries(ctx context.Context, id string, p Page) ([]ScheduleDelivery, error) {
	p, err := p.Normalize()
	if err != nil || !validID(id) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) ([]ScheduleDelivery, error) {
		if m.schedules[id] == nil {
			return nil, ErrNotFound
		}
		var rows []*ScheduleDelivery
		for _, r := range m.history[id] {
			if r.DeliveryOutcome != "" {
				v := m.delivery(*r)
				rows = append(rows, &v)
			}
		}
		return pageRows(rows, p, func(d *ScheduleDelivery) (time.Time, string) { return d.StartedAt, d.ID }, func(v ScheduleDelivery) ScheduleDelivery { return v }), nil
	})
}

// SubmitRunWithFinish admits the complete Run with a detached immutable policy.
func (m *MemoryBackend) SubmitRunWithFinish(ctx context.Context, req SubmitRunRequest) (Run, error) {
	if req.OnFinish == nil {
		return Run{}, ErrInvalidArgument
	}
	return m.SubmitRun(ctx, req)
}

// Reopening at MaxInt64 is rejected before mutation. No admission can
// conflict here: finish templates cannot name a key or a caller receipt.
func (m *MemoryBackend) sealRun(r *Run, now time.Time) {
	p, ok := m.finishPolicies[r.ID]
	if !ok {
		return
	}
	r.TerminalGeneration++
	f, req := p.Seal(*r)
	if req != nil {
		f.JobID = m.insert(*req, "", now).ID
	}
	history := append(m.finishHistory[r.ID], f)
	m.finishHistory[r.ID] = history[max(0, len(history)-16):]
}

// ListRunFinishes never reconstructs a prior snapshot from current counts.
func (m *MemoryBackend) ListRunFinishes(ctx context.Context, id string) (RunFinishHistory, error) {
	if !validID(id) {
		return RunFinishHistory{}, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) (RunFinishHistory, error) {
		r := m.runs[id]
		if r == nil {
			return RunFinishHistory{}, ErrNotFound
		}
		rows := slices.Clone(m.finishHistory[id])
		slices.Reverse(rows)
		for i := range rows {
			rows[i].JobStatus = m.jobStatus(rows[i].JobID)
		}
		return RunFinishHistory{Finishes: rows, Truncated: r.TerminalGeneration > 16}, nil
	})
}
