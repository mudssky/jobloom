package jobloom

import (
	"context"
	"time"
)

// Keep one pointer per deletion unit. Freeze the tail while scanning, so
// continuous arrivals cannot indefinitely postpone a previously protected
// row. No claim-time sweep or append on repeated DLQ replay is necessary.
type sweep[T any] struct {
	current, next []*T
}

func (s *sweep[T]) add(row *T) { s.next = append(s.next, row) }

type disposition int

const (
	keep disposition = iota
	remove
	deferGroup
)

func (s *sweep[T]) pass(limit int, visit func(*T) disposition) int {
	if len(s.current) == 0 {
		s.current, s.next = s.next, nil
	}
	removed := 0
	for left := 64; left > 0 && len(s.current) > 0 && removed < limit; left-- {
		row := s.current[0]
		switch visit(row) {
		case deferGroup:
			return removed
		case keep:
			s.add(row)
		case remove:
			removed++
		}
		s.current[0] = nil
		s.current = s.current[1:]
	}
	return removed
}

func elapsed(at *time.Time, now time.Time, window time.Duration) bool {
	return at != nil && window > 0 && !at.After(now.Add(-window))
}

func (p RetentionPolicy) eligible(j *Job, now time.Time, parent *time.Time) bool {
	if j.FinishedAt == nil || j.ActiveAttemptID != "" || j.LockedUntil != nil || j.LockedBy != "" {
		return false
	}
	at := j.FinishedAt
	if parent != nil && parent.After(*at) {
		at = parent
	}
	if j.SubmissionID != "" && !elapsed(at, now, p.Receipts) {
		return false
	}
	switch j.Status {
	case JobStatusDead:
		return elapsed(at, now, p.Dead)
	case JobStatusCompleted, JobStatusCancelled:
		return elapsed(at, now, p.Jobs)
	default:
		return false
	}
}

func (m *MemoryBackend) forget(j *Job) {
	// A different active job can already own this terminal job's key.
	if k := (queueKey{j.Queue, j.DedupKey}); m.active[k] == j {
		delete(m.active, k)
	}
	if k := (queueKey{j.Queue, j.SubmissionID}); m.receipts[k] == j {
		delete(m.receipts, k)
	}
	delete(m.attempts, j.ID)
	delete(m.jobs, j.ID)
	if len(m.queues[j.Queue]) == 0 {
		delete(m.queues, j.Queue)
	}
}

func (m *MemoryBackend) expiredGroup(r *Run, p RetentionPolicy, now time.Time) bool {
	var ok, dead, cancelled int64
	for _, j := range m.members[r.ID] {
		if m.jobs[j.ID] != j || j.RunID != r.ID || !p.eligible(j, now, r.FinishedAt) {
			return false
		}
		switch j.Status {
		case JobStatusCompleted:
			ok++
		case JobStatusDead:
			dead++
		case JobStatusCancelled:
			cancelled++
		}
	}
	return r.CompletedItems == ok && r.FailedItems == dead && r.CancelledItems == cancelled
}

// Cleanup rechecks eligibility and removes whole groups while holding the
// same guard as claim, retry and cancellation.
func (m *MemoryBackend) Cleanup(ctx context.Context, p RetentionPolicy) (CleanupReport, error) {
	p, err := p.Normalize()
	if err != nil {
		return CleanupReport{}, err
	}
	return locked(m, ctx, func(now time.Time) (CleanupReport, error) {
		var report CleanupReport
		if p.Jobs > 0 || p.Dead > 0 {
			report.Jobs = m.standaloneSweep.pass(p.Limit, func(j *Job) disposition {
				if j.RunID != "" || !p.eligible(j, now, nil) {
					return keep
				}
				m.forget(j)
				return remove
			})
		}
		if p.Jobs > 0 {
			budget := 1024
			report.Runs = m.runSweep.pass(p.Limit, func(r *Run) disposition {
				count := len(m.members[r.ID])
				if count < 1 || count > 1024 || int64(count) != r.TotalItems || r.RunningItems != 0 ||
					!elapsed(r.FinishedAt, now, p.Jobs) {
					return keep
				}
				switch r.Status {
				case RunStatusCompleted, RunStatusCancelled, RunStatusPartialFailed, RunStatusFailed:
				default:
					return keep
				}
				if count > budget {
					return deferGroup
				}
				budget -= count
				if !m.expiredGroup(r, p, now) {
					return keep
				}
				for _, j := range m.members[r.ID] {
					m.forget(j)
				}
				delete(m.members, r.ID)
				delete(m.runs, r.ID)
				report.Jobs += count
				return remove
			})
		}
		if p.ScheduleRuns > 0 {
			report.ScheduleRuns = m.historySweep.pass(p.Limit, func(r *ScheduleRun) disposition {
				if r.Status == ScheduleRunRunning || m.live[r.ID] != nil || r.LockedUntil != nil ||
					m.schedules[r.ScheduleID].RunningRunID == r.ID || !elapsed(r.FinishedAt, now, p.ScheduleRuns) {
					return keep
				}
				delete(m.history[r.ScheduleID], r.ID)
				return remove
			})
		}
		return report, nil
	})
}
