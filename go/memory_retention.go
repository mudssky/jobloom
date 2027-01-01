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
	delete(m.steps, j.ID)
	delete(m.jobs, j.ID)
	if q := m.queues[j.Queue]; q != nil && len(q.resources) == 0 && q.delayed.Len() == 0 {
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
	return m.cleanup(ctx, p, nil)
}

// CleanupGuarded requires the independent maintenance generation for every pass.
func (m *MemoryBackend) CleanupGuarded(ctx context.Context, p RetentionPolicy, guard LeaderGuard) (CleanupReport, error) {
	return m.cleanup(ctx, p, &guard)
}

func (m *MemoryBackend) cleanup(ctx context.Context, p RetentionPolicy, guard *LeaderGuard) (CleanupReport, error) {
	p, err := p.Normalize()
	if err != nil {
		return CleanupReport{}, err
	}
	return locked(m, ctx, func(now time.Time) (CleanupReport, error) {
		var report CleanupReport
		current := m.leaders[MaintenanceLock]
		if guard == nil && current != nil && m.ownsLeader(current.guard, now) ||
			guard != nil && (guard.LockName != MaintenanceLock || !m.ownsLeader(*guard, now)) {
			return report, ErrFencingMismatch
		}
		// The heap, registration and heartbeat updates share this lock.
		// No previously observed Worker ID is carried across passes.
		if p.Workers > 0 {
			cutoff := now.Add(-p.Workers)
			for range p.Limit {
				id := m.workerExpiry.due(cutoff)
				if id == "" {
					break
				}
				w := m.workers[id]
				m.workerExpiry.remove(id)
				if w == nil {
					continue
				}
				if w.ExpiresAt.After(cutoff) {
					m.workerExpiry.set(id, w.ExpiresAt)
					continue
				}
				delete(m.workers, id)
				report.Workers++
			}
		}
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
				delete(m.finishPolicies, r.ID)
				delete(m.finishHistory, r.ID)
				report.Jobs += count
				return remove
			})
		}
		if p.ScheduleRuns > 0 {
			cutoff := now.Add(-p.ScheduleRuns)
			for range p.Limit {
				id := m.finishedSchedules.due(cutoff)
				if id == "" {
					break
				}
				r := m.scheduleRecords[id]
				if r == nil || r.Status == ScheduleRunRunning || !elapsed(r.FinishedAt, now, p.ScheduleRuns) {
					break
				}
				m.forgetScheduleRun(r)
				report.ScheduleRuns++
			}
		}
		return report, nil
	})
}
