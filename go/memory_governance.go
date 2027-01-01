package jobloom

import (
	"context"
	"time"
)

// PauseQueue prevents new starts on queue.
func (m *MemoryBackend) PauseQueue(ctx context.Context, queue string) (QueuePauseState, error) {
	return m.setPause(ctx, queue, "", false, true)
}

// ResumeQueue removes only the queue-wide restriction.
func (m *MemoryBackend) ResumeQueue(ctx context.Context, queue string) (QueuePauseState, error) {
	return m.setPause(ctx, queue, "", false, false)
}

// PauseJobType prevents new starts of one type within queue.
func (m *MemoryBackend) PauseJobType(ctx context.Context, queue, jobType string) (QueuePauseState, error) {
	return m.setPause(ctx, queue, jobType, true, true)
}

// ResumeJobType removes only this queue-local type pause.
func (m *MemoryBackend) ResumeJobType(ctx context.Context, queue, jobType string) (QueuePauseState, error) {
	return m.setPause(ctx, queue, jobType, true, false)
}

func (m *MemoryBackend) setPause(ctx context.Context, queue, typ string, typed, paused bool) (QueuePauseState, error) {
	if !validName(queue) || typed && !validName(typ) {
		return QueuePauseState{}, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (QueuePauseState, error) {
		key := queueKey{queue, typ}
		if !paused {
			delete(m.pauses, key)
		} else if m.pauses[key] == nil {
			m.pauses[key] = &QueuePause{ID: newID("pause"), Queue: queue, JobType: typ, PausedAt: now}
		}
		return QueuePauseState{Queue: queue, JobType: typ, Paused: paused}, nil
	})
}

// ListQueuePauses returns active pauses newest first.
func (m *MemoryBackend) ListQueuePauses(ctx context.Context, f QueuePauseFilter) ([]QueuePause, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(time.Time) ([]QueuePause, error) {
		var rows []*QueuePause
		for _, p := range m.pauses {
			if f.Queue == "" || f.Queue == p.Queue {
				rows = append(rows, p)
			}
		}
		return pageRows(rows, f.Page, func(p *QueuePause) (time.Time, string) { return p.PausedAt, p.ID }, func(p QueuePause) QueuePause { return p }), nil
	})
}

// CooldownResource extends a configured resource's explicit gate under the claim lock.
func (m *MemoryBackend) CooldownResource(ctx context.Context, key string, delay time.Duration) (time.Time, error) {
	if !validName(key) || !ValidGovernanceDelay(delay) {
		return time.Time{}, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (time.Time, error) {
		rl := m.resourceLimits[key]
		if rl == nil {
			return time.Time{}, ErrNotFound
		}
		until := now.Add(delay)
		if !ValidInstant(until) {
			return time.Time{}, ErrInvalidArgument
		}
		if rl.CooldownUntil == nil || until.After(*rl.CooldownUntil) {
			rl.CooldownUntil, rl.UpdatedAt = &until, now
		}
		return *rl.CooldownUntil, nil
	})
}

// GetJobByDedupKey returns a snapshot of the active binding or nil.
func (m *MemoryBackend) GetJobByDedupKey(ctx context.Context, queue, key string) (*Job, error) {
	if !validName(queue) || !validName(key) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) (*Job, error) {
		j := m.active[queueKey{queue, key}]
		if j == nil {
			return nil, nil
		}
		copy := j.snapshot()
		return &copy, nil
	})
}

// CancelByDedupKey revokes only the exact observed ownership tuple.
func (m *MemoryBackend) CancelByDedupKey(ctx context.Context, queue, key, id string, token int64) (Job, error) {
	if !validName(queue) || !validName(key) || !validID(id) || token < 0 {
		return Job{}, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (Job, error) {
		j := m.active[queueKey{queue, key}]
		if j == nil {
			return Job{}, ErrNotFound
		}
		if j.ID != id || j.FencingToken != token || j.FinishedAt != nil {
			return Job{}, ErrInvalidTransition
		}
		m.cancel(j, now)
		return j.snapshot(), nil
	})
}

// PreviewDeadJobs filters standalone deaths before applying the page.
func (m *MemoryBackend) PreviewDeadJobs(ctx context.Context, f DeadJobFilter) ([]DeadJob, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(time.Time) ([]DeadJob, error) {
		var rows []*DeadJob
		for _, j := range m.jobs {
			if j.Status != JobStatusDead || j.RunID != "" ||
				f.Queue != "" && j.Queue != f.Queue || f.JobType != "" && j.JobType != f.JobType ||
				f.ErrorCode != "" && j.LastErrorCode != f.ErrorCode ||
				f.FinishedFrom != nil && j.FinishedAt.Before(*f.FinishedFrom) ||
				f.FinishedBefore != nil && !j.FinishedAt.Before(*f.FinishedBefore) {
				continue
			}
			rows = append(rows, &DeadJob{ID: j.ID, Queue: j.Queue, JobType: j.JobType,
				FinishedAt: *j.FinishedAt, FencingToken: j.FencingToken, LastErrorCode: j.LastErrorCode})
		}
		return pageRows(rows, f.Page, func(j *DeadJob) (time.Time, string) { return j.FinishedAt, j.ID }, func(j DeadJob) DeadJob { return j }), nil
	})
}

// ReplayDeadJobs validates once and conditionally reopens one death per lock.
func (m *MemoryBackend) ReplayDeadJobs(ctx context.Context, req ReplayRequest) ([]ReplayResult, error) {
	return req.Apply(ctx, func(ctx context.Context, t ReplayTarget) error {
		_, err := m.retryDead(ctx, t.ID, &t.FencingToken)
		return err
	})
}

// ExpireJobs settles a bounded due page, including members of paused Runs.
func (m *MemoryBackend) ExpireJobs(ctx context.Context, limit int) (int, error) {
	limit, err := NormalizeExpiryLimit(limit)
	if err != nil {
		return 0, err
	}
	return locked(m, ctx, func(now time.Time) (int, error) {
		count := 0
		for range limit {
			id := m.expiry.due(now)
			if id == "" {
				break
			}
			j := m.jobs[id]
			m.removeWaiting(j)
			j.LastErrorCode, j.LastErrorMessage = "job_expired", ""
			m.transition(j, JobStatusCancelled, now)
			count++
		}
		return count, nil
	})
}
