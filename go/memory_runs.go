package jobloom

import (
	"bytes"
	"context"
	"time"

	"github.com/mudssky/jobloom/go/internal/runstate"
)

// transition updates secondary indexes and batch counters once, under the
// same lock as the Job/Attempt state change. No scan of unrelated jobs.
func (m *MemoryBackend) transition(j *Job, status JobStatus, now time.Time) {
	previous := j.Status
	j.Status, j.UpdatedAt = status, now
	switch status {
	case JobStatusPending, JobStatusRetryWait:
		m.push(j, now)
	case JobStatusCompleted, JobStatusCancelled, JobStatusDead:
		j.FinishedAt = &now
		if j.DedupKey != "" {
			delete(m.active, queueKey{j.Queue, j.DedupKey})
		}
	}
	if j.RunID == "" {
		return
	}
	r := m.runs[j.RunID]
	p := runstate.Transition(runstate.Progress[RunStatus]{
		Status: r.Status, StartedAt: r.StartedAt, Total: r.TotalItems,
		Running: r.RunningItems, Completed: r.CompletedItems, Failed: r.FailedItems, Cancelled: r.CancelledItems,
		ControlCancelled: r.ControlStatus == RunControlCancelled,
	}, previous, status, &now)
	r.RunningItems, r.CompletedItems = p.Running, p.Completed
	r.FailedItems, r.CancelledItems = p.Failed, p.Cancelled
	r.Status, r.UpdatedAt = p.Status, now
	r.StartedAt, r.FinishedAt = p.StartedAt, p.FinishedAt
	if p.FinishedAt != nil {
		m.sealRun(r, now)
	}
}

func (m *MemoryBackend) SubmitRun(ctx context.Context, req SubmitRunRequest) (Run, error) {
	if req.OnFinish != nil && m.mode == BackendModeRedisMemoryFallback {
		return Run{}, ErrInvalidTransition
	}
	req, err := req.Normalize()
	if err != nil {
		return Run{}, err
	}
	return locked(m, ctx, func(now time.Time) (Run, error) {
		return m.insertRun(req, "", "", "", now)
	})
}

// No membership changes are visible until every input has passed validation.
func (m *MemoryBackend) insertRun(req SubmitRunRequest, parent, kind, reason string, now time.Time) (Run, error) {
	if len(req.Items) == 0 {
		return Run{}, ErrInvalidArgument
	}
	for _, item := range req.Items {
		if !item.Request(req).ValidAdmissionTime(now) {
			if parent != "" {
				return Run{}, ErrInvalidTransition
			}
			return Run{}, ErrInvalidArgument
		}
		if m.active[queueKey{req.Queue, item.DedupKey}] != nil {
			return Run{}, ErrAlreadyExists
		}
	}
	r := &Run{
		ID: newID("run"), TaskType: req.TaskType, Queue: req.Queue,
		Status: RunStatusPending, ControlStatus: RunControlActive,
		ParentRunID: parent, RerunKind: kind, RerunReason: reason, Metadata: bytes.Clone(req.Metadata),
		RunConcurrency: req.RunConcurrency, TotalItems: int64(len(req.Items)), CreatedAt: now, UpdatedAt: now,
	}
	m.runs[r.ID] = r
	if req.OnFinish != nil {
		m.finishPolicies[r.ID] = *req.OnFinish
	}
	m.runSweep.add(r)
	for _, item := range req.Items {
		m.insert(item.Request(req), r.ID, now)
	}
	return r.snapshot(), nil
}

func (m *MemoryBackend) GetRun(ctx context.Context, id string) (Run, error) {
	return locked(m, ctx, func(time.Time) (Run, error) {
		r := m.runs[id]
		if r == nil {
			return Run{}, ErrNotFound
		}
		return r.snapshot(), nil
	})
}

func (m *MemoryBackend) ListRuns(ctx context.Context, f RunFilter) ([]Run, error) {
	p, err := f.Page.Normalize()
	if err != nil || f.Status != "" && !f.Status.Valid() {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) ([]Run, error) {
		var rows []*Run
		for _, r := range m.runs {
			if f.Status == "" || f.Status == r.Status {
				rows = append(rows, r)
			}
		}
		return pageRows(rows, p, func(r *Run) (time.Time, string) { return r.CreatedAt, r.ID }, Run.snapshot), nil
	})
}

func (m *MemoryBackend) PauseRun(ctx context.Context, id string) (Run, error) {
	return m.control(ctx, id, RunControlPaused)
}
func (m *MemoryBackend) ResumeRun(ctx context.Context, id string) (Run, error) {
	return m.control(ctx, id, RunControlActive)
}
func (m *MemoryBackend) CancelRun(ctx context.Context, id string) (Run, error) {
	return m.control(ctx, id, RunControlCancelled)
}

func (m *MemoryBackend) control(ctx context.Context, id string, target RunControlStatus) (Run, error) {
	return locked(m, ctx, func(now time.Time) (Run, error) {
		r := m.runs[id]
		if r == nil {
			return Run{}, ErrNotFound
		}
		if r.FinishedAt != nil || r.ControlStatus == target {
			return Run{}, ErrInvalidTransition
		}
		r.ControlStatus, r.UpdatedAt = target, now
		if target == RunControlCancelled {
			for _, j := range m.members[id] {
				if j.FinishedAt == nil {
					m.cancel(j, now)
				}
			}
		}
		return r.snapshot(), nil
	})
}

func (m *MemoryBackend) RerunFailed(ctx context.Context, id, reason string) (Run, error) {
	return m.copyRun(ctx, id, "failed", reason)
}
func (m *MemoryBackend) CloneRun(ctx context.Context, id, reason string) (Run, error) {
	return m.copyRun(ctx, id, "clone", reason)
}

func (m *MemoryBackend) copyRun(ctx context.Context, id, kind, reason string) (Run, error) {
	return locked(m, ctx, func(now time.Time) (Run, error) {
		r := m.runs[id]
		if r == nil {
			return Run{}, ErrNotFound
		}
		req := SubmitRunRequest{Queue: r.Queue, TaskType: r.TaskType, RunConcurrency: r.RunConcurrency, Metadata: r.Metadata}
		for _, j := range m.members[id] {
			if kind == "failed" && j.Status != JobStatusDead {
				continue
			}
			req.MaxAttempts = j.MaxAttempts
			req.Items = append(req.Items, SubmitRunItem{
				Payload: j.Payload, Priority: j.Priority, ItemKey: j.ItemKey, DedupKey: j.DedupKey,
				ConcurrencyKey: j.ConcurrencyKey, TraceParent: j.TraceParent, CacheKey: j.CacheKey, ExecutionTimeout: j.ExecutionTimeout, ExpiresAt: j.ExpiresAt,
			})
		}
		return m.insertRun(req, id, kind, reason, now)
	})
}
