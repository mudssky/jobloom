package jobloom

import (
	"context"
	"encoding/json"
	"time"

	"github.com/mudssky/jobloom/go/internal/stepwire"
)

// At most 32 entries; keeping a single ordered slice avoids a second
// index to synchronize and lets ordinary Jobs allocate nothing.
type memoryStep struct {
	JobStep
	key, raw string
}

func (m *MemoryBackend) stepOwner(p StepProof, now time.Time) (*Attempt, error) {
	j, err := m.owned(p.JobID, p.AttemptID, p.FencingToken, now)
	if err != nil {
		return nil, err
	}
	a := m.latest(j)
	if a.ID != p.AttemptID || a.JobID != p.JobID || a.Status != AttemptStatusRunning || a.FencingToken != p.FencingToken ||
		a.ExecutionDeadline != nil && !a.ExecutionDeadline.After(now) {
		return nil, ErrFencingMismatch
	}
	return a, nil
}

// LoadStep reads the exact private JSON and records the first later use
// in this Attempt, without extending its lease.
func (m *MemoryBackend) LoadStep(ctx context.Context, p StepProof, key string) (json.RawMessage, error) {
	if m.mode == BackendModeRedisMemoryFallback {
		return nil, ErrBackendUnavailable
	}
	if !stepwire.ValidKey(key) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (json.RawMessage, error) {
		a, err := m.stepOwner(p, now)
		if err != nil {
			return nil, err
		}
		rows := m.steps[p.JobID]
		for i := range rows {
			r := &rows[i]
			if r.key != key {
				continue
			}
			if !stepwire.ValidResult([]byte(r.raw)) || len(r.raw) != r.SizeBytes || a.AttemptNo < max(r.CommittedAttempt, r.ReusedAttempt) {
				return nil, ErrInvalidTransition
			}
			if a.AttemptNo > max(r.CommittedAttempt, r.ReusedAttempt) {
				r.ReusedAttempt, r.ReusedAt = a.AttemptNo, &now
			}
			return json.RawMessage(r.raw), nil
		}
		return nil, nil
	})
}

// CommitStep installs one immutable result under the same lock as ownership,
// idempotency and aggregate capacity checks.
func (m *MemoryBackend) CommitStep(ctx context.Context, p StepProof, key string, result json.RawMessage, label string) error {
	if m.mode == BackendModeRedisMemoryFallback {
		return ErrBackendUnavailable
	}
	if !stepwire.ValidKey(key) || !ValidStepLabel(key, label) || !stepwire.ValidResult(result) {
		return ErrInvalidArgument
	}
	_, err := locked(m, ctx, func(now time.Time) (struct{}, error) {
		var zero struct{}
		a, err := m.stepOwner(p, now)
		if err != nil {
			return zero, err
		}
		rows := m.steps[p.JobID]
		used := len(result)
		for _, r := range rows {
			if r.key == key {
				if r.raw != string(result) || r.Label != label {
					return zero, ErrInvalidTransition
				}
				return zero, nil
			}
			used += r.SizeBytes
		}
		if len(rows) >= stepwire.MaxCount || used > stepwire.MaxTotal {
			return zero, ErrInvalidTransition
		}
		if m.steps == nil {
			m.steps = make(map[string][]memoryStep)
		}
		m.steps[p.JobID] = append(rows, memoryStep{key: key, raw: string(result), JobStep: JobStep{
			Ordinal: len(rows) + 1, Label: label, SizeBytes: len(result), CommittedAttempt: a.AttemptNo, CommittedAt: now,
		}})
		return zero, nil
	})
	return err
}

// ListJobSteps snapshots only the timeline, never the private identity or bytes.
func (m *MemoryBackend) ListJobSteps(ctx context.Context, id string) (JobSteps, error) {
	if m.mode == BackendModeRedisMemoryFallback {
		return JobSteps{}, ErrBackendUnavailable
	}
	return locked(m, ctx, func(time.Time) (JobSteps, error) {
		out := JobSteps{JobID: id, Present: m.jobs[id] != nil, Steps: []JobStep{}}
		for _, r := range m.steps[id] {
			v := r.JobStep
			if v.ReusedAt != nil {
				t := *v.ReusedAt
				v.ReusedAt = &t
			}
			out.Steps = append(out.Steps, v)
		}
		return out, nil
	})
}
