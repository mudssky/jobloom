package redis

import (
	"context"
	"encoding/json"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/stepwire"
)

// LoadStep can update reuse metadata, so it must not be sent with EVAL_RO.
// Disable all step capabilities on fallback handles, even while online:
// a later reconciliation cannot safely follow a changing local generation.
func (b *Backend) LoadStep(ctx context.Context, p jl.StepProof, key string) (json.RawMessage, error) {
	if b.local != nil {
		return nil, jl.ErrBackendUnavailable
	}
	if !stepwire.ValidKey(key) {
		return nil, jl.ErrInvalidArgument
	}
	params := owner(p.JobID, p.AttemptID, p.FencingToken)
	params["step_key"] = key
	var result *string
	if err := b.dispatch(ctx, "load_step", params, &result); err != nil || result == nil {
		return nil, err
	}
	raw := json.RawMessage(*result)
	if !stepwire.ValidResult(raw) {
		return nil, jl.ErrInvalidTransition
	}
	return raw, nil
}

// CommitStep sends the JSON text as a string; Lua must not re-encode it.
func (b *Backend) CommitStep(ctx context.Context, p jl.StepProof, key string, result json.RawMessage, label string) error {
	if b.local != nil {
		return jl.ErrBackendUnavailable
	}
	if !stepwire.ValidKey(key) || !jl.ValidStepLabel(key, label) || !stepwire.ValidResult(result) {
		return jl.ErrInvalidArgument
	}
	params := owner(p.JobID, p.AttemptID, p.FencingToken)
	params["step_key"], params["result_json"] = key, string(result)
	if label != "" {
		params["label"] = label
	}
	return b.acknowledge(ctx, "commit_step", params)
}

// ListJobSteps receives only the public columns from one script snapshot.
func (b *Backend) ListJobSteps(ctx context.Context, id string) (jl.JobSteps, error) {
	if b.local != nil {
		return jl.JobSteps{}, jl.ErrBackendUnavailable
	}
	var rows []struct {
		Ordinal          int    `json:"ordinal"`
		Label            string `json:"label"`
		SizeBytes        int    `json:"size_bytes"`
		CommittedAttempt int64  `json:"committed_attempt,string"`
		CommittedAt      stamp  `json:"committed_at"`
		ReusedAttempt    int64  `json:"reused_attempt,string"`
		ReusedAt         *stamp `json:"reused_at"`
	}
	if err := b.dispatch(ctx, "list_job_steps", args{"job_id": id}, &rows); err != nil {
		return jl.JobSteps{}, err
	}
	out := jl.JobSteps{JobID: id, Present: rows != nil, Steps: make([]jl.JobStep, len(rows))}
	for i, r := range rows {
		out.Steps[i] = jl.JobStep{Ordinal: r.Ordinal, Label: r.Label, SizeBytes: r.SizeBytes,
			CommittedAttempt: r.CommittedAttempt, CommittedAt: r.CommittedAt.Time, ReusedAttempt: r.ReusedAttempt, ReusedAt: r.ReusedAt.ptr()}
	}
	return out, nil
}
