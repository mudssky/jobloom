package jobloom

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/mudssky/jobloom/go/internal/stepwire"
)

func stepDTO(r JobStep, label string) map[string]any {
	out := map[string]any{
		"ordinal": r.Ordinal, "label": nil, "size_bytes": r.SizeBytes,
		"committed_attempt": strconv.FormatInt(r.CommittedAttempt, 10), "committed_at": stamp(r.CommittedAt),
		"reused_attempt": nil, "reused_at": nil,
	}
	if label != "" {
		out["label"] = label
	}
	if r.ReusedAt != nil {
		out["reused_attempt"], out["reused_at"] = strconv.FormatInt(r.ReusedAttempt, 10), stamp(*r.ReusedAt)
	}
	return out
}

// MarshalJSON hides labels outside an explicitly reviewed HTTP mount.
func (r JobStep) MarshalJSON() ([]byte, error) { return json.Marshal(stepDTO(r, "")) }

// MarshalJSON emits the same closed envelope as an unprivileged mount.
func (v JobSteps) MarshalJSON() ([]byte, error) {
	if v.Steps == nil {
		v.Steps = []JobStep{}
	}
	return json.Marshal(map[string]any{"job_id": v.JobID, "present": v.Present, "steps": v.Steps})
}

func (o *ops) listJobSteps(r *http.Request) (any, error) {
	reader, ok := o.reader.(StepReader)
	if !ok {
		return nil, ErrNotFound
	}
	id := r.PathValue("id")
	v, err := reader.ListJobSteps(r.Context(), id)
	if err != nil {
		return nil, err
	}
	if v.JobID != id || len(v.Steps) > stepwire.MaxCount || !v.Present && len(v.Steps) != 0 {
		return nil, ErrInternal
	}
	steps := make([]map[string]any, len(v.Steps))
	total := 0
	for i, row := range v.Steps {
		if row.Ordinal != i+1 || row.SizeBytes < 1 || row.SizeBytes > stepwire.MaxBytes ||
			row.CommittedAttempt <= 0 || !ValidInstant(row.CommittedAt) ||
			row.ReusedAt == nil && row.ReusedAttempt != 0 ||
			row.ReusedAt != nil && (row.ReusedAttempt <= row.CommittedAttempt || !ValidInstant(*row.ReusedAt)) {
			return nil, ErrInternal
		}
		total += row.SizeBytes
		steps[i] = stepDTO(row, o.label(row.Label))
	}
	if total > stepwire.MaxTotal {
		return nil, ErrInternal
	}
	return map[string]any{"job_id": id, "present": v.Present, "steps": steps}, nil
}
