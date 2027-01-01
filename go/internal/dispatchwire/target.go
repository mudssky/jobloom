// Package dispatchwire implements the private snake_case SQL/Lua encoding.
// It must never be used for public projections.
package dispatchwire

import (
	"encoding/json"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

// Target stores the supplier's JSON text, not a decoded map or float.
type Target struct {
	Queue          string         `json:"queue"`
	JobType        string         `json:"job_type"`
	Payload        string         `json:"payload_json"`
	DedupKey       string         `json:"dedup_key,omitempty"`
	ConcurrencyKey string         `json:"concurrency_key,omitempty"`
	When           []jl.RunStatus `json:"when,omitempty"`
}

// Encode expects an already normalized template.
func Encode(t jl.DispatchTarget, when []jl.RunStatus) Target {
	return Target{Queue: t.Queue, JobType: t.JobType, Payload: string(t.Payload), DedupKey: t.DedupKey, ConcurrencyKey: t.ConcurrencyKey, When: when}
}

// Text returns a SQL TEXT value containing the same object used by Lua.
func (t Target) Text() string { raw, _ := json.Marshal(t); return string(raw) }

// Decode rejects malformed stored templates rather than dropping options.
func Decode(raw []byte, finish bool) (jl.RunFinishPolicy, error) {
	fields, ok := opswire.ParseObject(raw)
	var v Target
	if !ok || json.Unmarshal(raw, &v) != nil || v.Payload == "" {
		return jl.RunFinishPolicy{}, jl.ErrInvalidTransition
	}
	for k, value := range fields {
		if value == nil || value == "" {
			return jl.RunFinishPolicy{}, jl.ErrInvalidTransition
		}
		switch k {
		case "queue", "job_type", "payload_json", "concurrency_key":
		case "when":
			if !finish {
				return jl.RunFinishPolicy{}, jl.ErrInvalidTransition
			}
		case "dedup_key":
			if finish {
				return jl.RunFinishPolicy{}, jl.ErrInvalidTransition
			}
		default:
			return jl.RunFinishPolicy{}, jl.ErrInvalidTransition
		}
	}
	p := jl.RunFinishPolicy{Target: jl.DispatchTarget{Queue: v.Queue, JobType: v.JobType, Payload: json.RawMessage(v.Payload), DedupKey: v.DedupKey, ConcurrencyKey: v.ConcurrencyKey}, When: v.When}
	var err error
	if finish {
		p, err = p.Normalize()
	} else {
		p.Target, err = p.Target.Normalize()
	}
	if err != nil {
		return jl.RunFinishPolicy{}, jl.ErrInvalidTransition
	}
	return p, nil
}
