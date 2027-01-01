package relay

import (
	"encoding/json"
	"strconv"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/stepwire"
)

func stepInstant(v any) bool {
	const layout = "2006-01-02T15:04:05.000Z"
	s, ok := v.(string)
	t, err := time.Parse(layout, s)
	return ok && err == nil && t.Format(layout) == s && jl.ValidInstant(t)
}

func stepAttempt(v any) int64 {
	s, _ := v.(string)
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != s {
		return 0
	}
	return n
}

// Unlike extensible read models, this is a closed envelope. Reject every
// extra field, including a private result or key, before forwarding anything.
func (op operation) projectSteps(data object, token string) (object, bool) {
	rows, ok := data["steps"].([]any)
	present, hasPresent := data["present"].(bool)
	if !ok || !hasPresent || len(data) != 3 || data["job_id"] != op.id || len(rows) > stepwire.MaxCount ||
		!present && len(rows) != 0 || containsCredential(data, token) {
		return nil, false
	}
	var total int64
	for i, item := range rows {
		row, _ := item.(object)
		label, hasLabel := row["label"]
		reuse, hasReuse := row["reused_attempt"]
		at, hasTime := row["reused_at"]
		committed := stepAttempt(row["committed_attempt"])
		if len(row) != 7 || !hasLabel || !hasReuse || !hasTime ||
			row["ordinal"] != json.Number(strconv.Itoa(i+1)) || !integer(1, stepwire.MaxBytes)(row["size_bytes"]) ||
			committed == 0 || !stepInstant(row["committed_at"]) ||
			(reuse == nil) != (at == nil) || reuse != nil && (stepAttempt(reuse) <= committed || !stepInstant(at)) {
			return nil, false
		}
		if label != nil {
			name, ok := label.(string)
			if !ok || !text(name) || !jl.ValidStepLabel("", name) {
				return nil, false
			}
			// This hop has no separate label allowlist.
			row["label"] = nil
		}
		n, _ := row["size_bytes"].(json.Number).Int64()
		total += n
		if total > stepwire.MaxTotal {
			return nil, false
		}
	}
	return data, true
}
