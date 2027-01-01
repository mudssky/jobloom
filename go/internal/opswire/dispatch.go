package opswire

import (
	"encoding/json"
	"math"
	"strings"
)

// DispatchAction is the closed, validated Ops write envelope. Input remains
// a slice of original JSON text; never re-encode it through a map.
type DispatchAction struct {
	ID        string          `json:"id"`
	Revision  int64           `json:"expected_revision"`
	Name      string          `json:"name"`
	Queue     string          `json:"queue"`
	JobType   string          `json:"job_type"`
	Interval  int64           `json:"interval_seconds"`
	Cron      string          `json:"cron_expr"`
	Timezone  string          `json:"timezone"`
	Mode      string          `json:"mode"`
	Input     json.RawMessage `json:"input"`
	RequestID string          `json:"request_id"`
	Paused    bool            `json:"paused"`
}

// DecodeDispatchAction rejects aliases, omissions, duplicate and unreviewed
// fields before defaults. Calendar validity is checked by the SDK.
func DecodeDispatchAction(op string, raw []byte, checkSensitive func(any) error) (DispatchAction, bool) {
	var a DispatchAction
	if len(raw) > 64<<10 {
		return a, false
	}
	fields, ok := ParseObject(raw)
	if !ok || json.Unmarshal(raw, &a) != nil || !ValidID(a.ID) || fields["expected_revision"] == nil ||
		a.Revision < 0 || a.Revision > math.MaxInt32 || checkSensitive(fields) != nil || !safeDispatch(fields) {
		return a, false
	}
	for k, v := range fields {
		if v == nil {
			return a, false
		}
		switch k {
		case "id", "expected_revision":
		case "name", "queue", "job_type", "interval_seconds", "cron_expr", "timezone", "mode", "input":
			if op != "declare" {
				return a, false
			}
			if text, ok := v.(string); ok && !ValidText(text) {
				return a, false
			}
		case "paused":
			if op != "set-paused" {
				return a, false
			}
		case "request_id":
			if op != "dispatch" {
				return a, false
			}
		default:
			return a, false
		}
	}
	switch op {
	case "declare":
		_, cron := fields["cron_expr"]
		_, interval := fields["interval_seconds"]
		_, input := fields["input"].(object)
		if a.Name == "" {
			a.Name = a.ID
		}
		if a.Mode == "" {
			a.Mode = "cas"
		}
		if a.Timezone == "" {
			a.Timezone = "UTC"
		}
		return a, ValidText(a.Queue) && ValidText(a.JobType) && cron != interval && input && len(a.Input) <= 16<<10 &&
			(!interval || a.Interval >= 1 && a.Interval <= math.MaxInt32) && (a.Mode == "cas" || a.Mode == "leader")
	case "set-paused":
		return a, a.Revision > 0 && fields["paused"] != nil
	case "unregister":
		return a, a.Revision > 0
	case "dispatch":
		return a, a.Revision > 0 && ValidIntent(a.RequestID)
	}
	return a, false
}

// ValidIntent accepts only the canonical manual request ID spelling.
func ValidIntent(id string) bool {
	return len(id) == 32 && strings.Trim(id, "0123456789abcdef") == ""
}

func safeDispatch(v any) bool {
	switch item := v.(type) {
	case object:
		for key, child := range item {
			switch strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(key, "-", ""), "_", "")) {
			case "command", "exec", "executable", "script", "shell", "url", "endpoint", "destination", "jobid", "lease", "leaseid", "leasems", "dedupkey", "concurrencykey", "resourcekey", "businesskey", "submissionid", "credentials":
				return false
			}
			if !safeDispatch(child) {
				return false
			}
		}
	case []any:
		for _, child := range item {
			if !safeDispatch(child) {
				return false
			}
		}
	case string:
		return !strings.Contains(item, "://")
	}
	return true
}

// ValidTerminalCounts verifies the partition without overflowing int64.
// Only whole-Run cancellation overrides the ordinary aggregate status.
func ValidTerminalCounts(status string, total, completed, failed, cancelled int64) bool {
	if total < 1 || completed < 0 || failed < 0 || cancelled < 0 || completed > total || failed > total-completed || cancelled != total-completed-failed {
		return false
	}
	switch status {
	case "cancelled":
		return cancelled > 0
	case "completed":
		return completed == total
	case "failed":
		return completed == 0
	case "partial_failed":
		return completed > 0 && completed < total
	}
	return false
}
