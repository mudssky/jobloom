package relay

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
	"github.com/mudssky/jobloom/go/internal/stepwire"
	"github.com/mudssky/jobloom/go/internal/timezone"
)

type object = map[string]any

func parseObject(raw []byte) (object, bool) { return opswire.ParseObject(raw) }

// Only the two config views allow nested non-sensitive JSON. Other views
// remain limited to reviewed scalars and explicit lists.
type rule func(any) bool
type fields map[string]rule
type schema struct {
	required, optional fields
}

func text(v any) bool {
	s, ok := v.(string)
	return ok && opswire.ValidText(s) && !strings.Contains(s, "://") && !strings.Contains(strings.ToLower(s), "bearer ")
}
func id(v any) bool   { s, ok := v.(string); return ok && validID(s) }
func flag(v any) bool { _, ok := v.(bool); return ok }
func oneOf(allowed ...string) rule {
	return func(v any) bool { s, ok := v.(string); return ok && slices.Contains(allowed, s) }
}
func stringList(maxLen int) rule {
	return func(v any) bool {
		items, ok := v.([]any)
		if !ok || len(items) > maxLen {
			return false
		}
		for _, item := range items {
			if !text(item) {
				return false
			}
		}
		return true
	}
}
func integer(lo, hi int64) rule {
	return func(v any) bool {
		n, ok := v.(json.Number)
		i, err := n.Int64()
		return ok && err == nil && i >= lo && i <= hi
	}
}
func ordinal(v any) bool {
	s, ok := v.(string)
	n, err := strconv.ParseInt(s, 10, 64)
	return ok && err == nil && n >= 0 && strconv.FormatInt(n, 10) == s
}
func instant(v any) bool {
	s, ok := v.(string)
	t, err := time.Parse(time.RFC3339Nano, s)
	return ok && err == nil && strings.HasSuffix(s, "Z") && t.Nanosecond()%1_000_000 == 0 && jl.ValidInstant(t)
}

func namespace(v any) bool {
	s, ok := v.(string)
	return ok && jl.ValidConfigNamespace(s)
}

func configDocument(v any) bool {
	doc, ok := v.(object)
	return ok && jl.RejectSensitiveConfig(doc) == nil
}

func containsCredential(v any, token string) bool {
	if token == "" {
		return false
	}
	switch value := v.(type) {
	case string:
		return value == token || len(token) >= 8 && strings.Contains(value, token)
	case object:
		for key, child := range value {
			if containsCredential(key, token) || containsCredential(child, token) {
				return true
			}
		}
	case []any:
		for _, child := range value {
			if containsCredential(child, token) {
				return true
			}
		}
	}
	return false
}

var count = integer(0, math.MaxInt64)
var positive = integer(1, math.MaxInt64)

var views = map[string]schema{
	"pause":      {required: fields{"id": id, "queue": text, "paused_at": instant}, optional: fields{"job_type": text}},
	"pauseState": {required: fields{"queue": text, "paused": flag}, optional: fields{"job_type": text}},
	"expiry":     {required: fields{"expired": integer(0, 64)}},
	"death": {required: fields{"id": id, "queue": text, "job_type": text, "finished_at": instant, "fencing_token": ordinal},
		optional: fields{"last_error_code": nil}},
	"health": {
		required: fields{"service_name": text, "instance_id": text, "backend_mode": oneOf("memory", "sqlite", "postgres", "redis", "redis_memory_fallback"),
			"degraded": flag, "leadership": oneOf("single", "leader", "standby", "unavailable"), "spec_version": oneOf("v1"), "timestamp": instant},
	},
	"queue": {
		required: fields{"queue": text, "pending": count, "running": count, "retry_wait": count, "completed": count, "dead": count, "cancelled": count},
	},
	"job": {
		required: fields{"id": id, "queue": text, "job_type": text, "priority": integer(math.MinInt32, math.MaxInt32),
			"status": oneOf("pending", "running", "retry_wait", "completed", "dead", "cancelled"), "attempts": count,
			"max_attempts": positive, "fencing_token": ordinal, "created_at": instant, "run_at": instant},
		optional: fields{"run_id": id, "started_at": instant, "finished_at": instant, "phase": nil, "last_error_code": nil},
	},
	"attempt": {
		required: fields{"id": id, "job_id": id, "attempt_no": ordinal, "fencing_token": ordinal,
			"status": oneOf("running", "completed", "retry", "failed", "lost"), "started_at": instant},
		optional: fields{"finished_at": instant},
	},
	"run": {
		required: fields{"id": id, "task_type": text, "queue": text,
			"status":         oneOf("pending", "running", "completed", "failed", "partial_failed", "cancelled"),
			"control_status": oneOf("active", "paused", "cancelled"), "total_items": positive, "completed_items": count,
			"failed_items": count, "cancelled_items": count, "running_items": count, "run_concurrency": positive, "created_at": instant},
		optional: fields{"parent_run_id": id, "rerun_kind": oneOf("failed", "clone"), "started_at": instant, "finished_at": instant},
	},
	"schedule": {
		required: fields{"id": id, "name": text, "timezone": text, "mode": oneOf("cas", "leader"), "allow_concurrent": flag,
			"enabled": flag, "paused": flag, "consecutive_failures": count},
		optional: fields{"cron_expr": text, "interval_seconds": positive, "running_run_id": id, "next_run_at": instant,
			"last_run_at": instant, "last_status": oneOf("completed", "failed", "skipped"), "last_duration_ms": count},
	},
	"execution": {
		required: fields{"id": id, "schedule_id": id, "trigger_source": oneOf("schedule", "manual", "event"), "instance_id": text,
			"status": oneOf("running", "completed", "failed", "skipped"), "started_at": instant},
		optional: fields{"scheduled_for": instant, "finished_at": instant, "duration_ms": count},
	},
	"config": {
		required: fields{"scope_type": oneOf("global", "service", "queue", "worker"), "scope_id": text,
			"namespace": namespace, "revision": positive, "updated_at": instant, "config": configDocument},
		optional: fields{"updated_by": text},
	},
	"configSchema": {
		required: fields{"namespace": namespace, "schema": configDocument, "updated_at": instant},
		optional: fields{"description": text},
	},
	"configDelete": {required: fields{"deleted": flag}},
	"worker": {
		required: fields{"worker_id": id, "service_name": text, "queues": stringList(64), "job_types": stringList(1024),
			"concurrency": positive, "status": oneOf("online", "draining", "offline"),
			"started_at": instant, "last_heartbeat_at": instant, "expires_at": instant},
	},
}

func (op operation) row(src object, token string) (object, bool) {
	s := views[op.view]
	out := make(object)
	for k, validate := range s.required {
		if !validate(src[k]) {
			return nil, false
		}
		out[k] = src[k]
	}
	for k, val := range src {
		if _, required := s.required[k]; required {
			continue
		}
		check, known := s.optional[k]
		// Reads may ignore additive fields. A mutation needs a complete,
		// unambiguous v1 receipt, never an unknown response dialect.
		if !known && op.permission != jl.OpsRead {
			return nil, false
		}
		if val == nil && (op.view == "pauseState" || op.view == "pause") && known {
			return nil, false
		}
		if val == nil || !known {
			continue
		}
		if check == nil {
			// Phase and error labels are not reviewed at this boundary.
			if _, ok := val.(string); !ok && op.permission != jl.OpsRead {
				return nil, false
			}
			continue
		}
		if !check(val) {
			return nil, false
		}
		out[k] = val
	}
	for k, v := range out {
		if containsCredential(v, token) {
			return nil, false
		}
		if strings.HasSuffix(k, "_at") || k == "timestamp" || k == "scheduled_for" {
			t, _ := time.Parse(time.RFC3339Nano, v.(string))
			out[k] = t.Format("2006-01-02T15:04:05.000Z")
		}
	}
	switch op.view {
	case "pause", "death":
		for _, key := range []string{"queue", "job_type"} {
			if value := op.filters.Get(key); value != "" && out[key] != value {
				return nil, false
			}
		}
		if op.view == "death" {
			from, before, _ := opswire.DeadWindow(op.filters)
			at, _ := time.Parse(time.RFC3339Nano, out["finished_at"].(string))
			if from != nil && at.Before(*from) || before != nil && !at.Before(*before) {
				return nil, false
			}
			// The relay has no independent error-label allowlist. Never
			// disclose a new label, even if the upstream includes one.
			if code := op.filters.Get("error_code"); code != "" && src["last_error_code"] != nil && src["last_error_code"] != code {
				return nil, false
			}
		}
	case "config":
		for key, values := range op.filters {
			if out[key] != values[0] {
				return nil, false
			}
		}
	case "health":
		if out["backend_mode"] == "redis_memory_fallback" {
			out["degraded"], out["degraded_reason"] = true, "local memory fallback"
		} else if out["degraded"] == true {
			out["degraded_reason"] = "backend degraded"
		}
	case "schedule":
		out["timezone"], _ = timezone.Lookup(out["timezone"].(string))
		if (out["cron_expr"] == nil) == (out["interval_seconds"] == nil) {
			return nil, false
		}
	case "attempt":
		return out, out["job_id"] == op.id
	case "execution":
		if out["schedule_id"] != op.id {
			return nil, false
		}
	}
	return out, op.permission == jl.OpsRead || op.receipt(out)
}

// A well-shaped success for a different resource cannot acknowledge a write.
func (op operation) receipt(row object) bool {
	switch op.key {
	case "queues/pause", "queues/resume":
		typ, _ := row["job_type"].(string)
		return op.pause != nil && row["queue"] == op.pause.Queue && typ == op.pause.JobType && row["paused"] == (op.key == "queues/pause")
	case "maintenance/expire":
		n, _ := row["expired"].(json.Number).Int64()
		return op.expiryLimit > 0 && n <= int64(op.expiryLimit)
	case "configs":
		target := op.config
		if target == nil || row["scope_type"] != target.ScopeType || row["scope_id"] != target.ScopeID || row["namespace"] != target.Namespace {
			return false
		}
		revision, _ := row["revision"].(json.Number).Int64()
		return target.ExpectedRevision == nil || revision-1 == *target.ExpectedRevision
	case "configs/delete":
		return op.config != nil
	case "schedules/{id}/run":
		return row["status"] == "running" && row["trigger_source"] == "manual" && row["scheduled_for"] == nil
	case "schedules/{id}/pause", "schedules/{id}/resume":
		return row["id"] == op.id && row["paused"] == strings.HasSuffix(op.key, "/pause")
	case "runs/{id}/clone", "runs/{id}/rerun-failed":
		kind := "clone"
		if strings.HasSuffix(op.key, "/rerun-failed") {
			kind = "failed"
		}
		return row["parent_run_id"] == op.id && row["id"] != op.id && row["rerun_kind"] == kind
	case "runs/{id}/pause":
		return row["id"] == op.id && row["control_status"] == "paused"
	case "runs/{id}/resume":
		return row["id"] == op.id && row["control_status"] == "active"
	case "runs/{id}/cancel":
		return row["id"] == op.id && row["control_status"] == "cancelled"
	case "jobs/{id}/retry":
		return row["id"] == op.id && row["status"] == "pending"
	case "jobs/{id}/cancel":
		return row["id"] == op.id && row["status"] == "cancelled"
	default:
		return false
	}
}

func remoteProblem(data object) (problem, bool) {
	code, _ := data["code"].(string)
	_, message := data["message"].(string)
	p, ok := problems[code]
	return p, ok && message
}

func (op operation) batch(src object) (object, bool) {
	rows, ok := src["results"].([]any)
	if !ok || len(src) != 1 || len(rows) != len(op.ids) {
		return nil, false
	}
	results := make([]object, len(rows))
	for i, item := range rows {
		row, _ := item.(object)
		ok, present := row["ok"].(bool)
		if !present || row["id"] != op.ids[i] {
			return nil, false
		}
		result := object{"id": op.ids[i], "ok": ok}
		if !ok {
			e, _ := row["error"].(object)
			p, known := remoteProblem(e)
			if !known {
				return nil, false
			}
			result["error"] = p.err
		}
		if len(row) != len(result) {
			return nil, false
		}
		results[i] = result
	}
	return object{"results": results}, true
}

func (op operation) project(data object, token string) (object, bool) {
	if op.view == "steps" {
		return op.projectSteps(data, token)
	}
	if op.view == "definition" || op.view == "delivery" || op.view == "finish" {
		return op.projectDispatch(data, token)
	}
	if op.view == "batch" {
		return op.batch(data)
	}
	if op.list == "" {
		return op.row(data, token)
	}
	raw, ok := data[op.list].([]any)
	if !ok || op.paged && len(raw) > op.limit {
		return nil, false
	}
	rows := make([]object, len(raw))
	for i, item := range raw {
		row, _ := item.(object)
		rows[i], ok = op.row(row, token)
		if !ok {
			return nil, false
		}
	}
	out := object{op.list: rows}
	if cur, present := data["next_cursor"]; present && op.paged {
		// A cursor is not an opaque channel for unrelated upstream data.
		// Rebuild the documented boundary from the last projected row.
		if len(rows) == 0 || len(rows) != op.limit {
			return nil, false
		}
		field := "created_at"
		switch op.view {
		case "execution", "attempt":
			field = "started_at"
		case "death":
			field = "finished_at"
		case "pause":
			field = "paused_at"
		}
		last := rows[len(rows)-1]
		t, _ := time.Parse(time.RFC3339Nano, last[field].(string))
		cursor := opswire.EncodeCursor(t, last["id"].(string))
		if len(cursor) > opswire.MaxCursorLen || cur != cursor {
			return nil, false
		}
		out["next_cursor"] = cursor
	}
	return out, true
}

func (op operation) reply(status int, raw []byte, token string) (int, []byte, error) {
	src, ok := parseObject(raw)
	if !ok || op.view == "steps" && !stepwire.ValidSurrogates(raw) {
		return op.unconfirmed()
	}
	if status != op.status {
		if p, ok := remoteProblem(src); ok && status == p.status {
			return failure(p.err)
		}
		return op.unconfirmed()
	}
	safe, ok := op.project(src, token)
	if !ok {
		return op.unconfirmed()
	}
	body, err := json.Marshal(safe)
	if err != nil || len(body) > maxReply {
		return op.unconfirmed()
	}
	return status, body, nil
}
