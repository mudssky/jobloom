package relay

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

var revision = integer(1, math.MaxInt32)

func nullableStatus(v any) bool {
	return v == nil || oneOf("pending", "running", "retry_wait", "completed", "dead", "cancelled")(v)
}

func number(v any) int64 {
	n, _ := v.(json.Number)
	i, _ := n.Int64()
	return i
}

// Unlike extensible legacy projections the dispatch overlay is closed.
// Validate every branch before returning any part of an upstream object.
func (op operation) projectDispatch(data object, token string) (object, bool) {
	if containsCredential(data, token) {
		return nil, false
	}
	if op.permission == jl.OpsDispatch {
		a := op.dispatch
		if a == nil {
			return nil, false
		}
		if op.view == "delivery" {
			return data, validDelivery(data, a.ID) && data["trigger_source"] == "manual" && data["id"] == "srun_"+a.RequestID && number(data["revision"]) == a.Revision
		}
		return data, validDefinition(data, token) && op.definitionReceipt(data)
	}
	rows, ok := data[op.list].([]any)
	if !ok {
		return nil, false
	}
	switch op.view {
	case "definition":
		if len(data) != 1 {
			return nil, false
		}
		filter := op.filters.Get("id")
		previous := ""
		for _, item := range rows {
			row, _ := item.(object)
			if !validDefinition(row, token) {
				return nil, false
			}
			key := row["id"].(string)
			if key <= previous || filter == "" && row["deleted"] == true || filter != "" && key != filter {
				return nil, false
			}
			previous = key
		}
	case "delivery":
		if len(rows) > op.limit {
			return nil, false
		}
		var page jl.Page
		if cursor := op.filters.Get("cursor"); cursor != "" {
			t, id, ok := opswire.DecodeCursor(cursor)
			if !ok {
				return nil, false
			}
			page.Before = &jl.PageCursor{Time: t, ID: id}
		}
		for _, item := range rows {
			row, _ := item.(object)
			if !validDelivery(row, op.id) {
				return nil, false
			}
			t, _ := time.Parse(time.RFC3339Nano, row["started_at"].(string))
			key := row["id"].(string)
			if !page.Includes(t, key) {
				return nil, false
			}
			page.Before = &jl.PageCursor{Time: t, ID: key}
		}
		if cur, present := data["next_cursor"]; present {
			if len(rows) == 0 || len(rows) != op.limit || len(data) != 2 || cur != opswire.EncodeCursor(page.Before.Time, page.Before.ID) {
				return nil, false
			}
		} else if len(data) != 1 {
			return nil, false
		}
	case "finish":
		if len(data) != 2 || len(rows) > 16 || !flag(data["truncated"]) {
			return nil, false
		}
		var newest int64
		for i, item := range rows {
			row, _ := item.(object)
			if !validFinish(row, op.id) {
				return nil, false
			}
			generation, _ := strconv.ParseInt(row["terminal_generation"].(string), 10, 64)
			if i == 0 {
				newest = generation
			}
			if generation != newest-int64(i) {
				return nil, false
			}
		}
		if len(rows) != int(min(newest, 16)) || data["truncated"] != (newest > 16) {
			return nil, false
		}
	default:
		return nil, false
	}
	return data, true
}

func validDefinition(row object, token string) bool {
	if !id(row["id"]) || !revision(row["revision"]) || !flag(row["deleted"]) || !oneOf("callback", "enqueue")(row["kind"]) {
		return false
	}
	if row["deleted"] == true {
		return len(row) == 4
	}
	nested, ok := row["schedule"].(object)
	if !ok || nested["id"] != row["id"] {
		return false
	}
	shape := views["schedule"]
	for k := range nested {
		if shape.required[k] == nil && shape.optional[k] == nil {
			return false
		}
	}
	projected, ok := (operation{route: route{view: "schedule", permission: jl.OpsRead}}).row(nested, token)
	if !ok {
		return false
	}
	def := jl.ScheduleDef{ID: projected["id"].(string), Name: projected["name"].(string), Mode: jl.ScheduleMode(projected["mode"].(string)), Timezone: projected["timezone"].(string), IntervalSeconds: number(projected["interval_seconds"])}
	def.CronExpr, _ = projected["cron_expr"].(string)
	if _, err := def.Normalize(); err != nil {
		return false
	}
	row["schedule"] = projected
	if row["kind"] == "callback" {
		return len(row) == 5
	}
	return len(row) == 7 && text(row["queue"]) && text(row["job_type"]) && nested["allow_concurrent"] == false && nested["running_run_id"] == nil
}

func (op operation) definitionReceipt(row object) bool {
	a := op.dispatch
	if row["id"] != a.ID || row["kind"] != "enqueue" {
		return false
	}
	got := number(row["revision"])
	if op.key == "schedules/unregister" {
		return row["deleted"] == true && got == a.Revision+1
	}
	s, ok := row["schedule"].(object)
	if !ok || row["deleted"] != false {
		return false
	}
	switch op.key {
	case "schedules/set-paused":
		return s["paused"] == a.Paused && (got == a.Revision || got == a.Revision+1)
	case "schedules/declare":
		cron, _ := s["cron_expr"].(string)
		return got == a.Revision+1 && row["queue"] == a.Queue && row["job_type"] == a.JobType && s["name"] == a.Name && s["mode"] == a.Mode &&
			s["timezone"] == a.Timezone && number(s["interval_seconds"]) == a.Interval && cron == a.Cron && s["enabled"] == true && s["next_run_at"] != nil
	}
	return false
}

func validDelivery(row object, parent string) bool {
	scheduled, present := row["scheduled_for"]
	status, linked := row["job_status"]
	if len(row) != 9 || !present || !linked || !id(row["id"]) || row["schedule_id"] != parent || !revision(row["revision"]) ||
		!instant(row["started_at"]) || !oneOf("enqueued", "deduplicated")(row["outcome"]) || !id(row["job_id"]) || !nullableStatus(status) {
		return false
	}
	if row["trigger_source"] == "manual" {
		intent, ok := strings.CutPrefix(row["id"].(string), "srun_")
		return scheduled == nil && ok && opswire.ValidIntent(intent)
	}
	if row["trigger_source"] != "schedule" || !instant(scheduled) {
		return false
	}
	at, _ := time.Parse(time.RFC3339Nano, row["started_at"].(string))
	due, _ := time.Parse(time.RFC3339Nano, scheduled.(string))
	return !due.After(at)
}

func validFinish(row object, parent string) bool {
	state, _ := row["status"].(string)
	if row["run_id"] != parent || !ordinal(row["terminal_generation"]) || row["terminal_generation"] == "0" || !instant(row["finished_at"]) ||
		!positive(row["total_items"]) || !count(row["completed_items"]) || !count(row["failed_items"]) || !count(row["cancelled_items"]) ||
		!opswire.ValidTerminalCounts(state, number(row["total_items"]), number(row["completed_items"]), number(row["failed_items"]), number(row["cancelled_items"])) {
		return false
	}
	if row["outcome"] == "skipped" {
		return len(row) == 9
	}
	status, present := row["job_status"]
	return row["outcome"] == "enqueued" && len(row) == 11 && id(row["job_id"]) && present && nullableStatus(status)
}
