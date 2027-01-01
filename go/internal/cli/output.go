package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"unicode"

	jl "github.com/mudssky/jobloom/go"
)

func (a application) result(v map[string]string) error {
	bytes, err := json.Marshal(v)
	if err != nil {
		return jl.ErrInternal
	}
	return a.printJSON(bytes)
}

// A CLI error, an unknown field or a quoted decimal token must never turn
// into unstructured terminal output. Only inspected wire projections arrive here.
func (a application) printJSON(raw []byte) error {
	if !json.Valid(raw) {
		return jl.ErrInternal
	}
	if a.machine {
		return json.NewEncoder(a.out).Encode(json.RawMessage(raw))
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var view map[string]any
	if err := dec.Decode(&view); err != nil || view == nil {
		return jl.ErrInternal
	}
	for _, key := range []string{"usage", "sql"} {
		if text, ok := view[key].(string); ok {
			_, err := io.WriteString(a.out, strings.TrimSuffix(text, "\n")+"\n")
			return err
		}
	}
	table := tabwriter.NewWriter(a.out, 0, 4, 2, ' ', 0)
	for _, list := range []string{"definitions", "deliveries", "finishes", "jobs", "runs", "attempts", "steps", "schedules", "queues", "pauses", "workers", "results"} {
		if rows, ok := view[list].([]any); ok {
			if list == "steps" {
				fmt.Fprintf(table, "JOB_ID\t%s\nPRESENT\t%t\n", field(view["job_id"]), view["present"])
			}
			if list == "definitions" {
				for _, item := range rows {
					row, _ := item.(map[string]any)
					if detail, ok := row["schedule"].(map[string]any); ok {
						for _, k := range []string{"name", "mode", "paused", "enabled", "next_run_at"} {
							row[k] = detail[k]
						}
					}
				}
			}
			if err := printTable(table, rows); err != nil {
				return err
			}
			if view["truncated"] == true {
				fmt.Fprintln(table, "truncated: true")
			}
			if cursor, ok := view["next_cursor"].(string); ok {
				fmt.Fprintln(table, "next_cursor:", field(cursor))
			}
			return table.Flush()
		}
	}
	for _, k := range slices.Sorted(maps.Keys(view)) {
		fmt.Fprintf(table, "%s\t%s\n", field(k), field(view[k]))
	}
	return table.Flush()
}

func field(v any) string {
	if v == nil {
		return "-"
	}
	if problem, ok := v.(map[string]any); ok {
		if code, ok := problem["code"]; ok {
			v = code
		} else {
			raw, _ := json.Marshal(problem)
			v = string(raw)
		}
	}
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return ' '
		}
		return r
	}, fmt.Sprint(v))
}

func printTable(w io.Writer, rows []any) error {
	if len(rows) == 0 {
		_, err := io.WriteString(w, "No entries.\n")
		return err
	}
	present := map[string]bool{}
	for _, v := range rows {
		row, ok := v.(map[string]any)
		if !ok {
			return jl.ErrInternal
		}
		for k := range row {
			present[k] = true
		}
	}
	fields := []string{}
	for _, k := range []string{"id", "schedule_id", "revision", "kind", "deleted", "mode", "run_id", "terminal_generation", "outcome", "job_id", "job_status", "scheduled_for", "cancelled_items", "worker_id", "service_name", "name", "queue", "job_type", "task_type", "status", "control_status", "enabled", "paused", "concurrency", "next_run_at",
		"ordinal", "label", "size_bytes", "committed_attempt", "committed_at", "reused_attempt", "reused_at",
		"attempts", "attempt_no", "fencing_token", "priority", "phase", "trigger_source", "paused_at", "finished_at", "last_error_code", "started_at", "last_heartbeat_at", "expires_at", "total_items", "completed_items", "failed_items",
		"running_items", "pending", "running", "retry_wait", "dead", "completed", "cancelled", "ok", "error"} {
		if present[k] {
			fields = append(fields, k)
		}
	}
	if len(fields) == 0 {
		return jl.ErrInternal
	}
	fmt.Fprintln(w, strings.ToUpper(strings.Join(fields, "\t")))
	for _, v := range rows {
		row := v.(map[string]any)
		values := make([]string, len(fields))
		for i, k := range fields {
			values[i] = field(row[k])
		}
		fmt.Fprintln(w, strings.Join(values, "\t"))
	}
	return nil
}
