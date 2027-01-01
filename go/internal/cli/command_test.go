package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func env(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}
func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func invoke(t *testing.T, environment map[string]string, args ...string) string {
	t.Helper()
	return invokeWithInput(t, environment, "", args...)
}
func invokeWithInput(t *testing.T, environment map[string]string, in string, args ...string) string {
	t.Helper()
	var out, fail bytes.Buffer
	code := RunWithInput(t.Context(), args, env(environment), strings.NewReader(in), &out, &fail)
	if code != 0 || fail.Len() != 0 || out.Len() == 0 {
		t.Fatalf("command %q failed: exit %d, %s", args[0], code, fail.String())
	}
	private := []string{"INPUT_SENTINEL", "ERROR_SENTINEL", "SECRET_SENTINEL"}
	if args[0] != "db" {
		private = append(private, "payload_json", "result_json", "locked_by", "active_attempt_id")
	}
	for _, text := range private {
		if strings.Contains(out.String(), text) {
			t.Fatalf("%s disclosed private fields", args[0])
		}
	}
	return out.String()
}

func reject(t *testing.T, environment map[string]string, code string, args ...string) {
	t.Helper()
	var out, fail bytes.Buffer
	exit := Run(t.Context(), append(args, "--json"), env(environment), &out, &fail)
	var problem jl.CodedError
	if exit == 0 || out.Len() != 0 || json.Unmarshal(fail.Bytes(), &problem) != nil || problem.Code != code || strings.Contains(fail.String(), "SENTINEL") {
		t.Fatalf("command %q: expected %s, status %d", args[0], code, exit)
	}
}

func TestEveryOpsCommand(t *testing.T) {
	for _, machine := range []bool{false, true} {
		t.Run(fmt.Sprintf("json=%t", machine), func(t *testing.T) {
			ctx := t.Context()
			app := jl.New(jl.WithDispatchPolicy("test", func(context.Context, jl.DispatchAuthorization) error { return nil }))
			token := rand.Text()
			schedule := "daily 采集"
			_, err := app.RegisterSchedule(ctx, jl.Every(schedule, time.Hour), func(context.Context) (string, error) { return "SECRET_SENTINEL", nil })
			check(t, err)
			b := app.Backend()
			if ws, ok := b.(jl.WorkerStore); ok {
				_, err = ws.UpsertWorker(ctx, jl.WorkerRegistration{
					WorkerID: "worker_cli", ServiceName: "default", Queues: []string{"default"},
					JobTypes: []string{"fetch"}, Concurrency: 1, Metadata: json.RawMessage(`{"secret":"SECRET_SENTINEL"}`),
				})
				check(t, err)
			}
			fail := func() string {
				t.Helper()
				rows, e := b.Claim(ctx, jl.ClaimRequest{WorkerID: "worker", Limit: 1})
				check(t, e)
				if len(rows) != 1 {
					t.Fatal("missing input")
				}
				c := rows[0]
				_, e = b.FailOrRetry(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "bad", "ERROR_SENTINEL", nil)
				check(t, e)
				return c.Job.ID
			}
			req := jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{Payload: json.RawMessage(`"INPUT_SENTINEL"`)}}}
			failed, err := app.SubmitRun(ctx, req)
			check(t, err)
			first := fail()
			_, err = app.Enqueue(ctx, "fetch", "INPUT_SENTINEL")
			check(t, err)
			second := fail()
			_, err = app.Enqueue(ctx, "fetch", "INPUT_SENTINEL")
			check(t, err)
			third := fail()
			active, err := app.SubmitRun(ctx, req)
			check(t, err)
			h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
				if r.Header.Get("Authorization") != "Bearer "+token {
					return jl.ErrUnauthorized
				}
				return nil
			}))
			srv := httptest.NewServer(http.StripPrefix("/ops/prefix", h))
			defer srv.Close()
			root := srv.URL + "/ops/prefix/"
			vars := map[string]string{"JOBLOOM_TOKEN": token, "JOBLOOM_DSN": "not-a-dsn"}
			cases := []struct {
				args  []string
				field string
			}{
				{[]string{"health"}, "backend_mode"},
				{[]string{"queue", "stats"}, "queues"},
				{[]string{"queue", "pause", "--queue", "bulk", "--job-type", "fetch"}, "paused"},
				{[]string{"queue", "pauses", "--queue", "bulk", "--limit", "1"}, "pauses"},
				{[]string{"queue", "resume", "--queue", "bulk", "--job-type", "fetch"}, "paused"},
				{[]string{"job", "dead", "--queue", "default", "--job-type", "fetch", "--limit", "1", "--finished-from", "2026-01-01T00:00:00.000Z"}, "jobs"},
				{[]string{"job", "replay"}, "results"},
				{[]string{"worker", "list", "--status", "online", "--queue", "default"}, "workers"},
				{[]string{"schedule", "list"}, "schedules"},
				{[]string{"schedule", "declare"}, "revision"},
				{[]string{"schedule", "definitions", "--id", "dep"}, "definitions"},
				{[]string{"schedule", "set-paused"}, "revision"},
				{[]string{"schedule", "dispatch"}, "outcome"},
				{[]string{"schedule", "unregister"}, "deleted"},
				{[]string{"schedule", "deliveries", "dep"}, "deliveries"},
				{[]string{"run", "finishes", failed.ID}, "finishes"},
				{[]string{"schedule", "pause", "--id", schedule}, "paused"},
				{[]string{"schedule", "run", schedule}, "trigger_source"},
				{[]string{"schedule", "runs", schedule, "--limit", "2"}, "runs"},
				{[]string{"schedule", "resume", schedule}, "enabled"},
				{[]string{"run", "list", "--status", "failed", "--limit", "1"}, "runs"},
				{[]string{"run", "pause", active.ID}, "control_status"},
				{[]string{"run", "resume", active.ID}, "control_status"},
				{[]string{"run", "cancel", active.ID}, "cancelled_items"},
				{[]string{"run", "rerun-failed", failed.ID}, "parent_run_id"},
				{[]string{"run", "clone", failed.ID}, "rerun_kind"},
				{[]string{"job", "list", "--queue", "default", "--status", "dead", "--run-id", failed.ID, "--job-type", "fetch", "--limit", "1"}, "jobs"},
				{[]string{"job", "attempts", first}, "attempts"},
				{[]string{"job", "steps", first}, "steps"},
				{[]string{"job", "retry", first}, "fencing_token"},
				{[]string{"job", "retry-batch", second, "missing"}, "results"},
				{[]string{"job", "cancel", first}, "status"},
			}
			if len(cases) != len(routes) {
				t.Fatal("CLI operation inventory drift")
			}
			for _, tc := range cases {
				args := append(tc.args, "--endpoint", root)
				if machine {
					args = append(args, "--json")
				}
				input := ""
				if tc.args[0] == "schedule" {
					switch tc.args[1] {
					case "declare":
						input = `{"id":"dep","expected_revision":0,"queue":"side","job_type":"send","input":{"v":"INPUT_SENTINEL"},"interval_seconds":60}`
					case "set-paused":
						input = `{"id":"dep","expected_revision":1,"paused":true}`
					case "dispatch":
						input = `{"id":"dep","expected_revision":2,"request_id":"00000000000000000000000000000000"}`
					case "unregister":
						input = `{"id":"dep","expected_revision":2}`
					}
				}
				if tc.args[0] == "job" && tc.args[1] == "replay" {
					input = `{"targets":[{"id":"` + third + `","fencing_token":"1"},{"id":"missing","fencing_token":"2"}],"max_per_second":100}`
				}
				v := invokeWithInput(t, vars, input, args...)
				if machine {
					var obj map[string]json.RawMessage
					check(t, json.Unmarshal([]byte(v), &obj))
					if obj[tc.field] == nil {
						t.Fatalf("%s did not return %s", tc.args[0], tc.field)
					}
					if tc.field == "results" && (!strings.Contains(v, `"ok":false`) || !strings.Contains(v, `"ok":true`)) {
						t.Fatal("lost mixed results")
					}
					if tc.field == "trigger_source" && !strings.Contains(v, `"status":"running"`) {
						t.Fatal("Run Now must return the admission, not a terminal outcome")
					}
				} else if strings.TrimSpace(v) == "" || strings.HasPrefix(v, "{") {
					t.Fatalf("missing readable output for %s", tc.args[0])
				}
			}
			reject(t, nil, "unauthorized", "schedule", "run", schedule, "--endpoint", root)
			reject(t, vars, "not_found", "job", "cancel", "missing", "--endpoint", root)
		})
	}
}

func TestMigrationAndDirectCommands(t *testing.T) {
	path := filepath.Join(t.TempDir(), "local.db")
	source := map[string]string{"JOBLOOM_DSN": "sqlite:" + path}
	const prefix = "custom_"
	for _, driver := range []string{"sqlite", "postgres"} {
		out := invoke(t, nil, "db", "upgrade-sql", "--driver", driver, "--prefix", prefix)
		if !strings.Contains(out, `"custom_jobs"`) || !strings.Contains(out, `"custom_configs"`) ||
			!strings.Contains(out, `"custom_config_schemas"`) || !strings.Contains(out, "COMMIT;") {
			t.Fatal("incomplete SQL")
		}
		raw := invoke(t, nil, "db", "upgrade-sql", "--driver", driver, "--prefix", prefix, "--json")
		var v map[string]string
		check(t, json.Unmarshal([]byte(raw), &v))
		if strings.TrimSpace(v["sql"]) != strings.TrimSpace(out) || v["version"] != "0006" ||
			!strings.Contains(out, "VALUES ('"+v["version"]+"',") {
			t.Fatal("inconsistent SQL modes")
		}
	}
	reject(t, source, "backend_unavailable", "job", "list", "--prefix", prefix)
	invoke(t, source, "db", "upgrade", "--prefix", prefix)
	var receipt map[string]string
	check(t, json.Unmarshal([]byte(invoke(t, source, "db", "upgrade", "--prefix", prefix, "--json")), &receipt))
	writer, err := sqlite.Open(t.Context(), sqlite.Config{DSN: path, Naming: jl.DatabaseNamingConfig{TablePrefix: prefix}})
	check(t, err)
	defer writer.Close()
	var installed string
	check(t, writer.DB().QueryRowContext(t.Context(), "SELECT MAX(version) FROM custom_schema_migrations").Scan(&installed))
	if receipt["version"] != installed || receipt["status"] != "verified" {
		t.Fatalf("upgrade reported %q, installed %q", receipt["version"], installed)
	}
	for range 3 {
		_, err = writer.Enqueue(t.Context(), jl.EnqueueRequest{JobType: "sync", Payload: json.RawMessage(`"INPUT_SENTINEL"`)})
		check(t, err)
	}
	page := invoke(t, source, "job", "list", "--limit", "1", "--prefix", prefix, "--json")
	var v struct {
		Next string `json:"next_cursor"`
		Jobs []struct {
			ID string `json:"id"`
		} `json:"jobs"`
	}
	check(t, json.Unmarshal([]byte(page), &v))
	if len(v.Jobs) != 1 || v.Next == "" {
		t.Fatal("missing page")
	}
	next := invoke(t, source, "job", "list", "--cursor", v.Next, "--prefix", prefix, "--json")
	if strings.Contains(next, v.Jobs[0].ID) {
		t.Fatal("duplicate across pages")
	}
	reject(t, source, "forbidden", "job", "cancel", v.Jobs[0].ID, "--prefix", prefix)
	reject(t, source, "invalid_argument", "job", "list", "--prefix", prefix, "--cursor", "%")
	if state, _ := writer.GetJob(t.Context(), v.Jobs[0].ID); state.Status != jl.JobStatusPending {
		t.Fatal("viewer changed the queue")
	}
	invoke(t, source, "schedule", "list", "--prefix", prefix)
	invoke(t, source, "health", "--prefix", prefix, "--json")
	reject(t, source, "invalid_state_transition", "health")
}

func TestCommandValidationAndDisplay(t *testing.T) {
	invoke(t, nil, "version")
	invoke(t, nil, "--version", "--json")
	invoke(t, nil, "--help")
	invoke(t, nil, "--json", "help")
	for _, args := range [][]string{
		{"not-a-command"}, {"job", "list", "--limit", "201"}, {"run", "list", "--status", "retry_wait"},
		{"job", "cancel", ".."}, {"schedule", "run", "x/y"}, {"job", "retry-batch", "x", "x"}, {"job", "retry-batch"},
		{"job", "list", "--status", "new"}, {"job", "list", "--dsn", "file:one", "--endpoint", "https://example.invalid"},
		{"schedule", "list", "--limit", "2"}, {"job", "list", "--queue", "a", "--queue", "b"},
		{"run", "clone", "id", "--id", "id2"}, {"queue", "stats", "--dsn", "SECRET_SENTINEL"},
		{"ui", "--addr", "0.0.0.0:8080"}, {"ui", "--addr", "localhost:1234"},
		{"db", "upgrade-sql", "--driver", "redis"}, {"db", "upgrade-sql", "--driver", "sqlite", "--prefix", "bad-name"},
		{"db", "upgrade", "--dsn", "sqlite::memory:"}, {"db", "upgrade-sql", "--dsn", "sqlite:one", "--driver", "postgres"},
	} {
		reject(t, nil, "invalid_argument", args...)
	}
	reject(t, nil, "forbidden", "ui", "--dsn", "file:missing", "--allow-writes")
	if field("a\nb\x1b[c") != "a b [c" {
		t.Fatal("terminal control characters")
	}
	for _, e := range []error{&jl.CodedError{Code: "not_found", Message: "SECRET_SENTINEL"}, errors.New("SECRET_SENTINEL")} {
		if strings.Contains(safeError(e).Message, "SENTINEL") {
			t.Fatal("unsafe error message")
		}
	}
}

func TestHealthWireHasFixedPrecision(t *testing.T) {
	health := jl.New().Health()
	health.Timestamp = time.Unix(0, 0)
	raw, err := json.Marshal(health)
	check(t, err)
	if !bytes.Contains(raw, []byte(`"timestamp":"1970-01-01T00:00:00.000Z"`)) || !bytes.Contains(raw, []byte(`"backend_mode":"memory"`)) {
		t.Fatal("health changed its wire form at a whole second")
	}
}

func TestReleaseVersion(t *testing.T) {
	original := buildVersion
	t.Cleanup(func() { buildVersion = original })
	buildVersion = "0.1.0"
	var got map[string]string
	check(t, json.Unmarshal([]byte(invoke(t, nil, "--version", "--json")), &got))
	if got["version"] != buildVersion || got["spec_version"] != "v1" {
		t.Fatalf("version metadata = %v", got)
	}
}
