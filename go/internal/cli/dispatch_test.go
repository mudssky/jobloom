package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func TestDispatchDirectCommandsStayReadOnly(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/work.db"
	db, err := sqlite.Open(ctx, sqlite.Config{DSN: path, AutoMigrate: true})
	check(t, err)
	defer db.Close()
	app := jl.New(jl.WithBackend(db), jl.WithDispatchPolicy("test", func(context.Context, jl.DispatchAuthorization) error { return nil }))
	target := jl.DispatchTarget{Queue: "q", JobType: "fetch", Payload: json.RawMessage(`{"secret":"INPUT_SENTINEL"}`), ConcurrencyKey: "SECRET_SENTINEL"}
	_, err = app.DeclareSchedule(ctx, jl.ScheduleDeclaration{Definition: jl.Every("s", time.Minute), Target: target})
	check(t, err)
	d, err := app.DispatchScheduleNow(ctx, "s", 1, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	check(t, err)
	r, err := app.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{}}, OnFinish: &jl.RunFinishPolicy{Target: target}})
	check(t, err)
	_, err = db.CancelRun(ctx, r.ID)
	check(t, err)
	source := map[string]string{"JOBLOOM_DSN": "sqlite:" + path}
	_, err = db.DB().ExecContext(ctx, "UPDATE jobloom_schedules SET timezone='CST' WHERE id='s'")
	check(t, err)
	for _, view := range []string{"list", "definitions"} {
		if !strings.Contains(invoke(t, source, "schedule", view, "--json"), `"timezone":"CST"`) {
			t.Fatal("direct view lost unknown calendar")
		}
	}
	for _, tc := range []struct {
		args  []string
		value string
	}{
		{[]string{"schedule", "definitions", "--id", "s"}, `"kind":"enqueue"`},
		{[]string{"schedule", "deliveries", "s"}, d.JobID},
		{[]string{"run", "finishes", r.ID}, `"terminal_generation":"1"`},
	} {
		if !strings.Contains(invoke(t, source, append(tc.args, "--json")...), tc.value) {
			t.Fatal("missing direct projection")
		}
	}
	for _, op := range []string{"dispatch", "unregister", "declare", "set-paused"} {
		reject(t, source, "forbidden", "schedule", op)
	}
	state, err := db.GetSchedule(ctx, "s")
	check(t, err)
	if state.Revision != 1 || state.Deleted || state.Paused {
		t.Fatal("direct control changed definition")
	}
}

func TestDispatchCLIInputBoundsAndZone(t *testing.T) {
	var calls atomic.Int32
	app := jl.New(jl.WithDispatchPolicy("test", func(_ context.Context, a jl.DispatchAuthorization) error {
		if a.Definition.Timezone != "America/Los_Angeles" {
			return jl.ErrForbidden
		}
		return nil
	}))
	h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(*http.Request, jl.Permission) error { calls.Add(1); return nil }))
	server := httptest.NewServer(h)
	defer server.Close()
	e := map[string]string{"JOBLOOM_TOKEN": "PRIVATE"}
	args := []string{"schedule", "declare", "--json", "--endpoint", server.URL}
	for n := 0; n <= 1; n++ {
		keys := map[string]int{}
		for i := 0; i < 128+n; i++ {
			keys[strconv.Itoa(i)] = i
		}
		raw, err := json.Marshal(keys)
		check(t, err)
		for _, input := range []string{string(raw), `{"leaf":` + strings.Repeat("[", 6+n) + "null" + strings.Repeat("]", 6+n) + "}"} {
			body := `{"id":"q` + strconv.Itoa(int(calls.Load())) + `","timezone":"US/pacific","interval_seconds":5,"queue":"b","job_type":"fetch","expected_revision":0,"input":` + input + "}"
			if n == 0 {
				view := invokeWithInput(t, e, body, args...)
				if !strings.Contains(view, "America/Los_Angeles") || strings.Contains(view, `"input"`) {
					t.Fatal("wrong declaration receipt")
				}
			} else {
				var out, fail bytes.Buffer
				if RunWithInput(t.Context(), args, env(e), strings.NewReader(body), &out, &fail) != 2 || out.Len() != 0 || !strings.Contains(fail.String(), "invalid_argument") {
					t.Fatal("accepted oversize declaration")
				}
			}
		}
	}
	if calls.Load() != 2 {
		t.Fatal("invalid input reached the remote endpoint")
	}
}

func TestDispatchCLIOnlySendsCheckedStdin(t *testing.T) {
	var count atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { count.Add(1) }))
	defer up.Close()
	e := map[string]string{"JOBLOOM_TOKEN": "PRIVATE"}
	for _, op := range []string{"declare", "dispatch", "unregister", "set-paused"} {
		reject(t, nil, "unauthorized", "schedule", op, "--endpoint", up.URL)
		reject(t, e, "invalid_argument", "schedule", op, "--endpoint", up.URL, "--id", "s")
		reject(t, e, "invalid_argument", "schedule", op, "--endpoint", up.URL, "INPUT_SENTINEL")
		for _, body := range []string{`{"id":"s","expected_revision":1,"input":"INPUT_SENTINEL"}`, `{"id":"s","expected_revision":1,"expected_revision":1}`, strings.Repeat(" ", 64<<10) + "{}"} {
			var out, fail bytes.Buffer
			n := RunWithInput(t.Context(), []string{"schedule", op, "--endpoint", up.URL, "--json"}, env(e), strings.NewReader(body), &out, &fail)
			if n != 2 || out.Len() != 0 || strings.Contains(fail.String(), "INPUT_SENTINEL") {
				t.Fatal("unsafe dispatch body")
			}
		}
	}
	if count.Load() != 0 {
		t.Fatal("unreviewed dispatch reached upstream")
	}
}
