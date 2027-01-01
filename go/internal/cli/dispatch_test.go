package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
