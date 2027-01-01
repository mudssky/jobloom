package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func TestJobStepsDirectAndRemote(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/steps.db"
	b, err := sqlite.Open(ctx, sqlite.Config{DSN: path, AutoMigrate: true})
	check(t, err)
	defer b.Close()
	out, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Payload: json.RawMessage(`"INPUT_SENTINEL"`)})
	check(t, err)
	rows, err := b.Claim(ctx, jl.ClaimRequest{WorkerID: "worker"})
	check(t, err)
	check(t, b.CommitStep(ctx, rows[0].StepProof(), "SECRET_SENTINEL@v1", json.RawMessage(`"SECRET_SENTINEL"`), "SECRET_SENTINEL"))
	server := httptest.NewServer(jl.ReadOnlyHTTPHandler(b, nil, jl.WithPublicLabels("SECRET_SENTINEL")))
	defer server.Close()
	for _, remote := range []bool{false, true} {
		source := map[string]string{"JOBLOOM_DSN": "sqlite:" + path}
		args := []string{"job", "steps", out.Job.ID}
		if remote {
			source = nil
			args = append(args, "--endpoint", server.URL)
		}
		table := invoke(t, source, args...)
		if !strings.Contains(table, "COMMITTED_ATTEMPT") || !strings.Contains(table, "PRESENT") {
			t.Fatal("incomplete checkpoint table")
		}
		payload := invoke(t, source, append(args, "--json")...)
		if !strings.Contains(payload, `"committed_attempt":"1"`) || !strings.Contains(payload, `"label":null`) {
			t.Fatal("step metadata missing or unsafe")
		}
		args[2] = "gone"
		if !strings.Contains(invoke(t, source, append(args, "--json")...), `"present":false`) {
			t.Fatal("lost missing Job state")
		}
	}
}

func TestJobStepsRejectsOverexposedRemote(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"job_id":"j","present":true,"steps":[],"result_json":"SECRET_SENTINEL"}`))
	}))
	defer server.Close()
	reject(t, nil, "backend_unavailable", "job", "steps", "j", "--endpoint", server.URL)
}
