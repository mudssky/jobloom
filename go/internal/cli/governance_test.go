package cli

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func TestGovernanceCommandsDoNotMutateDirectStorage(t *testing.T) {
	path := t.TempDir() + "/ops.db"
	ctx := t.Context()
	b, err := sqlite.Open(ctx, sqlite.Config{DSN: path, AutoMigrate: true})
	check(t, err)
	defer b.Close()
	_, err = b.PauseJobType(ctx, "bulk", "fetch")
	check(t, err)
	source := map[string]string{"JOBLOOM_DSN": "sqlite:" + path}
	if result := invoke(t, source, "queue", "pauses", "--queue", "bulk", "--json"); !strings.Contains(result, `"job_type":"fetch"`) {
		t.Fatal("missing direct pause")
	}
	if result := invoke(t, source, "job", "dead", "--json"); !strings.Contains(result, `"jobs":[]`) {
		t.Fatal("missing direct preview")
	}
	reject(t, source, "forbidden", "queue", "pause", "--queue", "bulk")
	reject(t, source, "forbidden", "queue", "resume", "--queue", "bulk", "--job-type", "fetch")
	reject(t, source, "forbidden", "job", "replay")
	reject(t, source, "invalid_argument", "job", "dead", "--limit", "101")
	reject(t, source, "invalid_argument", "queue", "pause", "--job-type", "f")
	reject(t, source, "invalid_argument", "job", "replay", "--queue", "bulk")
	reject(t, source, "invalid_argument", "job", "replay", "job-id")
	rows, err := b.ListQueuePauses(ctx, jl.QueuePauseFilter{})
	check(t, err)
	if len(rows) != 1 || rows[0].JobType != "fetch" {
		t.Fatal("direct control modified a pause")
	}
}

func TestReplayRejectsUnconfirmedInputBeforeSend(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer up.Close()
	reject(t, nil, "unauthorized", "job", "replay", "--endpoint", up.URL)
	vars := env(map[string]string{"JOBLOOM_TOKEN": "PRIVATE"})
	for _, body := range []string{"", `{"queue":"q"}`, `{"job_ids":["x"]}`, `[{"id":"x","fencing_token":"1"}]`,
		`{"targets":[{"id":"x","fencing_token":1}]}`, `{"targets":[{"id":"x","fencing_token":"01"}]}`,
		`{"targets":[{"id":"x","fencing_token":"1"},{"id":"x","fencing_token":"2"}]}`, strings.Repeat(" ", 64<<10) + "{}"} {
		var out, fail bytes.Buffer
		status := RunWithInput(t.Context(), []string{"job", "replay", "--endpoint", up.URL, "--json"}, vars, strings.NewReader(body), &out, &fail)
		if status != 2 || out.Len() != 0 || !strings.Contains(fail.String(), "invalid_argument") {
			t.Fatal("unconfirmed input accepted")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("CLI sent an unreviewed confirmation")
	}
}
