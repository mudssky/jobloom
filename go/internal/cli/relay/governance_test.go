package relay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

func TestGovernanceFederationRequiresBothGrants(t *testing.T) {
	var calls atomic.Int32
	app := jl.New()
	h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer PRIVATE_UPSTREAM" || r.Header.Get("Cookie") != "" {
			return jl.ErrUnauthorized
		}
		return nil
	}))
	up := httptest.NewServer(h)
	defer up.Close()
	gateway := func(caller, target string) http.Handler {
		t.Helper()
		values := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": caller,
			"JOBLOOM_UPSTREAM_A_TOKEN": "PRIVATE_UPSTREAM", "JOBLOOM_UPSTREAM_A_SCOPES": target}
		g, err := NewFederation("a="+up.URL, true, values.get)
		must(t, err)
		return g
	}
	const all = "ops:read,ops:control,ops:replay,ops:maintenance"
	const base = "/services/a/api/v1/"
	const target = `{"queue":"bulk","job_type":"fetch"}`
	const replay = `{"targets":[{"id":"j","fencing_token":"9007199254740993"}]}`
	g := gateway(all, all)
	if body := request(t, g, "GET", "/services?permissions=1", "PRIVATE_UI", "", 200); !strings.Contains(body, "ops:maintenance") {
		t.Fatal("maintenance grant missing from inventory")
	}
	for _, op := range []struct{ path, body, permission string }{
		{"queues/pause", target, "ops:control"}, {"queues/resume", target, "ops:control"},
		{"jobs/replay", replay, "ops:replay"}, {"maintenance/expire", "{}", "ops:maintenance"},
	} {
		for _, grant := range strings.Split(all, ",") {
			if grant == op.permission {
				continue
			}
			request(t, gateway(grant, all), "POST", base+op.path, "PRIVATE_UI", op.body, 403)
			request(t, gateway(all, grant), "POST", base+op.path, "PRIVATE_UI", op.body, 403)
		}
		request(t, g, "POST", base+op.path+"?&", "PRIVATE_UI", op.body, 400)
		request(t, g, "POST", base+op.path, "PRIVATE_UI", "null", 400)
	}
	for _, path := range []string{"jobs/dead?status=dead", "jobs/dead?limit=101", "jobs/dead?error_code=PRIVATE",
		"queues/pauses?job_type=fetch", "queues/pauses?queue=x&queue=y", "jobs/dead?finished_before=bad"} {
		request(t, g, "GET", base+path, "PRIVATE_UI", "", 400)
	}
	request(t, g, "POST", base+"jobs/replay", "PRIVATE_UI", `{"targets":[{"id":"j","fencing_token":"1","fencing_token":"2"}]}`, 400)
	request(t, g, "POST", base+"maintenance/expire", "PRIVATE_UI", `{"workers_ms":1}`, 400)
	request(t, g, "POST", base+"queues/pause", "PRIVATE_UI", `{"queue":"q","job_type":null}`, 400)
	if calls.Load() != 0 {
		t.Fatal("denied or malformed governance command reached upstream")
	}
	request(t, g, "POST", base+"queues/pause", "PRIVATE_UI", target, 200)
	view := request(t, g, "GET", base+"queues/pauses?queue=bulk", "PRIVATE_UI", "", 200)
	if !strings.Contains(view, `"job_type":"fetch"`) {
		t.Fatal("missing queue-local pause")
	}
	request(t, g, "POST", base+"queues/resume", "PRIVATE_UI", target, 200)
	request(t, g, "GET", base+"jobs/dead", "PRIVATE_UI", "", 200)
	request(t, g, "POST", base+"jobs/replay", "PRIVATE_UI", replay, 200)
	request(t, g, "POST", base+"maintenance/expire", "PRIVATE_UI", `{"limit":1}`, 200)
	if calls.Load() != 6 {
		t.Fatal("missing or repeated upstream operation")
	}
}

func TestGovernanceRelayCannotConfirmAnotherTarget(t *testing.T) {
	for _, tc := range []struct{ path, body, reply string }{
		{"queues/pause", `{"queue":"a"}`, `{"queue":"b","paused":true}`},
		{"queues/pause", `{"queue":"a","job_type":"f"}`, `{"queue":"a","paused":true}`},
		{"queues/resume", `{"queue":"a"}`, `{"queue":"a","paused":true}`},
		{"queues/resume", `{"queue":"a"}`, `{"queue":"a","job_type":null,"paused":false}`},
		{"jobs/replay", `{"targets":[{"id":"j","fencing_token":"9007199254740993"}]}`, `{"results":[{"id":"other","ok":true}]}`},
		{"maintenance/expire", `{"limit":1}`, `{"expired":2}`},
		{"maintenance/expire", "{}", `{"expired":0,"workers":3}`},
	} {
		var count atomic.Int32
		client := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
			count.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, tc.reply)
		})
		status, body, err := client.Do(t.Context(), "POST", apiPrefix+tc.path, nil, []byte(tc.body))
		if !jl.IsCode(err, "outcome_unknown") || status != 503 || body != nil || count.Load() != 1 {
			t.Fatal("unsafe or repeated receipt for", tc.path)
		}
	}
}
