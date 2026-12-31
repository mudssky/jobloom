package relay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A missing peer must not cause failover to a different service, and a caller
// with inventory access cannot override the upstream's resource decision.
func TestFederatedReadBoundaries(t *testing.T) {
	offline := httptest.NewServer(http.NotFoundHandler())
	offline.Close()
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer PRIVATE_READER" || r.Method != "GET" {
			t.Error("credential or method crossed the service boundary")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/jobs":
			io.WriteString(w, `{"jobs":[`+strings.TrimSuffix(jobJSON("visible", "pending"), "}")+`,"payload_json":{"note":"PRIVATE"},"trace_parent":"PRIVATE"}]}`)
		case "/api/v1/jobs/hidden/attempts":
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `{"code":"forbidden","message":"PRIVATE"}`)
		default:
			t.Error("unexpected upstream route")
		}
	}))
	defer live.Close()
	config := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UPSTREAM_LIVE_TOKEN": "PRIVATE_READER"}
	gateway, err := NewFederation("offline="+offline.URL+",live="+live.URL, false, config.get)
	must(t, err)
	get := func(path string, status int) string {
		return request(t, gateway, "GET", "/services/"+path, "PRIVATE_UI", "", status)
	}
	get("missing/api/v1/jobs", 404)
	get("offline/api/v1/jobs", 503)
	get("live/api/v1/jobs/hidden/attempts", 403)
	request(t, gateway, "POST", "/services/live/api/v1/jobs/visible/cancel", "PRIVATE_UI", "", 403)
	if !strings.Contains(get("live/api/v1/jobs", 200), `"id":"visible"`) {
		t.Fatal("healthy peer lost after unrelated failures")
	}
}
