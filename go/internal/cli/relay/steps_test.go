package relay

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const timeline = `{"job_id":"j","present":true,"steps":[{"ordinal":1,"label":"PRIVATE_label","size_bytes":4,"committed_attempt":"9007199254740993","committed_at":"2026-01-01T00:00:00.003Z","reused_attempt":"9007199254740994","reused_at":"2026-01-01T00:00:00.002Z"}]}`

func TestStepGatewayAuthorizationAndProjection(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer PRIVATE_UPSTREAM" || r.URL.Path != "/api/v1/jobs/j/steps" {
			t.Error("wrong upstream or credential")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, timeline)
	}))
	defer server.Close()
	service := func(caller, target string) http.Handler {
		e := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": caller, "JOBLOOM_UPSTREAM_A_SCOPES": target, "JOBLOOM_UPSTREAM_A_TOKEN": "PRIVATE_UPSTREAM"}
		h, err := NewFederation("a="+server.URL, false, e.get)
		must(t, err)
		return h
	}
	path := "/services/a/api/v1/jobs/j/steps"
	h := service("ops:read", "ops:read")
	request(t, h, "GET", path, "", "", 401)
	request(t, service("ops:control", "ops:read"), "GET", path+"?limit=1", "PRIVATE_UI", "", 403)
	request(t, service("ops:read", "ops:control"), "GET", path+"?limit=1", "PRIVATE_UI", "", 403)
	request(t, h, "GET", path+"?limit=1", "PRIVATE_UI", "", 400)
	for _, denied := range []http.Handler{service("ops:control", "ops:read"), service("ops:read", "ops:control")} {
		request(t, denied, "GET", strings.Replace(path, "/j/", "/%2F/", 1), "PRIVATE_UI", "", 403)
	}
	if calls.Load() != 0 {
		t.Fatal("forbidden call reached store")
	}
	data := request(t, h, "GET", path, "PRIVATE_UI", "", 200)
	if calls.Load() != 1 || !strings.Contains(data, `"label":null`) || !strings.Contains(data, `"reused_attempt":"9007199254740994"`) {
		t.Fatal("unsafe or imprecise metadata")
	}
}

func TestStepRelayRejectsMalformedTimelines(t *testing.T) {
	op, err := lookup("GET", apiPrefix+"jobs/j/steps")
	if err != nil {
		t.Fatal(err)
	}
	bad := func(raw string) {
		t.Helper()
		status, body, err := op.reply(200, []byte(raw), "")
		if err == nil || status != 503 || len(body) != 0 {
			t.Fatal("invalid upstream step response accepted")
		}
	}
	for _, kv := range [][2]string{
		{`"j"`, `"other"`}, {`"j"`, `"j","job_id":"j"`}, {`true`, `false`}, {`true`, `true,"next_cursor":"x"`},
		{`"ordinal":1`, `"ordinal":2`}, {`"ordinal":1`, `"ordinal":1,"result_json":"PRIVATE"`},
		{`"ordinal":1`, `"ordinal":1,"step_key":"x@v1"`}, {`"label":"PRIVATE_label",`, ``},
		{`"PRIVATE_label"`, `"\ud800"`}, {`"PRIVATE_label"`, `" x"`}, {`"size_bytes":4`, `"size_bytes":4097`},
		{`"9007199254740993"`, `"9223372036854775808"`}, {`"9007199254740993"`, `9007199254740993`},
		{`"9007199254740993"`, `"0"`}, {`"9007199254740993"`, `"01"`}, {`"9007199254740994"`, `"9007199254740993"`},
		{`"9007199254740994"`, `null`}, {`"2026-01-01T00:00:00.002Z"`, `null`}, {`.003Z`, `Z`},
	} {
		bad(strings.Replace(timeline, kv[0], kv[1], 1))
	}
	for _, tc := range []struct{ n, size int }{{33, 1}, {5, 4096}} {
		var rows []string
		for i := range tc.n {
			rows = append(rows, fmt.Sprintf(`{"ordinal":%d,"label":null,"size_bytes":%d,"committed_attempt":"1","committed_at":"2026-01-01T00:00:00.003Z","reused_attempt":null,"reused_at":null}`, i+1, tc.size))
		}
		bad(`{"job_id":"j","present":true,"steps":[` + strings.Join(rows, ",") + `]}`)
	}
}

func TestLegacyStepRouteAbsence(t *testing.T) {
	client := clientFor(t, http.NotFound)
	status, raw, err := client.Do(t.Context(), "GET", apiPrefix+"jobs/j/steps", nil, nil)
	if status != 404 || err == nil || len(raw) != 0 {
		t.Fatal("legacy route absence became an outage")
	}
}
