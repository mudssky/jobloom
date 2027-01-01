package relay

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func clientFor(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	c, err := NewClient(s.URL+"/mount/", "upstream-test")
	must(t, err)
	return c
}

func TestEndpointValidation(t *testing.T) {
	for _, raw := range []string{"https://example.org", "https://example.org:443/tenant/%E4%B8%AD/", "http://127.0.0.1", "http://[::1]:8080/base/"} {
		c, err := NewClient(raw, "private-test")
		must(t, err)
		diagnostic := fmt.Sprintf("%v %+v %#v", c, c, c)
		if strings.Contains(diagnostic, "private-test") || strings.Contains(diagnostic, raw) {
			t.Fatal("credential or endpoint in diagnostic")
		}
	}
	for _, raw := range []string{
		"", "/relative", "//example.org", "ftp://example.org", "http://localhost", "http://example.org",
		"http://127.0.0.1.example.org", "http://127.0.0.1:0", "http://127.0.0.1:65536", "https://:443",
		"https://a:b@example.org", "https://example.org?", "https://example.org?a=b", "https://example.org#",
		"https://example.org/../admin", "https://example.org/%2E", "https://example.org/m/%252e%252e",
		"https://example.org/%2F", "https://example.org/%5C", "https://example.org/%00", "https://example.org//admin",
	} {
		if _, err := NewClient(raw, ""); err != jl.ErrInvalidArgument {
			t.Fatal("unsafe endpoint accepted")
		}
	}
	if _, err := NewClient("https://example.org", "bad\r\nheader"); err != jl.ErrInvalidArgument {
		t.Fatal("invalid credential accepted")
	}
}

// Exercise all public routes against the actual SDK handler, including
// opaque path IDs, filtered queries, a mixed retry selection and a manual run.
func TestClientAgainstMountedSDK(t *testing.T) {
	ctx := t.Context()
	l := jl.New(jl.WithServiceName("test"), jl.WithDispatchPolicy("test", func(context.Context, jl.DispatchAuthorization) error { return nil }))
	b := l.Backend()
	schedule := "抓 取&%2F?#"
	_, err := l.RegisterSchedule(ctx, jl.Every(schedule, time.Minute), func(context.Context) (string, error) {
		return "PRIVATE_SUMMARY", nil
	})
	must(t, err)
	newRun := func(q string) jl.Run {
		r, err := b.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Queue: q, RunConcurrency: 1, Items: []jl.SubmitRunItem{{ItemKey: "PRIVATE_ITEM"}}})
		must(t, err)
		return r
	}
	failed, pending := newRun("fail"), newRun("next")
	enqueue := func(q string) jl.Job {
		j, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Queue: q, Payload: json.RawMessage(`"PRIVATE_INPUT"`)})
		must(t, err)
		return j.Job
	}
	first, second := enqueue("fail"), enqueue("fail")
	waiting := enqueue("a & b")
	claims, err := b.Claim(ctx, jl.ClaimRequest{Queue: "fail", WorkerID: "worker", Limit: 3})
	must(t, err)
	if len(claims) != 3 {
		t.Fatal("fixture claims")
	}
	for _, c := range claims {
		_, err = b.FailOrRetry(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "PRIVATE_LABEL", "PRIVATE_TEXT", nil)
		must(t, err)
	}

	if ws, ok := b.(jl.WorkerStore); ok {
		_, err = ws.UpsertWorker(ctx, jl.WorkerRegistration{
			WorkerID: "worker_1", ServiceName: "test", Queues: []string{"default"}, JobTypes: []string{"fetch"},
			Concurrency: 2, Metadata: json.RawMessage(`{"note":"PRIVATE_META"}`),
		})
		must(t, err)
	}
	h := l.HTTPHandler(jl.WithOpsWrites(), jl.WithPublicLabels("PRIVATE_LABEL"), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
		if r.Header.Get("Authorization") != "Bearer upstream-test" {
			return jl.ErrUnauthorized
		}
		return nil
	}))
	c := clientFor(t, http.StripPrefix("/mount", h).ServeHTTP)
	seen := make(map[string]bool)
	do := func(key, id string, query url.Values, body string) object {
		t.Helper()
		r, ok := routes[key]
		if !ok {
			t.Fatal("unknown route")
		}
		method, pattern, _ := strings.Cut(key, " ")
		path := apiPrefix + strings.ReplaceAll(pattern, "{id}", url.PathEscape(id))
		status, raw, err := c.Do(ctx, method, path, query, []byte(body))
		if err != nil || status != r.status || bytes.Contains(raw, []byte("PRIVATE")) {
			t.Fatalf("route %s: status=%d err=%v", key, status, err)
		}
		seen[key] = true
		out, ok := parseObject(raw)
		if !ok {
			t.Fatal("invalid projected JSON")
		}
		return out
	}
	do("GET health", "", nil, "")
	do("GET schedules", "", nil, "")
	do("GET queues/stats", "", nil, "")
	do("POST queues/pause", "", nil, `{"queue":"bulk","job_type":"fetch"}`)
	do("GET queues/pauses", "", url.Values{"queue": {"bulk"}}, "")
	do("POST queues/resume", "", nil, `{"queue":"bulk","job_type":"fetch"}`)
	do("POST maintenance/expire", "", nil, "{}")
	deaths := do("GET jobs/dead", "", url.Values{"queue": {"fail"}, "limit": {"1"}}, "")
	if len(deaths["jobs"].([]any)) != 1 || deaths["next_cursor"] == nil {
		t.Fatal("missing filtered dead page")
	}
	do("POST jobs/replay", "", nil, `{"targets":[{"id":"missing","fencing_token":"9007199254740993"}]}`)
	workersResp := do("GET workers", "", url.Values{"status": {"online"}, "queue": {"default"}}, "")
	if len(workersResp["workers"].([]any)) != 1 {
		t.Fatal("expected projected worker")
	}
	do("POST schedules/{id}/pause", schedule, nil, "")
	do("POST schedules/{id}/resume", schedule, nil, "")
	do("POST schedules/{id}/run", schedule, nil, "")
	do("GET schedules/{id}/runs", schedule, nil, "")
	page := do("GET runs", "", url.Values{"limit": {"1"}}, "")
	cursor, ok := page["next_cursor"].(string)
	if !ok {
		t.Fatal("expected next page")
	}
	do("GET runs", "", url.Values{"limit": {"1"}, "cursor": {cursor}}, "")
	do("POST runs/{id}/pause", pending.ID, nil, "")
	do("POST runs/{id}/resume", pending.ID, nil, "")
	do("POST runs/{id}/clone", pending.ID, nil, "")
	do("POST runs/{id}/cancel", pending.ID, nil, "")
	do("POST runs/{id}/rerun-failed", failed.ID, nil, "")
	jobs := do("GET jobs", "", url.Values{"queue": {"a & b"}, "job_type": {"fetch"}, "status": {"pending"}}, "")
	if len(jobs["jobs"].([]any)) != 1 {
		t.Fatal("query lost escaping")
	}
	do("GET jobs/{id}/attempts", first.ID, nil, "")
	do("GET jobs/{id}/steps", first.ID, nil, "")
	do("POST jobs/{id}/cancel", waiting.ID, nil, "")
	do("POST jobs/{id}/retry", first.ID, nil, "")
	result := do("POST jobs/retry-batch", "", nil, `{"job_ids":["`+second.ID+`","missing"]}`)
	items := result["results"].([]any)
	if len(items) != 2 || items[0].(object)["ok"] != true || items[1].(object)["error"].(object)["code"] != "not_found" {
		t.Fatal("mixed retry outcomes changed")
	}
	do("POST configs", "", nil, `{"scope_type":"queue","scope_id":"a & b","config":{"local_limit":2},"expected_revision":0}`)
	do("GET configs", "", url.Values{"namespace": {"runtime"}, "scope_type": {"queue"}, "scope_id": {"a & b"}}, "")
	do("GET config-schemas", "", nil, "")
	do("POST configs/delete", "", nil, `{"scope_type":"queue","scope_id":"a & b"}`)
	do("POST schedules/declare", "", nil, `{"id":"dep","expected_revision":0,"queue":"side","job_type":"send","input":{"v":"PRIVATE_BLOB"},"interval_seconds":60}`)
	do("GET schedules/definitions", "", url.Values{"id": {"dep"}}, "")
	do("POST schedules/set-paused", "", nil, `{"id":"dep","expected_revision":1,"paused":true}`)
	do("POST schedules/dispatch", "", nil, `{"id":"dep","expected_revision":2,"request_id":"00000000000000000000000000000000"}`)
	do("POST schedules/unregister", "", nil, `{"id":"dep","expected_revision":2}`)
	do("GET schedules/{id}/deliveries", "dep", nil, "")
	do("GET runs/{id}/finishes", failed.ID, nil, "")
	if len(seen) != 37 || len(routes) != 37 {
		t.Fatal("missing v1 route")
	}
}

func TestPageQueriesMatchMountedSDK(t *testing.T) {
	h := jl.New().HTTPHandler()
	check := func(query url.Values, limit int) {
		t.Helper()
		op, _ := lookup("GET", apiPrefix+"jobs")
		valid := op.query(query)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", apiPrefix+"jobs?"+query.Encode(), nil))
		if limit == 0 {
			if valid || w.Code != 400 {
				t.Errorf("accepted invalid page: %v", query)
			}
		} else if !valid || op.limit != limit || w.Code != 200 {
			t.Errorf("wrong page limit or cursor rejected: %v", query)
		}
	}
	encode := func(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }
	check(nil, 50)
	check(url.Values{"limit": {"200"}, "cursor": {encode("99999999999999:job:末")}}, 200)
	check(url.Values{"limit": {"1"}, "cursor": {encode("0:" + strings.Repeat("a", 766))}}, 1)
	check(url.Values{"limit": {"1", "1"}}, 0)
	check(url.Values{"cursor": {encode("0:x"), encode("0:y")}}, 0)
	for _, limit := range []string{"", "+1", "01", "0", "201"} {
		check(url.Values{"limit": {limit}}, 0)
	}
	for _, cursor := range []string{
		"", "MDphYQ==", "MDphYR", // padding and nonzero unused base64 bits
		encode("01:x"), encode("-0:x"), encode("+1:x"), encode("-1:x"), encode("100000000000000:x"),
		encode("1"), encode("1:"), encode("1:.."), encode("1:x/y"), encode("1:x\x00"), encode("1:\xff"),
		encode("0:" + strings.Repeat("a", 767)),
	} {
		check(url.Values{"cursor": {cursor}}, 0)
	}
}

func TestARejectedRequestNeverLeavesTheProcess(t *testing.T) {
	var calls atomic.Int32
	c := clientFor(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1) })
	noAuth, err := NewClient(c.base, "")
	must(t, err)
	status, _, err := noAuth.Do(t.Context(), "POST", apiPrefix+"jobs/j/retry", nil, nil)
	if status != 401 || err != jl.ErrUnauthorized {
		t.Fatal("unauthenticated remote write")
	}
	for _, tc := range []struct {
		method, path string
		values       url.Values
		body         string
	}{
		{"HEAD", "health", nil, ""}, {"DELETE", "jobs/j/cancel", nil, ""}, {"GET", "jobs/j/retry", nil, ""},
		{"POST", "jobs/j/cancel", nil, "{}"}, {"GET", "jobs", nil, "{}"}, {"GET", "jobs?queue=ok", nil, ""},
		{"GET", "health", url.Values{"limit": {"1"}}, ""}, {"GET", "runs", url.Values{"queue": {"bad"}}, ""},
		{"GET", "jobs", url.Values{"limit": {"201"}}, ""}, {"GET", "jobs", url.Values{"limit": {"01"}}, ""},
		{"GET", "jobs", url.Values{"queue": {"a", "b"}}, ""}, {"GET", "jobs", url.Values{"status": {"failed"}}, ""},
		{"GET", "runs", url.Values{"status": {"dead"}}, ""}, {"GET", "jobs", url.Values{"cursor": {"MA"}}, ""},
		{"GET", "jobs", url.Values{"token": {"bad"}}, ""}, {"GET", "jobs/j/attempts", url.Values{"status": {"dead"}}, ""},
		{"GET", "jobs", url.Values{"job_type": {"bad\x00"}}, ""}, {"POST", "jobs/j/retry", url.Values{"limit": {"5"}}, ""},
	} {
		status, _, err := c.Do(t.Context(), tc.method, apiPrefix+tc.path, tc.values, []byte(tc.body))
		if err == nil || status != 400 && status != 404 {
			t.Fatalf("accepted invalid request %s %s", tc.method, tc.path)
		}
	}
	for _, id := range []string{"", ".", "..", "a/b", "%2e%2E", "%2f", "a%5cb", "%20", "%00", "%ff", "bad%", "raw?query", "#fragment"} {
		if _, _, err := c.Do(t.Context(), "POST", apiPrefix+"jobs/"+id+"/retry", nil, nil); err == nil {
			t.Fatal("accepted malformed path segment")
		}
	}
	for _, raw := range []string{
		`{}`, `{"job_ids":[]}`, `{"job_ids":["x","x"]}`, `{"job_ids":["x"],"job_ids":["y"]}`,
		`{"job_ids":["x"],"extra":true}`, `{"JOB_IDS":["x"]}`, `{"job_ids":["../x"]}`,
		`{"job_ids":[null]}`, `{"job_ids":[1]}`, `{"job_ids":["x"]} {}`,
		`{"job_ids":["` + strings.Repeat("a", 256) + `"]}`, strings.Repeat(" ", maxBody) + `{"job_ids":["ok"]}`,
	} {
		if _, _, err := c.Do(t.Context(), "POST", apiPrefix+"jobs/retry-batch", nil, []byte(raw)); err != jl.ErrInvalidArgument {
			t.Fatal("accepted invalid retry batch")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("rejected request reached a target")
	}
}
