package jobloom

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func opsRequest(t *testing.T, h http.Handler, method, path, body string, status int) []byte {
	t.Helper()
	r := httptest.NewRequest(method, "/api/v1/"+path, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("%s %s got %d, want %d: %s", method, path, w.Code, status, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "PRIVATE") {
		t.Fatal("Ops leaked an internal field")
	}
	return w.Body.Bytes()
}

func grant(scope Permission) HTTPOption {
	return WithOpsAuthorizer(func(_ *http.Request, p Permission) error {
		if scope == p || p == OpsRead {
			return nil
		}
		return ErrForbidden
	})
}

func TestOpsCapabilitiesAndSafeErrors(t *testing.T) {
	l := New()
	const path = "jobs/no-such-id/retry"
	for _, h := range []http.Handler{
		l.HTTPHandler(), l.HTTPHandler(WithOpsWrites()), l.HTTPHandler(grant(OpsReplay)),
		l.HTTPHandler(WithOpsWrites(), grant(OpsControl)),
		ReadOnlyHTTPHandler(l.Backend(), l.Health, WithOpsWrites(), grant(OpsReplay)),
	} {
		opsRequest(t, h, "POST", path, "", 403)
	}
	h := l.HTTPHandler(WithOpsWrites(), grant(OpsReplay))
	opsRequest(t, h, "POST", path, "", 404)
	opsRequest(t, h, "POST", "runs/missing/cancel", "", 403)
	opsRequest(t, h, "POST", "runs/missing/clone", "", 404)
	opsRequest(t, h, "POST", "runs/missing/rerun-failed", "", 404)
	h = l.HTTPHandler(WithOpsWrites(), grant(OpsControl))
	opsRequest(t, h, "POST", "runs/missing/clone", "", 403)
	opsRequest(t, h, "POST", "schedules/missing/run", "", 503)
	opsRequest(t, h, "POST", "jobs/invalid%2Fsegment/cancel", "", 400)
	h = l.HTTPHandler(WithOpsAuthorizer(func(*http.Request, Permission) error { return fmt.Errorf("PRIVATE: %w", ErrUnauthorized) }))
	opsRequest(t, h, "GET", "jobs", "", 401)
	for _, test := range []struct {
		err    error
		status int
		code   string
	}{
		{fmt.Errorf("PRIVATE: %w", ErrFencingMismatch), 409, "fencing_mismatch"},
		{fmt.Errorf("PRIVATE: %w", ErrInvalidTransition), 409, "invalid_state_transition"},
		{ErrAlreadyExists, 409, "already_exists"},
		{ErrOutcomeUnknown, 503, "outcome_unknown"},
		{ErrBackendUnavailable, 503, "backend_unavailable"},
		{ErrRateLimited, 429, "rate_limited"},
		{&CodedError{Code: "internal_error", Message: "PRIVATE"}, 500, "internal_error"},
		{&CodedError{Code: "unknown", Message: "PRIVATE"}, 500, "internal_error"},
		{errors.New("PRIVATE"), 500, "internal_error"},
	} {
		w := httptest.NewRecorder()
		writeErr(w, test.err)
		var e CodedError
		if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil || w.Code != test.status || e.Code != test.code || strings.Contains(e.Message, "PRIVATE") {
			t.Fatal(test.code, "unsafe error mapping")
		}
	}
	for _, reason := range []string{"", "PRIVATE"} {
		l := New(WithBackend(NewRedisMemoryFallback(reason)))
		var snapshot HealthSnapshot
		body := opsRequest(t, l.HTTPHandler(), "GET", "health", "", 200)
		if err := json.Unmarshal(body, &snapshot); err != nil || !snapshot.Degraded || snapshot.BackendMode != BackendModeRedisMemoryFallback {
			t.Fatal("lost fallback state")
		}
	}
}

func TestOpsUnpagedReads(t *testing.T) {
	l := New()
	h := l.HTTPHandler()
	if body := opsRequest(t, h, "GET", "schedules", "", 200); strings.TrimSpace(string(body)) != `{"schedules":[]}` {
		t.Fatal("expected an empty schedule inventory")
	}
	for _, id := range []string{"c", "f", "a", "d", "b", "e"} {
		if _, err := l.Backend().UpsertSchedule(t.Context(), Every(id, time.Minute), nil); err != nil {
			t.Fatal(err)
		}
	}
	var inventory struct{ Schedules []scheduleView }
	body := opsRequest(t, h, "GET", "schedules?", "", 200)
	if err := json.Unmarshal(body, &inventory); err != nil || len(inventory.Schedules) != 6 || strings.Contains(string(body), "next_cursor") {
		t.Fatal("expected a complete schedule inventory without a cursor")
	}
	for i, row := range inventory.Schedules {
		if row.ID != string("abcdef"[i]) {
			t.Fatal("schedule order changed")
		}
	}
	opsRequest(t, h, "GET", "schedules/a/runs?limit=5", "", 200)

	// Invalid queries must be rejected before any reader or health callback.
	guarded := NewMemoryBackendWithClock(func() time.Time {
		t.Fatal("unexpected store read")
		return time.Time{}
	})
	noReads := ReadOnlyHTTPHandler(guarded, func() HealthSnapshot {
		t.Fatal("unexpected health callback")
		return HealthSnapshot{}
	})
	unauthorized := l.HTTPHandler(WithOpsAuthorizer(func(*http.Request, Permission) error { return ErrUnauthorized }))
	forbidden := l.HTTPHandler(WithOpsAuthorizer(func(*http.Request, Permission) error { return ErrForbidden }))
	for _, path := range []string{"health", "queues/stats", "schedules"} {
		opsRequest(t, h, "GET", path+"?", "", 200)
		opsRequest(t, unauthorized, "GET", path+"?limit=5", "", 401)
		opsRequest(t, forbidden, "GET", path+"?limit=5", "", 403)
		for _, query := range []string{"limit=5", "limit=", "cursor=x", "limit=1&limit=2", "other=PRIVATE", "&"} {
			body := opsRequest(t, noReads, "GET", path+"?"+query, "", 400)
			var problem CodedError
			if err := json.Unmarshal(body, &problem); err != nil || problem.Code != ErrInvalidArgument.Code {
				t.Fatal("wrong query rejection")
			}
		}
	}
}

func TestOpsPageLookaheadAndBoundary(t *testing.T) {
	page, _, err := queryPage(httptest.NewRequest("GET", "/api/v1/jobs", nil))
	if err != nil || page.Limit != 51 || page.Before != nil {
		t.Fatal("expected 50 rows and one lookahead by default")
	}
	cursor := base64.RawURLEncoding.EncodeToString([]byte("99999999999999:job:末"))
	page, _, err = queryPage(httptest.NewRequest("GET", "/api/v1/jobs?limit=200&cursor="+cursor, nil))
	if err != nil || page.Limit != 201 || page.Before == nil || page.Before.ID != "job:末" ||
		page.Before.Time != time.UnixMilli(99_999_999_999_999).UTC() {
		t.Fatal("lost the final millisecond, ID suffix or maximum page lookahead")
	}
}

func TestOpsPaginationAndPrecision(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := NewMemoryBackendWithClock(func() time.Time { return now })
	l := New(WithBackend(m))
	for i := range 4 {
		_, err := l.SubmitRun(ctx, SubmitRunRequest{TaskType: "f", Queue: "q", Items: []SubmitRunItem{{ItemKey: "PRIVATE", Payload: json.RawMessage(`"PRIVATE"`)}}, Metadata: json.RawMessage(`"PRIVATE"`)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = l.Enqueue(ctx, "other", i, WithQueue("q")); err != nil {
			t.Fatal(err)
		}
	}
	h := l.HTTPHandler()
	for _, test := range []struct{ path, key string }{
		{"jobs?queue=q&job_type=f&status=pending&limit=2", "jobs"},
		{"runs?status=pending&limit=2", "runs"},
	} {
		var ids []string
		path := test.path
		for n := range 2 {
			body := opsRequest(t, h, "GET", path, "", 200)
			var page map[string]json.RawMessage
			if err := json.Unmarshal(body, &page); err != nil {
				t.Fatal(err)
			}
			var rows []struct {
				ID   string
				Type string `json:"job_type"`
			}
			if err := json.Unmarshal(page[test.key], &rows); err != nil || len(rows) != 2 {
				t.Fatal("pages not bounded")
			}
			for _, row := range rows {
				if test.key == "jobs" && row.Type != "f" {
					t.Fatal("job_type filter ignored")
				}
				ids = append(ids, row.ID)
			}
			if n == 1 {
				if _, ok := page["next_cursor"]; ok {
					t.Fatal("cursor beyond end")
				}
				break
			}
			var cursor string
			if err := json.Unmarshal(page["next_cursor"], &cursor); err != nil {
				t.Fatal(err)
			}
			value, err := base64.RawURLEncoding.DecodeString(cursor)
			if err != nil || string(value) != "1767225600000:"+rows[1].ID {
				t.Fatal("not a canonical cursor")
			}
			path += "&cursor=" + cursor
		}
		slices.Reverse(ids)
		if !slices.IsSorted(ids) || len(slices.Compact(ids)) != 4 {
			t.Fatal("tie-breaking order or duplicate")
		}
	}
	wrongTime := base64.RawURLEncoding.EncodeToString([]byte("01:abc"))
	for _, path := range []string{"jobs?limit=201", "jobs?limit=0", "jobs?limit=not-a-number", "jobs?status=failed", "jobs?status=dead&status=dead",
		"jobs?cursor=abc!", "jobs?cursor=" + wrongTime, "jobs?queue=", "runs?status=dead", "runs?limit=-1", "jobs/j/attempts?limit=301", "schedules/q/runs?limit=0"} {
		opsRequest(t, h, "GET", path, "", 400)
	}
	opsRequest(t, h, "GET", "jobs/missing/attempts", "", 404)
	opsRequest(t, h, "GET", "schedules/missing/runs", "", 404)
	empty := opsRequest(t, h, "GET", "runs?status=failed", "", 200)
	if strings.TrimSpace(string(empty)) != `{"runs":[]}` {
		t.Fatal("empty collection must be []")
	}
	// A JS Number loses this token. Seed it only through this in-package fixture.
	out, err := l.Enqueue(ctx, "private", nil)
	if err != nil {
		t.Fatal(err)
	}
	m.jobs[out.Job.ID].FencingToken = 9007199254740992
	claims, err := m.Claim(ctx, ClaimRequest{WorkerID: "PRIVATE"})
	if err != nil || len(claims) != 1 {
		t.Fatal(err)
	}
	phase := strings.Repeat("读", 64)
	if err = m.Heartbeat(ctx, out.Job.ID, claims[0].Attempt.ID, claims[0].Job.FencingToken, time.Second, phase); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"jobs?job_type=private", "jobs/" + out.Job.ID + "/attempts"} {
		body := string(opsRequest(t, h, "GET", path, "", 200))
		if !strings.Contains(body, `"fencing_token":"9007199254740993"`) || strings.Contains(body, phase) {
			t.Fatal("unsafe projection")
		}
		body = string(opsRequest(t, l.HTTPHandler(WithPublicLabels(phase)), "GET", path, "", 200))
		if !strings.Contains(body, `"phase":"`+phase+`"`) {
			t.Fatal("opted-in phase missing")
		}
	}
}

func TestOpsBatchRetryValidationAndResults(t *testing.T) {
	ctx := t.Context()
	l := New()
	out, err := l.Enqueue(ctx, "t", "PRIVATE", WithDedupKey("PRIVATE"))
	if err != nil {
		t.Fatal(err)
	}
	claims, err := l.Backend().Claim(ctx, ClaimRequest{WorkerID: "a"})
	if err != nil || len(claims) != 1 {
		t.Fatal(err)
	}
	id := out.Job.ID
	if _, err = l.Backend().FailOrRetry(ctx, id, claims[0].Attempt.ID, claims[0].Job.FencingToken, "PRIVATE", "PRIVATE", nil); err != nil {
		t.Fatal(err)
	}
	h := l.HTTPHandler(WithOpsWrites(), grant(OpsReplay))
	const path = "jobs/retry-batch"
	ids := make([]string, 101)
	for i := range ids {
		ids[i] = fmt.Sprint(i)
	}
	tooMany, _ := json.Marshal(map[string]any{"job_ids": ids})
	for _, body := range []string{
		"{}", `{"job_ids":[]}`, `{"job_ids":[""]}`, `{"job_ids":["` + id + `",""]}`,
		`{"job_ids":["` + id + `","` + id + `"]}`, `{"job_ids":["` + id + `"],"extra":true}`,
		`{"job_ids":["x"],"job_ids":["` + id + `"]}`, `{"job_ids":["` + id + `"]}{}`, string(tooMany),
		`{"job_ids":["` + id + `"]}` + strings.Repeat(" ", 64<<10),
	} {
		opsRequest(t, h, "POST", path, body, 400)
	}
	j, err := l.Backend().GetJob(ctx, id)
	if err != nil || j.Status != JobStatusDead {
		t.Fatal("partial write before validation")
	}
	body := opsRequest(t, h, "POST", path, `{"job_ids":["`+id+`","missing"]}`, 200)
	var res struct{ Results []retryResult }
	if err := json.Unmarshal(body, &res); err != nil || len(res.Results) != 2 {
		t.Fatal(err)
	}
	first, last := res.Results[0], res.Results[1]
	if !first.OK || first.ID != id || first.Error != nil || last.OK || last.ID != "missing" || last.Error == nil || last.Error.Code != "not_found" {
		t.Fatal("wrong per-item outcomes")
	}
	opsRequest(t, h, "POST", "jobs/"+id+"/retry", "", 409)
	opsRequest(t, l.HTTPHandler(WithOpsWrites(), grant(OpsControl)), "POST", "jobs/"+id+"/cancel", "", 200)
}

func TestOpsAsynchronousManualRun(t *testing.T) {
	l := New()
	started, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	if _, err := l.RegisterSchedule(t.Context(), Every("task", time.Minute), func(ctx context.Context) (string, error) {
		close(started)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-release:
			return "PRIVATE", nil
		}
	}); err != nil {
		t.Fatal(err)
	}
	h := l.HTTPHandler(WithOpsWrites(), grant(OpsControl))
	opsRequest(t, h, "POST", "schedules/task/pause", "", 200)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(ctx, "POST", "/api/v1/schedules/task/run", nil)
	done := make(chan struct{})
	go func() { defer close(done); h.ServeHTTP(w, r) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("accepted request waited for callback")
	}
	cancel()
	var exec ScheduleRun
	if err := json.Unmarshal(w.Body.Bytes(), &exec); err != nil || w.Code != 202 || exec.Status != ScheduleRunRunning || exec.TriggerSource != TriggerManual {
		t.Fatal("missing accepted state")
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("callback not started")
	}
	opsRequest(t, h, "POST", "schedules/task/run", "", 409)
	close(release)
	deadline := time.Now().Add(3 * time.Second)
	for {
		history, err := l.Backend().ListScheduleRuns(t.Context(), "task", Page{})
		if err != nil {
			t.Fatal(err)
		}
		if len(history) == 1 && history[0].Status == ScheduleRunCompleted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("request cancellation interrupted admitted callback")
		}
		time.Sleep(time.Millisecond)
	}
	opsRequest(t, h, "POST", "schedules/task/resume", "", 200)
	opsRequest(t, h, "GET", "schedules", "", 200)
	opsRequest(t, h, "GET", "schedules/task/runs?limit=1", "", 200)
}
