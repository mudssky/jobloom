package jobloom

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func streamCount(m *Monitor) int {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	return len(m.state.streams)
}

func TestMonitorHTTPReadBoundary(t *testing.T) {
	remote := &sampledStore{MemoryBackend: NewMemoryBackend()}
	app := New(WithBackend(remote))
	monitor := app.Monitor()
	for _, path := range []string{"metrics", "events"} {
		w := httptest.NewRecorder()
		app.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/"+path, nil))
		if w.Code != 404 {
			t.Fatal("extension leaked onto core handler")
		}
		opsRequest(t, monitor.HTTPHandler(nil), "GET", path, "", 403)
		denied := monitor.HTTPHandler(func(*http.Request, Permission) error { return errors.New("PRIVATE") })
		opsRequest(t, denied, "GET", path, "", 403)
		denied = monitor.HTTPHandler(func(*http.Request, Permission) error { return fmt.Errorf("PRIVATE: %w", ErrUnauthorized) })
		w = httptest.NewRecorder()
		denied.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/"+path, nil))
		if w.Code != 401 || w.Header().Get("WWW-Authenticate") != "Bearer" ||
			w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), "PRIVATE") {
			t.Fatal("invalid authentication failure response")
		}
	}
	allow := monitor.HTTPHandler(func(*http.Request, Permission) error { return nil })
	opsRequest(t, allow, "GET", "events?token=unverified", "", 400)
	opsRequest(t, allow, "GET", "metrics?x=1", "", 400)
	opsRequest(t, allow, "POST", "events", "", 404)
	opsRequest(t, allow, "GET", "health", "", 404)
	if remote.samples.Load() != 0 || streamCount(monitor) != 0 {
		t.Fatal("denial sampled store or registered an event reader")
	}
	remote.readFailure.Store(true)
	body := opsRequest(t, allow, "GET", "metrics", "", 503)
	if !strings.Contains(string(body), "backend_unavailable") {
		t.Fatal("store failure fabricated a zero-valued scrape")
	}
}

func readFrame(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	var out strings.Builder
	for {
		line, err := reader.ReadString('\n')
		checked(t, err)
		out.WriteString(line)
		if line == "\n" {
			return out.String()
		}
	}
}

func TestMonitorAuthenticatedWireAndDisconnect(t *testing.T) {
	app := New(WithServiceName("PRIVATE"))
	monitor := app.Monitor().WithPayloadRedactor(func(json.RawMessage) (json.RawMessage, error) {
		t.Error("wire invoked a private filter")
		return nil, nil
	})
	checked(t, app.RegisterJob("PRIVATE", func(ctx context.Context, j *Job) error {
		j.Result = json.RawMessage(`"PRIVATE"`)
		return nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	j, err := app.Enqueue(ctx, "PRIVATE", "PRIVATE", WithQueue("PRIVATE"), WithDedupKey("PRIVATE"), WithTraceParent("PRIVATE"))
	checked(t, err)
	bearer := "Bearer " + newID("test")
	server := httptest.NewServer(monitor.HTTPHandler(func(r *http.Request, p Permission) error {
		if r.Header.Get("Authorization") != bearer {
			return ErrUnauthorized
		}
		if p != OpsRead {
			return ErrForbidden
		}
		return nil
	}))
	defer server.Close()
	get := func(route string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/api/v1/"+route, nil)
		checked(t, err)
		req.Header.Set("Authorization", bearer)
		resp, err := server.Client().Do(req)
		checked(t, err)
		if resp.StatusCode != 200 || resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get("Access-Control-Allow-Origin") != "" {
			resp.Body.Close()
			t.Fatal("unexpected authorization or cache headers")
		}
		return resp
	}
	metrics := get("metrics")
	raw, err := io.ReadAll(metrics.Body)
	metrics.Body.Close()
	checked(t, err)
	if metrics.Header.Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" ||
		strings.Contains(string(raw), j.Job.ID) || !strings.Contains(string(raw), "jobloom_queue_depth 1\n") {
		t.Fatal("invalid scrape")
	}
	monitorSample(t, "metrics.txt", string(raw))
	first := get("events")
	defer first.Body.Close()
	second := get("events")
	defer second.Body.Close()
	if first.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" {
		t.Fatal("wrong SSE media type")
	}
	a, b := bufio.NewReader(first.Body), bufio.NewReader(second.Body)
	initial := readFrame(t, a)
	if initial != ": ready\n\n" || readFrame(t, b) != initial {
		t.Fatal("missing immediate ready comment")
	}
	_, err = app.RunOnce(ctx, "PRIVATE", 1)
	checked(t, err)
	event := readFrame(t, a)
	if event != "event: jobloom\ndata: {\"spec_version\":\"v1\",\"kind\":\"job_settled\"}\n\n" || readFrame(t, b) != event {
		t.Fatal("subscribers did not receive the same closed event")
	}
	if receive(t, app.Observe()).Kind != ObservedJob {
		t.Fatal("SSE consumed host diagnostics")
	}
	monitorSample(t, "events.sse", initial+event)
	first.Body.Close()
	eventually(t, func() bool { return streamCount(monitor) == 1 })
	for _, kind := range []ObservationKind{ObservedRescue, ObservedSchedule, ObservedLeadership, ObservedError} {
		app.emit(Observation{Kind: kind, Code: "PRIVATE"})
		if readFrame(t, b) != fmt.Sprintf("event: jobloom\ndata: {\"spec_version\":\"v1\",\"kind\":%q}\n\n", kind) {
			t.Fatal("unexpected public event fields")
		}
	}
	cancel()
	eventually(t, func() bool { return streamCount(monitor) == 0 })
}

func TestMonitorBoundedFanoutNeverBlocksWorkers(t *testing.T) {
	app := New()
	checked(t, app.RegisterJob("task", func(context.Context, *Job) error { return nil }))
	monitor := app.Monitor()
	// Saturate the ordinary diagnostic channel before attaching the streams.
	for range cap(app.events) {
		app.observeError(ErrInternal)
	}
	var fast chan ObservationKind
	for i := range maxSubscribers {
		reader := monitor.state.subscribe()
		if reader == nil {
			t.Fatal("lost subscription capacity")
		}
		defer monitor.state.unsubscribe(reader)
		if i == 0 {
			fast = reader
		}
	}
	allow := app.Monitor().HTTPHandler(func(*http.Request, Permission) error { return nil })
	opsRequest(t, allow, "GET", "events", "", 429)
	const count = readerCapacity * 4
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		for range count {
			if _, err := app.Enqueue(ctx, "task", nil); err != nil {
				done <- err
				return
			}
			if _, err := app.RunOnce(ctx, "default", 1); err != nil {
				done <- err
				return
			}
			select {
			case kind := <-fast:
				if kind != ObservedJob {
					done <- errors.New("missed event on responsive stream")
					return
				}
			case <-ctx.Done():
				done <- ctx.Err()
				return
			}
		}
		done <- nil
	}()
	checked(t, receive(t, done))
	monitorMetrics(t, monitor, fmt.Sprintf("jobloom_job_duration_seconds_count %d", count))
	if receive(t, app.Observe()).Kind != ObservedError {
		t.Fatal("diagnostic channel ownership changed")
	}
}
