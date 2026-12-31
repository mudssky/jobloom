package jobloom

import (
	"errors"
	"io"
	"net/http"
	"time"
)

// Fixed per-Loom limits, shared by every mount. The SSE client must
// periodically refresh snapshots; there is no durable event history.
const (
	maxSubscribers = 32
	readerCapacity = 64
)

// HTTPHandler serves only the optional metrics and SSE GETs. A non-nil
// host authorizer must explicitly grant OpsRead on every request. This
// handler does not change the core Ops mount or start a listener.
func (m *Monitor) HTTPHandler(authorize func(*http.Request, Permission) error) http.Handler {
	auth := ops{authorize: authorize}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if r.Method != http.MethodGet || (path != "/api/v1/metrics" && path != "/api/v1/events") {
			writeErr(w, ErrNotFound)
			return
		}
		if authorize == nil {
			writeErr(w, ErrForbidden)
			return
		}
		if err := auth.allowed(r, OpsRead); err != nil {
			writeErr(w, err)
			return
		}
		if r.URL.ForceQuery || r.URL.RawQuery != "" {
			writeErr(w, ErrInvalidArgument)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if path == "/api/v1/events" {
			m.events(w, r)
			return
		}
		text, err := m.Metrics(r.Context())
		if err != nil {
			writeErr(w, ErrBackendUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, text)
	})
}

func (m *monitorState) subscribe() chan ObservationKind {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.streams) >= maxSubscribers {
		return nil
	}
	ch := make(chan ObservationKind, readerCapacity)
	m.streams[ch] = struct{}{}
	return ch
}

func (m *monitorState) unsubscribe(ch chan ObservationKind) {
	m.mu.Lock()
	delete(m.streams, ch)
	m.mu.Unlock()
}

// Bound a blocked socket write without imposing a lifetime on idle streams.
// Hosts wrapping ResponseWriter should provide Unwrap for ResponseController.
func writeEvent(w http.ResponseWriter, rc *http.ResponseController, frame string) error {
	err := rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err == nil {
		defer rc.SetWriteDeadline(time.Time{})
	} else if !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := io.WriteString(w, frame); err != nil {
		return err
	}
	return rc.Flush()
}

func (m *Monitor) events(w http.ResponseWriter, r *http.Request) {
	events := m.state.subscribe()
	if events == nil {
		writeErr(w, ErrRateLimited)
		return
	}
	defer m.state.unsubscribe(events)
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	rc := http.NewResponseController(w)
	if writeEvent(w, rc, ": ready\n\n") != nil {
		return
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for r.Context().Err() == nil {
		var frame string
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			frame = ": alive\n\n"
		case kind := <-events:
			// publish admits only the five closed invalidation kinds. Do
			// not serialize the richer local diagnostic observation.
			frame = "event: jobloom\ndata: {\"spec_version\":\"v1\",\"kind\":\"" + string(kind) + "\"}\n\n"
		}
		if writeEvent(w, rc, frame) != nil {
			return
		}
	}
}
