package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// WebhookConfig configures one outbound alert destination approved by the
// operator. Never accept Target from a Job, request or event. Zero values
// select the documented defaults; the host must enforce egress policy.
type WebhookConfig struct {
	Target           string        // Absolute HTTPS; HTTP only to literal loopback IPs.
	Capacity         int           // Waiting alerts, 1..4096. Default 64, plus one in flight.
	Timeout          time.Duration // Per request or sample, 1ms..60s. Default 5s.
	SampleInterval   time.Duration // Health and schedule polling, 1ms..24h. Default 30s.
	ScheduleFailures int           // First threshold crossing. Default 3.
	RescueSpike      int           // Leases recovered together. Default 10.
}

func (c *WebhookConfig) validate() error {
	if c.Capacity == 0 {
		c.Capacity = 64
	}
	if c.Timeout == 0 {
		c.Timeout = 5 * time.Second
	}
	if c.SampleInterval == 0 {
		c.SampleInterval = 30 * time.Second
	}
	if c.ScheduleFailures == 0 {
		c.ScheduleFailures = 3
	}
	if c.RescueSpike == 0 {
		c.RescueSpike = 10
	}
	if c.Capacity < 1 || c.Capacity > 4096 || c.Timeout < time.Millisecond || c.Timeout > time.Minute ||
		c.SampleInterval < time.Millisecond || c.SampleInterval > 24*time.Hour ||
		c.ScheduleFailures < 1 || c.RescueSpike < 1 || !webhookTarget(c.Target) {
		return ErrInvalidArgument
	}
	return nil
}

func webhookTarget(raw string) bool {
	if strings.ContainsAny(raw, "?#\\") || strings.IndexFunc(raw, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	}) >= 0 {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.User != nil || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return false
		}
	}
	if u.Scheme == "https" {
		return true
	}
	// Reject aliases, numeric shortcuts and normalized/mapped addresses.
	addr, err := netip.ParseAddr(u.Hostname())
	return u.Scheme == "http" && err == nil && addr.Zone() == "" && !addr.Is4In6() && addr.IsLoopback()
}

// WebhookStatus contains cumulative, process-local delivery counters.
// No destination, payload, response text or transport error is included.
type WebhookStatus struct {
	Active       bool
	Delivered    uint64 // Confirmed 2xx responses.
	Failed       uint64 // Unconfirmed, including redirects and timeouts.
	Dropped      uint64 // Not admitted because the bounded queue was full.
	SampleErrors uint64 // Failed schedule inventory reads.
}

// WebhookStatus returns a safe snapshot shared by all handles on this Loom.
func (m *Monitor) WebhookStatus() WebhookStatus {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	return m.state.status
}

type alertKind string

const (
	alertDead     alertKind = "job_dead"
	alertRescue   alertKind = "lease_rescued_spike"
	alertSchedule alertKind = "schedule_consecutive_failures"
	alertDegraded alertKind = "backend_degraded"
)

// This is the entire wire type; do not embed Observation or a store row.
type alert struct {
	Version string    `json:"spec_version"`
	Kind    alertKind `json:"kind"`
	Count   int       `json:"count"`
}

type webhookSink struct {
	queue       chan alert
	rescueSpike int
}

// Never consume the diagnostic channel or wait for network I/O on the
// settlement path. The queue is not closed; removing the sink stops offers.
func (s *monitorState) offerLocked(sink *webhookSink, kind alertKind, count int) {
	select {
	case sink.queue <- alert{Version: "v1", Kind: kind, Count: count}:
	default:
		s.status.Dropped++
	}
}

// RunWebhook supervises an optional sender until ctx is cancelled. At most
// one sender can be active per Loom. Stop abandons pending alerts; no
// attempt is replayed. Inspect WebhookStatus for delivery failures.
func (m *Monitor) RunWebhook(ctx context.Context, cfg WebhookConfig) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	s := m.state
	s.mu.Lock()
	if s.sink != nil {
		s.mu.Unlock()
		return ErrAlreadyExists
	}
	sink := &webhookSink{queue: make(chan alert, cfg.Capacity), rescueSpike: cfg.RescueSpike}
	s.sink = sink
	s.status.Active = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.sink = nil
		s.status.Active = false
		s.mu.Unlock()
	}()

	// No system proxy, cookie jar or transport shared with a browser.
	// A fresh connection per POST also disallows stale-connection retries.
	transport := &http.Transport{
		DialContext:     (&net.Dialer{Timeout: cfg.Timeout}).DialContext,
		MaxConnsPerHost: 1, DisableKeepAlives: true, DisableCompression: true,
		MaxResponseHeaderBytes: 16 << 10,
		TLSHandshakeTimeout:    cfg.Timeout, ResponseHeaderTimeout: cfg.Timeout,
	}
	defer transport.CloseIdleConnections()
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.sampleAlerts(ctx, cfg, sink)
	}()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case a := <-sink.queue:
			ok := deliverAlert(ctx, transport, cfg, a)
			s.mu.Lock()
			if ok {
				s.status.Delivered++
			} else {
				s.status.Failed++
			}
			s.mu.Unlock()
		}
	}
	// Built-in readers honor cancellation. Also bound the caller's wait
	// for a third-party reader that violates its context contract.
	select {
	case <-done:
		return nil
	case <-time.After(time.Second):
		return ErrBackendUnavailable
	}
}

func deliverAlert(ctx context.Context, transport *http.Transport, cfg WebhookConfig, a alert) bool {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	data, err := json.Marshal(a)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Target, bytes.NewReader(data))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	// RoundTrip performs one exchange; it does not handle redirects.
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func (m *Monitor) sampleAlerts(ctx context.Context, cfg WebhookConfig, sink *webhookSink) {
	ticker := time.NewTicker(cfg.SampleInterval)
	defer ticker.Stop()
	var degraded, failing bool
	s := m.state
	for ctx.Err() == nil {
		unhealthy := m.loom.Health().Degraded
		// Loss of the remote schedule authority may also prevent reads.
		// Send the positive signal now; a failed read cannot rearm it.
		if unhealthy && !degraded {
			s.mu.Lock()
			if s.sink == sink {
				s.offerLocked(sink, alertDegraded, 1)
			}
			s.mu.Unlock()
			degraded = true
		}
		sample, cancel := context.WithTimeout(ctx, cfg.Timeout)
		schedules, err := m.loom.backend.ListSchedules(sample)
		failed := err != nil || sample.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return
		}
		if failed {
			s.mu.Lock()
			s.status.SampleErrors++
			s.mu.Unlock()
		} else {
			degraded = unhealthy
			count := 0
			for _, row := range schedules {
				count = max(count, row.ConsecutiveFailures)
			}
			above := count >= cfg.ScheduleFailures
			if above && !failing {
				s.mu.Lock()
				if s.sink == sink {
					s.offerLocked(sink, alertSchedule, count)
				}
				s.mu.Unlock()
			}
			failing = above
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
