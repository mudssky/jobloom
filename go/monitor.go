package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

// Monitor is an opt-in, per-Loom registry. It does not start a worker,
// HTTP listener, scraper or outbound connection.
type Monitor struct {
	loom     *Loom
	state    *monitorState
	redactor func(json.RawMessage) (json.RawMessage, error)
}

// Monitor enables collection from now on. Repeated calls on one Loom
// share runtime counters, subscriptions and the optional webhook sender.
// Direct calls to a backend are not counted as local runtime activity.
func (l *Loom) Monitor() *Monitor {
	if l.monitor.Load() == nil {
		l.monitor.CompareAndSwap(nil, &monitorState{streams: make(map[chan ObservationKind]struct{})})
	}
	return &Monitor{loom: l, state: l.monitor.Load()}
}

// WithPayloadRedactor returns a handle with a private diagnostics filter.
// No HTTP response, metric, event, log or webhook invokes this filter.
func (m *Monitor) WithPayloadRedactor(fn func(json.RawMessage) (json.RawMessage, error)) *Monitor {
	return &Monitor{loom: m.loom, state: m.state, redactor: fn}
}

// PrivatePayload explicitly invokes the host's filter on detached data.
// Missing filters, errors, invalid JSON and panics suppress output. The
// caller must not expose the result through a public telemetry channel.
func (m *Monitor) PrivatePayload(job Job) (out json.RawMessage) {
	if m.redactor == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			out = nil
		}
	}()
	v, err := m.redactor(bytes.Clone(job.Payload))
	if err != nil || !json.Valid(v) {
		return nil
	}
	return bytes.Clone(v)
}

// Do not acquire Loom.mu, call a backend, or run user/network code under
// this mutex. A worker can publish while it holds the leadership lock.
type monitorState struct {
	mu       sync.Mutex
	counters metricCounters
	streams  map[chan ObservationKind]struct{}
	sink     *webhookSink
	status   WebhookStatus
}

type metricCounters struct {
	wait, duration   histogram
	rescued, fencing uint64
}

var boundaries = [...]struct {
	millis int64
	label  string
}{
	{10, "0.01"}, {100, "0.1"}, {1000, "1"}, {10000, "10"},
	{60000, "60"}, {300000, "300"}, {math.MaxInt64, "+Inf"},
}

type histogram struct {
	buckets   [len(boundaries)]uint64
	sumMillis float64
}

func (m *monitorState) record(h *histogram, start, end time.Time) {
	ms := max(int64(0), end.UnixMilli()-start.UnixMilli())
	m.mu.Lock()
	defer m.mu.Unlock()
	h.sumMillis += float64(ms)
	for i, b := range boundaries {
		if ms <= b.millis {
			h.buckets[i]++
		}
	}
}

func (m *monitorState) publish(v Observation) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch v.Kind {
	case ObservedRescue:
		n := v.Jobs + v.Schedules
		m.counters.rescued += uint64(n)
		if m.sink != nil && n >= m.sink.rescueSpike {
			m.offerLocked(m.sink, alertRescue, n)
		}
	case ObservedJob:
		if m.sink != nil && v.Status == JobStatusDead {
			m.offerLocked(m.sink, alertDead, 1)
		}
	case ObservedError:
		if v.Code == ErrFencingMismatch.Code {
			m.counters.fencing++
		}
	case ObservedLeadership, ObservedSchedule:
	default:
		return
	}
	for stream := range m.streams {
		select {
		case stream <- v.Kind:
		default: // Slow readers cannot block lease updates or other readers.
		}
	}
}

func (h histogram) render(out *strings.Builder, name string) {
	fmt.Fprintf(out, "# TYPE %s histogram\n", name)
	for i, b := range boundaries {
		fmt.Fprintf(out, "%s_bucket{le=%q} %d\n", name, b.label, h.buckets[i])
	}
	fmt.Fprintf(out, "%s_sum %g\n%s_count %d\n", name, h.sumMillis/1000, name, h.buckets[len(h.buckets)-1])
}

func (l *Loom) scanMetrics() (float64, uint64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	g := l.running
	if g == nil || g.admit.Err() != nil || (len(l.scheduleHandlers) == 0 && l.dispatchPolicy == nil) {
		return 0, 0
	}
	var seconds float64
	if !g.scan.started.IsZero() {
		seconds = time.Since(g.scan.started).Seconds()
	}
	return seconds, g.scan.failures
}

// Metrics returns the portable Prometheus text 0.0.4 profile. Gauge reads
// are live; a failed required read rejects the entire scrape. Do not sum
// depth or schedule lag across multiple observers of the same authority.
func (m *Monitor) Metrics(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	b := m.loom.backend
	queues, err := b.QueueStats(ctx)
	if err != nil {
		return "", ErrBackendUnavailable
	}
	schedules, err := b.ListSchedules(ctx)
	if err != nil {
		return "", ErrBackendUnavailable
	}
	now, err := b.Now(ctx)
	if err != nil || ctx.Err() != nil {
		return "", ErrBackendUnavailable
	}
	var depth uint64
	for _, q := range queues {
		delta := uint64(q.Pending) + uint64(q.RetryWait)
		if q.Pending < 0 || q.RetryWait < 0 || math.MaxUint64-depth < delta {
			return "", ErrBackendUnavailable
		}
		depth += delta
	}
	var lagMS int64
	for _, s := range schedules {
		if s.Enabled && !s.Paused && s.NextRunAt != nil {
			lagMS = max(lagMS, now.UnixMilli()-s.NextRunAt.UnixMilli())
		}
	}
	degraded := 0
	if m.loom.Health().Degraded {
		degraded = 1
	}
	m.state.mu.Lock()
	c := m.state.counters
	m.state.mu.Unlock()

	var out strings.Builder
	c.wait.render(&out, "jobloom_queue_wait_seconds")
	c.duration.render(&out, "jobloom_job_duration_seconds")
	fmt.Fprintf(&out, "# TYPE jobloom_queue_depth gauge\njobloom_queue_depth %d\n", depth)
	fmt.Fprintf(&out, "# TYPE jobloom_schedule_lag_seconds gauge\njobloom_schedule_lag_seconds %g\n", float64(lagMS)/1000)
	fmt.Fprintf(&out, "# TYPE jobloom_lease_rescued_total counter\njobloom_lease_rescued_total %d\n", c.rescued)
	fmt.Fprintf(&out, "# TYPE jobloom_fencing_mismatch_total counter\njobloom_fencing_mismatch_total %d\n", c.fencing)
	fmt.Fprintf(&out, "# TYPE jobloom_backend_degraded gauge\njobloom_backend_degraded %d\n", degraded)
	elapsed, failures := m.loom.scanMetrics()
	fmt.Fprintf(&out, "# TYPE jobloom_scheduler_scan_in_progress_seconds gauge\njobloom_scheduler_scan_in_progress_seconds %g\n", elapsed)
	fmt.Fprintf(&out, "# TYPE jobloom_scheduler_consecutive_failures gauge\njobloom_scheduler_consecutive_failures %d\n", failures)
	return out.String(), nil
}
