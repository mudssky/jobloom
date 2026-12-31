package jobloom

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWebhookRequiresFixedTargetAndBoundedOptions(t *testing.T) {
	monitor := New().Monitor()
	for _, raw := range []string{"", "http://localhost/", "http://example.org/", "http://127.1/",
		"http://2130706433/", "http://[::]/", "http://[::ffff:127.0.0.1]/", "http://127.0.0.1@host/",
		"https://@example.org/", "https://name@example.org/", "https://example.org/?value=PRIVATE",
		"https://example.org/#PRIVATE", "https:///missing", "https://", "//example.org",
		"ftp://example.org/", "http://127.0.0.1\\@host/", "http://127.0.0.1/\n", "https://example.org:70000/"} {
		if webhookTarget(raw) {
			t.Fatal("unsafe target accepted")
		}
	}
	for _, raw := range []string{"http://[::1]:8080/alerts", "https://example.org/alerts"} {
		if !webhookTarget(raw) {
			t.Fatal("valid deployment target rejected")
		}
	}
	for _, cfg := range []WebhookConfig{{Capacity: -1}, {Capacity: 4097}, {Timeout: -1},
		{SampleInterval: -1}, {RescueSpike: -1}, {ScheduleFailures: -1}} {
		cfg.Target = "https://example.org/alerts"
		if err := cfg.validate(); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("unbounded configuration")
		}
	}
	if err := monitor.RunWebhook(t.Context(), WebhookConfig{Target: "https://example.org/?PRIVATE"}); err != ErrInvalidArgument {
		t.Fatal("unsafe endpoint or raw error escaped")
	}
}

func startWebhook(t *testing.T, m *Monitor, cfg WebhookConfig) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- m.RunWebhook(ctx, cfg) }()
	eventually(t, func() bool { return m.WebhookStatus().Active })
	return func() {
		t.Helper()
		cancel()
		checked(t, receive(t, done))
		if m.WebhookStatus().Active {
			t.Fatal("sender remained active")
		}
	}
}

func registerDead(t *testing.T, l *Loom) {
	t.Helper()
	checked(t, l.RegisterJob("PRIVATE", func(context.Context, *Job) error {
		return Permanent(errors.New("PRIVATE failure"))
	}))
}

func deadAttempt(t *testing.T, l *Loom) {
	t.Helper()
	out, err := l.Enqueue(t.Context(), "PRIVATE", "PRIVATE", WithTraceParent("PRIVATE"))
	checked(t, err)
	n, err := l.RunOnce(t.Context(), "default", 1)
	checked(t, err)
	j, err := l.Backend().GetJob(t.Context(), out.Job.ID)
	checked(t, err)
	if n != 1 || j.Status != JobStatusDead {
		t.Fatal("transport changed the acknowledged outcome")
	}
}

func TestWebhookLiveAlertsRecoveryAndNoDiagnosticConsumption(t *testing.T) {
	memory, advance := controlledStore()
	store := &sampledStore{MemoryBackend: memory}
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true}))
	registerDead(t, app)
	monitor := app.Monitor()
	var failing atomic.Bool
	failing.Store(true)
	_, err := app.RegisterSchedule(t.Context(), Every("nightly", time.Hour), func(context.Context) (string, error) {
		if failing.Load() {
			return "", errors.New("PRIVATE")
		}
		return "PRIVATE summary", nil
	})
	checked(t, err)
	messages := make(chan string, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil || r.Method != "POST" || r.URL.String() != "/alerts" ||
			r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "" ||
			r.Header.Get("Cookie") != "" || strings.Contains(string(body), "PRIVATE") {
			t.Error("invalid outgoing webhook")
		}
		w.WriteHeader(204)
		select {
		case messages <- string(body):
		default:
			t.Error("unbounded repeated alerts")
		}
	}))
	defer server.Close()
	cfg := WebhookConfig{Target: server.URL + "/alerts", SampleInterval: 5 * time.Millisecond, ScheduleFailures: 2, RescueSpike: 2}
	stop := startWebhook(t, monitor, cfg)
	if err := app.Monitor().RunWebhook(t.Context(), cfg); !errors.Is(err, ErrAlreadyExists) {
		t.Fatal("duplicate sender")
	}
	event := func(kind string, count int) string {
		t.Helper()
		got := receive(t, messages)
		if got != fmt.Sprintf(`{"spec_version":"v1","kind":%q,"count":%d}`, kind, count) {
			t.Fatalf("expected %s x%d", kind, count)
		}
		return got
	}
	// Do not use wall-clock sleeps to decide whether recovery was sampled.
	tick := func() {
		t.Helper()
		target := store.samples.Load() + 3
		eventually(t, func() bool { return store.samples.Load() >= target })
	}
	deadAttempt(t, app)
	monitorSample(t, "alert.json", event("job_dead", 1))
	if e := receive(t, app.Observe()); e.Kind != ObservedJob || e.Status != JobStatusDead {
		t.Fatal("webhook consumed the private event")
	}
	trigger := func() {
		t.Helper()
		_, err := app.TriggerScheduleNow(t.Context(), "nightly")
		checked(t, err)
	}
	trigger()
	trigger()
	event("schedule_consecutive_failures", 2)
	store.readFailure.Store(true)
	store.degraded.Store(true)
	event("backend_degraded", 1)
	eventually(t, func() bool { return monitor.WebhookStatus().SampleErrors >= 2 })
	store.degraded.Store(false)
	tick() // failed inventory reads are not recovery
	store.degraded.Store(true)
	tick()
	store.readFailure.Store(false)
	tick()
	// Both sampled conditions remained active: no duplicates.
	if len(messages) != 0 {
		t.Fatal("persistent sampled conditions repeated")
	}
	failing.Store(false)
	trigger()
	store.degraded.Store(false)
	tick()
	failing.Store(true)
	trigger()
	trigger()
	event("schedule_consecutive_failures", 2)
	store.degraded.Store(true)
	event("backend_degraded", 1)
	store.degraded.Store(false)
	recoverPair(t, app, advance)
	event("lease_rescued_spike", 2)
	eventually(t, func() bool { return monitor.WebhookStatus().Delivered == 6 })
	stop()
	if got := monitor.WebhookStatus(); got.Failed+got.Dropped != 0 {
		t.Fatal("unexpected delivery loss")
	}
}

func TestWebhookNoRedirectRetryOrRawTransportError(t *testing.T) {
	for _, mode := range []string{"redirect", "timeout", "status"} {
		t.Run(mode, func(t *testing.T) {
			l := New()
			registerDead(t, l)
			m := l.Monitor()
			var calls atomic.Int64
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				switch mode {
				case "redirect":
					http.Redirect(w, r, "/forbidden", http.StatusTemporaryRedirect)
				case "timeout":
					select {
					case <-r.Context().Done():
					case <-release:
					}
				default:
					http.Error(w, "PRIVATE diagnostic", 503)
				}
			}))
			defer server.Close()
			defer close(release)
			stop := startWebhook(t, m, WebhookConfig{Target: server.URL, Timeout: 200 * time.Millisecond})
			deadAttempt(t, l)
			eventually(t, func() bool { return m.WebhookStatus().Failed == 1 })
			stop()
			if calls.Load() != 1 || m.WebhookStatus().Delivered != 0 {
				t.Fatal("uncertain delivery retried or treated as successful")
			}
		})
	}
}

func TestWebhookBlockedRecipientNeverBlocksAcknowledgementOrCancellation(t *testing.T) {
	l := New()
	registerDead(t, l)
	m := l.Monitor()
	received, release := make(chan struct{}, 4), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case received <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	stop := startWebhook(t, m, WebhookConfig{Target: server.URL, Capacity: 1, Timeout: 30 * time.Second})
	deadAttempt(t, l)
	receive(t, received)
	for range 20 {
		deadAttempt(t, l)
	}
	if len(received) != 0 || m.WebhookStatus().Dropped != 19 {
		t.Fatal("receiver queue or concurrency exceeded")
	}
	stop()
	monitorMetrics(t, m, "jobloom_job_duration_seconds_count 21")
}
