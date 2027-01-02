package jobloom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func monitorSample(t *testing.T, name, body string) {
	t.Helper()
	if strings.Contains(body, "PRIVATE") {
		t.Fatal("private data in public telemetry")
	}
	if dir := os.Getenv("JOBLOOM_MONITOR_EVIDENCE"); dir != "" {
		checked(t, os.MkdirAll(dir, 0700))
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		checked(t, err)
		_, err = f.WriteString(body)
		checked(t, f.Close())
		checked(t, err)
	}
}

func monitorMetrics(t *testing.T, m *Monitor, lines ...string) string {
	t.Helper()
	data, err := m.Metrics(t.Context())
	checked(t, err)
	if strings.Contains(data, "PRIVATE") || strings.Count(data, "# TYPE ") != 9 || !strings.HasSuffix(data, "\n") {
		t.Fatal("unexpected registry shape or leaked input")
	}
	for _, line := range strings.Split(data, "\n") {
		if strings.Contains(line, "{") && !strings.Contains(line, "{le=") {
			t.Fatal("unexpected metric label")
		}
	}
	for _, line := range lines {
		if !strings.Contains(data, "\n"+line+"\n") {
			t.Fatalf("missing metric %q", line)
		}
	}
	return data
}

func TestMonitorPerAttemptWaitDurationAndCache(t *testing.T) {
	ctx := t.Context()
	store, advance := controlledStore()
	app := New(WithServiceName("PRIVATE"), WithBackend(store))
	monitor := app.Monitor()
	initial := monitorMetrics(t, monitor, "jobloom_queue_wait_seconds_count 0", "jobloom_job_duration_seconds_count 0")
	var calls int
	checked(t, app.RegisterJob("PRIVATE-work", func(_ context.Context, j *Job) error {
		if j.TraceParent != "PRIVATE-trace" {
			t.Fatal("lost private trace")
		}
		calls++
		advance(3 * time.Second)
		if j.Attempts == 1 {
			return RetryAfter(time.Second, errors.New("PRIVATE"))
		}
		j.Result = json.RawMessage(`"PRIVATE"`)
		return nil
	}, WithCache(CachePolicy{TTL: time.Minute})))
	now, err := store.Now(ctx)
	checked(t, err)
	for _, s := range []struct {
		id      string
		seconds int
	}{{"PRIVATE-early", 1}, {"PRIVATE-late", 4}} {
		next := now.Add(time.Duration(s.seconds) * time.Second)
		_, err := store.UpsertSchedule(ctx, Every(s.id, time.Minute), &next)
		checked(t, err)
	}
	_, err = store.PauseSchedule(ctx, "PRIVATE-early")
	checked(t, err)
	enqueue := func(at time.Time) {
		_, err := app.Enqueue(ctx, "PRIVATE-work", "PRIVATE", WithQueue("PRIVATE-q"), WithTraceParent("PRIVATE-trace"), WithCacheKey("PRIVATE-key"), WithRunAt(at))
		checked(t, err)
	}
	run := func() {
		n, err := app.RunOnce(ctx, "PRIVATE-q", 1)
		checked(t, err)
		if n != 1 {
			t.Fatal("missing attempt")
		}
	}
	enqueue(now)
	enqueue(now.Add(time.Hour))
	advance(2 * time.Second)
	run()
	monitorMetrics(t, monitor, "jobloom_queue_depth 2")
	advance(6 * time.Second)
	run()
	at, err := store.Now(ctx)
	checked(t, err)
	enqueue(at)
	run()
	if calls != 2 {
		t.Fatal("unexpected cache miss")
	}
	// Wait 2s, then 11-6=5s on retry, then 0s on a cache hit.
	metrics := monitorMetrics(t, app.Monitor(),
		"jobloom_queue_wait_seconds_sum 7", "jobloom_queue_wait_seconds_count 3",
		"jobloom_queue_wait_seconds_bucket{le=\"1\"} 1",
		"jobloom_queue_wait_seconds_bucket{le=\"10\"} 3",
		"jobloom_job_duration_seconds_count 3", "jobloom_job_duration_seconds_sum 6",
		"jobloom_queue_depth 1", "jobloom_schedule_lag_seconds 10")
	if monitorMetrics(t, monitor) != metrics || monitorMetrics(t, New().Monitor()) != initial {
		t.Fatal("registry scope is not per Loom")
	}
}

func TestMonitorFencingCountedOnceForOneShotAndContinuousWorkers(t *testing.T) {
	for _, background := range []bool{false, true} {
		app := New()
		monitor := app.Monitor()
		checked(t, app.RegisterJob("lost", func(ctx context.Context, j *Job) error {
			_, err := app.Backend().CancelJob(ctx, j.ID)
			return err
		}))
		_, err := app.Enqueue(t.Context(), "lost", nil)
		checked(t, err)
		if background {
			stop, done := startTest(t, app)
			if e := receive(t, app.Observe()); e.Kind != ObservedError || e.Code != "fencing_mismatch" {
				t.Fatal("missing fenced background rejection")
			}
			stop()
			checked(t, receive(t, done))
		} else if n, err := app.RunOnce(t.Context(), "default", 1); n != 0 || !errors.Is(err, ErrFencingMismatch) {
			t.Fatal("stale settlement reported as success")
		}
		monitorMetrics(t, monitor, "jobloom_fencing_mismatch_total 1",
			"jobloom_queue_wait_seconds_count 1", "jobloom_job_duration_seconds_count 0")
	}
}

func recoverPair(t *testing.T, l *Loom, advance func(time.Duration)) {
	t.Helper()
	ctx := t.Context()
	store := l.Backend()
	_, err := store.Enqueue(ctx, EnqueueRequest{JobType: "PRIVATE"})
	checked(t, err)
	_, err = store.Claim(ctx, ClaimRequest{WorkerID: "PRIVATE", LeaseDuration: time.Second})
	checked(t, err)
	_, err = store.UpsertSchedule(ctx, Every("expired", time.Minute), nil)
	checked(t, err)
	_, err = store.ClaimScheduleRun(ctx, ScheduleClaim{ScheduleID: "expired", TriggerSource: TriggerManual, InstanceID: "PRIVATE", LeaseDuration: time.Second})
	checked(t, err)
	advance(time.Second)
	stop, done := startTest(t, l)
	eventually(t, func() bool {
		row, err := store.GetSchedule(ctx, "expired")
		return err == nil && row.LastStatus == ScheduleRunFailed
	})
	stop()
	checked(t, receive(t, done))
}

func TestMonitorRecoveryAndDegradation(t *testing.T) {
	store, advance := controlledStore()
	l := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true}))
	monitor := l.Monitor()
	recoverPair(t, l, advance)
	monitorMetrics(t, monitor, "jobloom_lease_rescued_total 2", "jobloom_queue_wait_seconds_count 0")
	monitorMetrics(t, New(WithBackend(NewRedisMemoryFallback("PRIVATE"))).Monitor(), "jobloom_backend_degraded 1")
}

// Block only due-page reads: a healthy metrics endpoint does not prove the
// scheduler is making progress. Keep clock and inventory reads independent.
type blockedDueStore struct {
	*sampledStore
	once            sync.Once
	reading, resume chan struct{}
}

func (s *blockedDueStore) ListDueSchedules(ctx context.Context, f DueScheduleFilter) ([]ScheduleState, error) {
	s.once.Do(func() { close(s.reading) })
	select {
	case <-s.resume:
		return s.MemoryBackend.ListDueSchedules(ctx, f)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestMonitorLagDuringStalledScheduler(t *testing.T) {
	db, advance := controlledStore()
	store := &blockedDueStore{
		sampledStore: &sampledStore{MemoryBackend: db},
		reading:      make(chan struct{}), resume: make(chan struct{}),
	}
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true, SchedulerInterval: 10 * time.Millisecond}))
	monitor := app.Monitor()
	_, err := app.RegisterSchedule(t.Context(), Every("scan", time.Minute), noOpCallback)
	checked(t, err)
	stop, done := startTest(t, app)
	receive(t, store.reading)
	monitorMetrics(t, monitor, "jobloom_schedule_lag_seconds 0")
	advance(6 * time.Minute)
	monitorMetrics(t, monitor, "jobloom_schedule_lag_seconds 300", "jobloom_backend_degraded 0")
	store.readFailure.Store(true)
	if data, err := monitor.Metrics(t.Context()); !errors.Is(err, ErrBackendUnavailable) || data != "" {
		t.Fatal("failed inventory read must not report recovery")
	}
	store.readFailure.Store(false)
	monitorMetrics(t, monitor, "jobloom_schedule_lag_seconds 300")
	close(store.resume)
	eventually(t, func() bool {
		row, err := db.GetSchedule(t.Context(), "scan")
		return err == nil && row.LastStatus == ScheduleRunCompleted
	})
	stop()
	checked(t, receive(t, done))
	monitorMetrics(t, monitor, "jobloom_schedule_lag_seconds 0")
}

type gatedScanStore struct {
	*MemoryBackend
	pages   chan DueScheduleFilter
	results chan error
	reject  atomic.Bool
}

func (s *gatedScanStore) ListDueSchedules(ctx context.Context, f DueScheduleFilter) ([]ScheduleState, error) {
	select {
	case s.pages <- f:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case err := <-s.results:
		if err != nil {
			return nil, err
		}
		return s.MemoryBackend.ListDueSchedules(ctx, f)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *gatedScanStore) ClaimScheduleRun(ctx context.Context, req ScheduleClaim) (ScheduleRun, error) {
	if s.reject.Load() {
		return ScheduleRun{}, ErrBackendUnavailable
	}
	return s.MemoryBackend.ClaimScheduleRun(ctx, req)
}

func TestMonitorManagedScanProgress(t *testing.T) {
	db, advance := controlledStore()
	store := &gatedScanStore{MemoryBackend: db, pages: make(chan DueScheduleFilter), results: make(chan error, 1)}
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true, SchedulerInterval: 5 * time.Millisecond}))
	m := app.Monitor()
	const age = "jobloom_scheduler_scan_in_progress_seconds "
	const failures = "jobloom_scheduler_consecutive_failures "
	monitorMetrics(t, m, age+"0", failures+"0")
	_, err := app.RegisterSchedule(t.Context(), Every("scan", time.Minute), func(context.Context) (string, error) { return "", errors.New("business failure") })
	checked(t, err)
	stop, done := startTest(t, app)
	receive(t, store.pages)
	elapsed := func() float64 {
		data := monitorMetrics(t, m, "jobloom_schedule_lag_seconds 0", failures+"0")
		_, rest, ok := strings.Cut(data, "\n"+age)
		if !ok {
			t.Fatal("missing elapsed gauge")
		}
		raw, _, _ := strings.Cut(rest, "\n")
		n, err := strconv.ParseFloat(raw, 64)
		checked(t, err)
		return n
	}
	first := elapsed()
	eventually(t, func() bool { return elapsed() > first })
	next := func(result error, want int, partial bool) {
		t.Helper()
		store.results <- result
		if page := receive(t, store.pages); (page.After != nil) != partial {
			t.Fatal("unexpected sweep continuation")
		}
		monitorMetrics(t, m, fmt.Sprintf("%s%d", failures, want))
	}
	next(ErrBackendUnavailable, 1, false)
	next(ErrBackendUnavailable, 2, false)
	next(nil, 0, false) // clean empty page
	advance(2 * time.Minute)
	next(nil, 0, false) // finish the page with the previous cutoff
	store.reject.Store(true)
	next(nil, 1, true)
	next(nil, 1, false) // empty tail after a failed claim
	next(nil, 2, true)
	next(nil, 2, false)
	store.reject.Store(false)
	next(nil, 0, false)
	eventually(t, func() bool {
		row, err := db.GetSchedule(t.Context(), "scan")
		return err == nil && row.LastStatus == ScheduleRunFailed
	})
	monitorMetrics(t, m, failures+"0")
	next(ErrBackendUnavailable, 1, false)
	stop()
	checked(t, receive(t, done))
	monitorMetrics(t, m, age+"0", failures+"0")
	stop, done = startTest(t, app)
	receive(t, store.pages)
	monitorMetrics(t, m, failures+"0")
	next(ErrBackendUnavailable, 1, false)
	_, err = app.UnregisterSchedule(t.Context(), "scan", 1)
	checked(t, err)
	monitorMetrics(t, m, age+"0", failures+"0")
	_, err = app.RegisterSchedule(t.Context(), Every("other", time.Minute), noOpCallback)
	checked(t, err)
	next(ErrBackendUnavailable, 0, false) // result from the retired role
	stop()
	checked(t, receive(t, done))
}

func TestMonitorDetachedPrivateFilter(t *testing.T) {
	j := Job{Payload: json.RawMessage(`{"PRIVATE":1}`)}
	monitor := New().Monitor()
	if monitor.PrivatePayload(j) != nil {
		t.Fatal("private filter must be opt-in")
	}
	var retained json.RawMessage
	copy := monitor.WithPayloadRedactor(func(v json.RawMessage) (json.RawMessage, error) {
		v[11] = '2'
		retained = v
		return v, nil
	}).PrivatePayload(j)
	retained[11] = '3'
	if string(j.Payload) != `{"PRIVATE":1}` || string(copy) != `{"PRIVATE":2}` {
		t.Fatal("payload aliases diagnostic input or output")
	}
	for _, fn := range []func(json.RawMessage) (json.RawMessage, error){
		func(v json.RawMessage) (json.RawMessage, error) { return v, errors.New("PRIVATE") },
		func(json.RawMessage) (json.RawMessage, error) { panic("PRIVATE") },
		func(json.RawMessage) (json.RawMessage, error) { return json.RawMessage("PRIVATE"), nil },
	} {
		if monitor.WithPayloadRedactor(fn).PrivatePayload(j) != nil {
			t.Fatal("filter did not fail closed")
		}
	}
}

type sampledStore struct {
	*MemoryBackend
	samples     atomic.Int64
	readFailure atomic.Bool
	degraded    atomic.Bool
}

func (s *sampledStore) ListSchedules(ctx context.Context) ([]ScheduleState, error) {
	defer s.samples.Add(1)
	if s.readFailure.Load() {
		return nil, errors.New("PRIVATE database error")
	}
	return s.MemoryBackend.ListSchedules(ctx)
}

func (s *sampledStore) DegradedReason() string {
	if s.degraded.Load() {
		return "PRIVATE backend error"
	}
	return ""
}
