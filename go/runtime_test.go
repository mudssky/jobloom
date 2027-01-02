package jobloom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func checked(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for test signal")
	}
	var zero T
	return zero
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached before deadline")
		}
		time.Sleep(time.Millisecond)
	}
}

func controlledStore() (*MemoryBackend, func(time.Duration)) {
	var ms atomic.Int64
	ms.Store(1_767_225_600_000)
	store := NewMemoryBackendWithClock(func() time.Time { return time.UnixMilli(ms.Load()).UTC() })
	return store, func(d time.Duration) { ms.Add(d.Milliseconds()) }
}

func startTest(t *testing.T, l *Loom) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	t.Cleanup(stop)
	done := make(chan error, 1)
	started := make(chan struct{})
	go func() { done <- l.StartWithReady(ctx, started) }()
	select {
	case _, open := <-started:
		if open {
			t.Fatal("startup must close the channel, not wait for a receiver")
		}
	case err := <-done:
		t.Fatalf("runtime exited before startup: %v", err)
	case <-ctx.Done():
		t.Fatal("startup timed out")
	}
	return stop, done
}

func TestStartWithReadySchedulerOnly(t *testing.T) {
	app := New(WithRuntime(RuntimeOptions{SchedulerOnly: true}))
	for range 2 {
		stop, done := startTest(t, app)
		rejected := make(chan struct{})
		if err := app.StartWithReady(t.Context(), rejected); !errors.Is(err, ErrAlreadyExists) {
			t.Fatalf("concurrent start: %v", err)
		}
		stop()
		checked(t, receive(t, done))
		assertNotStarted(t, rejected)
	}
}

func assertNotStarted(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
		t.Fatal("unexpected startup notification")
	default:
	}
}

type unavailablePresence struct {
	*MemoryBackend
	interrupt context.CancelFunc
}

func (p unavailablePresence) UpsertWorker(context.Context, WorkerRegistration) (Worker, error) {
	if p.interrupt != nil {
		p.interrupt()
	}
	return Worker{}, ErrBackendUnavailable
}

func TestStartWithReadyDuringPresenceFailure(t *testing.T) {
	// The first heartbeat is retryable; cancellation during it is not.
	stop, done := startTest(t, New(WithBackend(unavailablePresence{MemoryBackend: NewMemoryBackend()})))
	stop()
	checked(t, receive(t, done))

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	app := New(WithBackend(unavailablePresence{MemoryBackend: NewMemoryBackend(), interrupt: cancel}))
	started := make(chan struct{})
	checked(t, app.StartWithReady(ctx, started))
	assertNotStarted(t, started)
}

func TestRuntimeDrainsBusySlots(t *testing.T) {
	store, advance := controlledStore()
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{Concurrency: 2, LeaseDuration: 150 * time.Millisecond, ShutdownTimeout: 2 * time.Second}))
	started := make(chan Job, 3)
	release := make(chan struct{})
	checked(t, app.RegisterJob("work", func(ctx context.Context, j *Job) error {
		started <- *j
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	for range 3 {
		_, err := app.Enqueue(t.Context(), "work", nil)
		checked(t, err)
	}
	stop, done := startTest(t, app)
	a, b := receive(t, started), receive(t, started)
	if !errors.Is(app.Start(t.Context()), ErrAlreadyExists) {
		t.Fatal("concurrent Start accepted")
	}
	stop()
	advance(100 * time.Millisecond)
	eventually(t, func() bool {
		for _, claimed := range []Job{a, b} {
			now, err := store.GetJob(t.Context(), claimed.ID)
			if err != nil || now.LockedUntil == nil || !now.LockedUntil.After(*claimed.LockedUntil) {
				return false
			}
		}
		return true
	})
	close(release)
	checked(t, receive(t, done))
	stats, err := store.QueueStats(t.Context())
	checked(t, err)
	if len(stats) != 1 || stats[0].Completed != 2 || stats[0].Pending != 1 || stats[0].Running != 0 {
		t.Fatal("shutdown prefetched later work or abandoned a busy slot", stats)
	}
}

func TestRuntimeGraceExpiresWithoutAck(t *testing.T) {
	store, advance := controlledStore()
	l := New(WithBackend(store), WithRuntime(RuntimeOptions{LeaseDuration: 90 * time.Millisecond, ShutdownTimeout: 25 * time.Millisecond}))
	started, stopped := make(chan struct{}), make(chan struct{})
	checked(t, l.RegisterJob("hung", func(ctx context.Context, _ *Job) error {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil // even a success after forced cancellation cannot acknowledge
	}))
	j, err := l.Enqueue(t.Context(), "hung", nil)
	checked(t, err)
	stop, done := startTest(t, l)
	receive(t, started)
	stop()
	if !errors.Is(receive(t, done), ErrBackendUnavailable) {
		t.Fatal("timeout disguised as graceful shutdown")
	}
	receive(t, stopped)
	advance(time.Second)
	ids, err := store.RescueExpiredLeases(t.Context())
	checked(t, err)
	if len(ids) != 1 || ids[0] != j.Job.ID {
		t.Fatal("incomplete job could not be rescued")
	}
}

func TestRuntimeReconciler(t *testing.T) {
	store, advance := controlledStore()
	ctx := t.Context()
	_, err := store.Enqueue(ctx, EnqueueRequest{JobType: "work"})
	checked(t, err)
	_, err = store.Claim(ctx, ClaimRequest{WorkerID: "crashed", LeaseDuration: time.Second})
	checked(t, err)
	_, err = store.UpsertSchedule(ctx, Every("scan", time.Minute), nil)
	checked(t, err)
	_, err = store.ClaimScheduleRun(ctx, ScheduleClaim{ScheduleID: "scan", TriggerSource: TriggerManual, InstanceID: "crashed", LeaseDuration: time.Second})
	checked(t, err)
	advance(time.Second)
	l := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true}))
	stop, done := startTest(t, l)
	event := receive(t, l.Observe())
	if event.Kind != ObservedRescue || event.Jobs != 1 || event.Schedules != 1 {
		t.Fatal("incomplete reconciliation", event)
	}
	stop()
	checked(t, receive(t, done))
}

type notifyingStore struct {
	*MemoryBackend
	wake    chan struct{}
	initial chan struct{}
	once    sync.Once
}

func (m *notifyingStore) Wakeups() <-chan struct{} { return m.wake }
func (m *notifyingStore) Claim(ctx context.Context, r ClaimRequest) ([]ClaimedJob, error) {
	claims, err := m.MemoryBackend.Claim(ctx, r)
	m.once.Do(func() { close(m.initial) })
	return claims, err
}

func TestNotificationWakesSleepingWorker(t *testing.T) {
	store := &notifyingStore{MemoryBackend: NewMemoryBackend(), wake: make(chan struct{}, 1), initial: make(chan struct{})}
	l := New(WithBackend(store), WithRuntime(RuntimeOptions{PollInterval: time.Minute}))
	checked(t, l.RegisterJob("work", func(context.Context, *Job) error { return nil }))
	stop, done := startTest(t, l)
	receive(t, store.initial)
	_, err := l.Enqueue(t.Context(), "work", nil)
	checked(t, err)
	store.wake <- struct{}{}
	if e := receive(t, l.Observe()); e.Kind != ObservedJob || e.Status != JobStatusCompleted {
		t.Fatal("notification failed", e)
	}
	stop()
	checked(t, receive(t, done))
}

func TestRuntimePolicies(t *testing.T) {
	ctx := t.Context()
	store, _ := controlledStore()
	l := New(WithBackend(store))
	base := RetryPolicy{MaxAttempts: 2, BaseDelay: 2 * time.Second, MaxDelay: 5 * time.Second, DisableJitter: true}
	p, err := base.normalized()
	checked(t, err)
	if p.delay(1) != 2*time.Second || p.delay(2) != 4*time.Second || p.delay(3) != 5*time.Second || p.delay(math.MaxInt32) != 5*time.Second {
		t.Fatal("exponential backoff or cap")
	}
	p.BackoffMode = BackoffFixed
	if p.delay(10) != 2*time.Second {
		t.Fatal("fixed backoff")
	}
	p.Jitter = 250 * time.Millisecond
	for range 100 {
		if d := p.delay(1); d < 2*time.Second || d > 2250*time.Millisecond {
			t.Fatal("jitter outside policy", d)
		}
	}
	if _, _, err = p.decision(1, RetryAfter(-time.Millisecond, nil)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("negative retry override accepted")
	}
	fail := errors.New("PRIVATE")
	checked(t, l.RegisterJob("job", func(context.Context, *Job) error { return fmt.Errorf("wrapped: %w", Permanent(fail)) }, WithRetryPolicy(base)))
	out, err := l.Enqueue(ctx, "job", 1, WithMaxAttempts(5))
	checked(t, err)
	if out.Job.MaxAttempts != 5 {
		t.Fatal("override lost")
	}
	_, err = l.RunOnce(ctx, "default", 1)
	checked(t, err)
	j, err := store.GetJob(ctx, out.Job.ID)
	checked(t, err)
	if j.Status != JobStatusDead || j.Attempts != 1 {
		t.Fatal("permanent failure was scheduled for retry")
	}
	r, err := l.SubmitRun(ctx, SubmitRunRequest{TaskType: "job", Items: []SubmitRunItem{{}}})
	checked(t, err)
	jobs, err := store.ListJobs(ctx, JobFilter{RunID: r.ID})
	checked(t, err)
	if jobs[0].MaxAttempts != 2 {
		t.Fatal("run lost registered policy")
	}
	standalone, err := l.EnqueueBatch(ctx, []EnqueueRequest{{JobType: "job"}, {JobType: "job", MaxAttempts: 1}})
	checked(t, err)
	if standalone[0].MaxAttempts != 2 || standalone[1].MaxAttempts != 1 {
		t.Fatal("batch policy override")
	}
	handler := func(context.Context, *Job) error { return nil }
	checked(t, l.RegisterJob("gated", handler, WithRateLimit(RateLimitPolicy{Resource: "origin", MaxConcurrency: 1})))
	for _, option := range []JobOption{
		WithRetryPolicy(RetryPolicy{MaxAttempts: -1}), WithRetryPolicy(RetryPolicy{BackoffMode: "random"}),
		WithCache(CachePolicy{TTL: -time.Second}), WithRateLimit(RateLimitPolicy{Resource: "origin", MaxConcurrency: 2}),
	} {
		if !errors.Is(l.RegisterJob("invalid", handler, option), ErrInvalidArgument) {
			t.Fatal("invalid policy accepted")
		}
	}
	for _, cfg := range []RuntimeOptions{{Concurrency: -1}, {LeaderTTL: time.Second}, {LeaseDuration: time.Millisecond}, {ShutdownTimeout: -time.Millisecond}} {
		if !errors.Is(New(WithRuntime(cfg)).Start(ctx), ErrInvalidArgument) {
			t.Fatal("invalid runtime settings accepted")
		}
	}
}

// This backend returns real misses after a slow first lookup. Pacing from
// before the lookup would compress the actual starts into a single burst.
type slowCache struct {
	*MemoryBackend
	calls atomic.Int32
}

func (m *slowCache) CacheGet(context.Context, string) (json.RawMessage, error) {
	if m.calls.Add(1) == 1 {
		time.Sleep(80 * time.Millisecond)
	}
	return nil, nil
}

func TestPacingAfterCacheLookup(t *testing.T) {
	store := &slowCache{MemoryBackend: NewMemoryBackend()}
	l := New(WithBackend(store))
	var starts []time.Time
	checked(t, l.RegisterJob("fetch", func(context.Context, *Job) error {
		starts = append(starts, time.Now())
		return nil
	}, WithCache(CachePolicy{TTL: time.Minute}), WithRateLimit(RateLimitPolicy{Resource: "origin", MinStartInterval: 40 * time.Millisecond})))
	for range 2 {
		_, err := l.Enqueue(t.Context(), "fetch", nil, WithCacheKey("v1:key"))
		checked(t, err)
	}
	_, err := l.RunOnce(t.Context(), "default", 2)
	checked(t, err)
	if len(starts) != 2 || starts[1].Sub(starts[0]) < 40*time.Millisecond {
		t.Fatal("cache misses consumed pacing slots before execution")
	}
}

type originStore struct {
	*MemoryBackend
	origin string
	shared bool
	writes int
}

func (m *originStore) JobNow(ctx context.Context, id string) (time.Time, error) {
	if id != m.origin {
		return time.Time{}, ErrNotFound
	}
	t, err := m.MemoryBackend.Now(ctx)
	return t.Add(time.Minute), err
}
func (m *originStore) JobCache(id string) CacheStore {
	if id == m.origin && m.shared {
		return m
	}
	return nil
}
func (m *originStore) CacheGet(context.Context, string) (json.RawMessage, error) {
	if !m.shared {
		return nil, ErrBackendUnavailable
	}
	return nil, nil
}
func (m *originStore) CacheSet(context.Context, string, json.RawMessage, *time.Time) error {
	m.writes++
	return &CodedError{Code: "PRIVATE", Message: "PRIVATE"}
}

func TestOriginAwareClockAndFencedCache(t *testing.T) {
	for _, mode := range []string{"fallback", "lost", "cache-failure"} {
		t.Run(mode, func(t *testing.T) {
			mem, _ := controlledStore()
			m := &originStore{MemoryBackend: mem, shared: mode != "fallback"}
			l := New(WithBackend(m))
			checked(t, l.RegisterJob("work", func(ctx context.Context, j *Job) error {
				if mode == "fallback" {
					return RetryAfter(time.Second, errors.New("busy"))
				}
				if mode == "lost" {
					_, err := m.CancelJob(ctx, j.ID)
					if err != nil {
						return err
					}
				}
				j.Result = json.RawMessage("null")
				return nil
			}, WithCache(CachePolicy{TTL: time.Minute})))
			out, err := l.Enqueue(t.Context(), "work", nil, WithCacheKey("key"))
			checked(t, err)
			m.origin = out.Job.ID
			n, err := l.RunOnce(t.Context(), "default", 1)
			j, readErr := m.GetJob(t.Context(), out.Job.ID)
			checked(t, readErr)
			switch mode {
			case "fallback":
				checked(t, err)
				if n != 1 || m.writes != 0 || !j.RunAt.Equal(j.CreatedAt.Add(61*time.Second)) {
					t.Fatal("retry used wrong authority")
				}
			case "lost":
				if n != 0 || !errors.Is(err, ErrFencingMismatch) || m.writes != 0 {
					t.Fatal("stale owner published cache", err)
				}
			case "cache-failure":
				checked(t, err)
				if n != 1 || m.writes != 1 || j.Status != JobStatusCompleted {
					t.Fatal("cache failure replayed completed work")
				}
				if ev := receive(t, l.Observe()); ev.Kind != ObservedError || ev.Code != "internal_error" {
					t.Fatal("untrusted event code", ev)
				}
			}
		})
	}
}

func TestObserverDoesNotBlockExecution(t *testing.T) {
	l := New()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			l.observeError(&CodedError{Code: "PRIVATE", Message: "PRIVATE"})
		}
	}()
	receive(t, done)
	if ev := receive(t, l.Observe()); ev.Code != "internal_error" || ev.Kind != ObservedError {
		t.Fatal("unbounded backend code escaped")
	}
}
