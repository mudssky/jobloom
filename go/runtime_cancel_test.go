package jobloom

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type lateConfig struct {
	*bindingProbe
	stop            context.CancelFunc
	reads, removals int
}

func (s *lateConfig) GetConfig(context.Context, ConfigScopeType, string, string) (*ConfigEntry, error) {
	s.reads++
	s.stop()
	return nil, nil // A read may return successfully just as the host stops.
}

func (s *lateConfig) DeregisterWorker(ctx context.Context, id string) (bool, error) {
	s.removals++
	return s.MemoryBackend.DeregisterWorker(ctx, id)
}

func TestStopDuringInitialConfig(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	s := &lateConfig{bindingProbe: &bindingProbe{MemoryBackend: NewMemoryBackend()}, stop: stop}
	started := make(chan struct{})
	checked(t, New(WithBackend(s)).StartWithReady(ctx, started))
	assertNotStarted(t, started)
	if s.reads != 1 || s.registrations.Load() != 0 || s.removals != 0 {
		t.Fatalf("after cancellation: config reads=%d, registrations=%d, removals=%d", s.reads, s.registrations.Load(), s.removals)
	}
}

type slowPresence struct {
	*bindingProbe
	entered, release chan struct{}
}

func (s *slowPresence) HeartbeatWorker(context.Context, WorkerRegistration) (Worker, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release // Simulate a driver that cannot interrupt an in-flight write.
	return Worker{}, ErrNotFound
}

func TestStopDuringPresenceWrite(t *testing.T) {
	db, _ := controlledStore()
	s := &slowPresence{
		bindingProbe: &bindingProbe{MemoryBackend: db},
		entered:      make(chan struct{}, 1), release: make(chan struct{}),
	}
	app := New(WithBackend(s), WithRuntime(RuntimeOptions{LeaseDuration: 150 * time.Millisecond, ShutdownTimeout: 50 * time.Millisecond}))
	active := make(chan context.Context, 1)
	checked(t, app.RegisterJob("busy", func(ctx context.Context, _ *Job) error {
		active <- ctx
		<-ctx.Done()
		return ctx.Err()
	}))
	_, err := app.Enqueue(t.Context(), "busy", nil)
	checked(t, err)
	stop, done := startTest(t, app)
	work := receive(t, active)
	receive(t, s.entered)
	stop()
	select {
	case <-work.Done():
	case <-time.After(time.Second):
		t.Error("worker heartbeat postponed handler cancellation")
	}
	close(s.release)
	if err := receive(t, done); !errors.Is(err, ErrBackendUnavailable) || s.registrations.Load() != 1 {
		t.Fatalf("shutdown=%v, registrations=%d", err, s.registrations.Load())
	}
}

type pendingManual struct {
	*MemoryBackend
	entered chan struct{}
	calls   atomic.Int32
}

func (s *pendingManual) ClaimScheduleRun(ctx context.Context, req ScheduleClaim) (ScheduleRun, error) {
	if s.calls.Add(1) == 1 {
		close(s.entered)
		<-ctx.Done()
		return ScheduleRun{}, ctx.Err()
	}
	return s.MemoryBackend.ClaimScheduleRun(ctx, req)
}

func TestStopCancelsPendingManualAdmission(t *testing.T) {
	s := &pendingManual{MemoryBackend: NewMemoryBackend(), entered: make(chan struct{})}
	app := New(WithBackend(s), WithRuntime(RuntimeOptions{SchedulerOnly: true, ShutdownTimeout: time.Second}))
	_, err := app.RegisterSchedule(t.Context(), Every("scan", time.Hour), noOpCallback)
	checked(t, err)
	stop, done := startTest(t, app)
	request, cancel := context.WithCancel(t.Context())
	defer cancel()
	admitted := make(chan error, 1)
	go func() {
		_, err := app.AcceptScheduleNow(request, "scan")
		admitted <- err
	}()
	receive(t, s.entered)
	stop()
	checked(t, receive(t, done))
	if err := receive(t, admitted); !errors.Is(err, ErrBackendUnavailable) || request.Err() != nil {
		t.Fatalf("pending admission: %v, request: %v", err, request.Err())
	}
	stop, done = startTest(t, app)
	_, err = app.AcceptScheduleNow(t.Context(), "scan")
	checked(t, err)
	stop()
	checked(t, receive(t, done))
	rows, err := s.ListScheduleRuns(t.Context(), "scan", Page{})
	checked(t, err)
	if len(rows) != 1 || rows[0].Status != ScheduleRunCompleted {
		t.Fatal("expected only the new runtime's manual execution")
	}
}
