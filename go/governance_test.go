package jobloom

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestC45NoPartialReservationOnDeadlineOverflow(t *testing.T) {
	now := time.UnixMilli(99_999_999_999_990)
	m := NewMemoryBackendWithClock(func() time.Time { return now })
	ctx := t.Context()
	timeout := 20 * time.Millisecond
	interval := time.Millisecond
	_, err := m.SetResourceLimit(ctx, ResourceLimit{ResourceKey: "A", MinInterval: &interval})
	checked(t, err)
	left, err := m.Enqueue(ctx, EnqueueRequest{JobType: "f", Priority: 10, ConcurrencyKey: "A"})
	checked(t, err)
	right, err := m.Enqueue(ctx, EnqueueRequest{JobType: "f", ExecutionTimeout: &timeout})
	checked(t, err)
	_, err = m.Claim(ctx, ClaimRequest{WorkerID: "a", Limit: 2, LeaseDuration: time.Millisecond})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("overflow accepted")
	}
	for _, id := range []string{left.Job.ID, right.Job.ID} {
		j, err := m.GetJob(ctx, id)
		checked(t, err)
		if j.Status != JobStatusPending || j.FencingToken != 0 || j.Attempts != 0 {
			t.Fatal("partial overflow reservation")
		}
	}
	_, err = m.CooldownResource(ctx, "A", timeout)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("overflowing cooldown accepted")
	}
	rl, err := m.GetResourceLimit(ctx, "A")
	checked(t, err)
	if rl.NextAllowedAt != nil || rl.CooldownUntil != nil {
		t.Fatal("overflow consumed quota")
	}
	rows, err := m.Claim(ctx, ClaimRequest{WorkerID: "a", LeaseDuration: time.Millisecond})
	checked(t, err)
	if len(rows) != 1 || rows[0].Job.ID != left.Job.ID {
		t.Fatal("rollback lost priority head")
	}
}

func TestC45TimeoutIncludesCacheWait(t *testing.T) {
	l := New()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	checked(t, l.RegisterJob("slow", func(ctx context.Context, j *Job) error {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		j.Result = json.RawMessage("42")
		return nil
	}, WithCache(CachePolicy{TTL: time.Minute}), WithCacheCoalescing()))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	_, err := l.Enqueue(ctx, "slow", nil, WithCacheKey("shared"))
	checked(t, err)
	done := make(chan error, 1)
	go func() { _, err := l.RunOnce(ctx, "default", 1); done <- err }()
	receive(t, entered)
	waiting, err := l.Enqueue(ctx, "slow", nil, WithCacheKey("shared"), WithExecutionTimeout(75*time.Millisecond))
	checked(t, err)
	n, err := l.RunOnce(ctx, "default", 1)
	if n != 0 || !errors.Is(err, ErrFencingMismatch) || len(entered) != 0 {
		t.Fatal("cache waiter started work or settled after cutoff")
	}
	close(release)
	checked(t, receive(t, done))
	rows, err := l.backend.RescueExpiredLeases(ctx)
	checked(t, err)
	if !slices.Equal(rows, []string{waiting.Job.ID}) {
		t.Fatal("expired waiter was not recovered exactly once")
	}
}

func TestC48RejectedProgressSignalsCancellation(t *testing.T) {
	m := NewMemoryBackend()
	l := New(WithBackend(m))
	ctx := t.Context()
	checked(t, l.RegisterJob("fetch", func(active context.Context, j *Job) error {
		_, err := l.CancelByDedupKey(ctx, j.Queue, j.DedupKey, j.ID, j.FencingToken)
		if err != nil {
			return err
		}
		if err := SetPhase(active, "last"); !errors.Is(err, ErrFencingMismatch) || !errors.Is(context.Cause(active), ErrFencingMismatch) {
			t.Error("progress ownership loss did not cancel callback")
		}
		return nil
	}))
	_, err := l.Enqueue(ctx, "fetch", nil, WithDedupKey("shared"))
	checked(t, err)
	n, err := l.RunOnce(ctx, "default", 1)
	if n != 0 || !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("revoked callback was counted")
	}
}

func TestC50ReplaySelectionIsFrozenAndPaced(t *testing.T) {
	r := ReplayRequest{Targets: []ReplayTarget{{ID: "first"}, {ID: "second"}, {ID: "third"}}, MaxPerSecond: 40}
	var starts []time.Time
	rows, err := r.Apply(t.Context(), func(ctx context.Context, target ReplayTarget) error {
		starts = append(starts, time.Now())
		if target.ID == "first" {
			r.Targets[1].ID = "unreviewed"
			time.Sleep(60 * time.Millisecond)
			return ErrOutcomeUnknown
		}
		return nil
	})
	checked(t, err)
	if len(rows) != 3 || rows[0].Err != ErrOutcomeUnknown || rows[1].ID != "second" || rows[2].ID != "third" ||
		starts[1].Sub(starts[0]) < 25*time.Millisecond || starts[2].Sub(starts[1]) < 25*time.Millisecond {
		t.Fatal("selection was replaced, repeated, or caught up in a burst")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rows, err = r.Apply(ctx, func(context.Context, ReplayTarget) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || len(rows) != 1 {
		t.Fatal("cancelled replay started another item")
	}
}

type observedMaintenance struct {
	*MemoryBackend
	passes chan LeaderGuard
}

func (s *observedMaintenance) CleanupGuarded(ctx context.Context, p RetentionPolicy, g LeaderGuard) (CleanupReport, error) {
	report, err := s.MemoryBackend.CleanupGuarded(ctx, p, g)
	if err == nil {
		s.passes <- g
	}
	return report, err
}

func TestC52AutomaticMaintenanceStopsOnLoss(t *testing.T) {
	m, advance := controlledStore()
	s := &observedMaintenance{MemoryBackend: m, passes: make(chan LeaderGuard, 4)}
	l := New(WithBackend(s))
	p := RetentionPolicy{Workers: time.Millisecond}
	ctx := t.Context()
	_, err := m.UpsertWorker(ctx, WorkerRegistration{WorkerID: "old", TTL: time.Millisecond})
	checked(t, err)
	advance(time.Second)
	done := make(chan error, 1)
	go func() { done <- l.RunCleanup(ctx, time.Hour, p) }()
	old := receive(t, s.passes)
	if old.LockName != MaintenanceLock {
		t.Fatal("scheduler term used for cleanup")
	}
	rows, err := l.ListWorkers(ctx, WorkerFilter{})
	checked(t, err)
	if len(rows) != 0 {
		t.Fatal("maintenance did not delete expired worker")
	}
	advance(l.options.LeaderTTL)
	next, err := m.TryAcquire(ctx, MaintenanceLock, "peer", time.Minute)
	checked(t, err)
	if next == nil || next.Generation <= old.Generation {
		t.Fatal("missing successor")
	}
	if err := receive(t, done); !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("superseded cleanup loop did not stop")
	}
	_, err = m.UpsertWorker(ctx, WorkerRegistration{WorkerID: "old", TTL: time.Minute})
	checked(t, err)
	_, err = l.CleanupGuarded(ctx, p, old)
	if !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("old term accepted")
	}
	report, err := m.CleanupGuarded(ctx, p, *next)
	checked(t, err)
	if report.Workers != 0 || len(s.passes) != 0 {
		t.Fatal("maintenance affected replacement or re-entered")
	}
}

func TestC52AutomaticDeletionIsOptIn(t *testing.T) {
	m, advance := controlledStore()
	ctx := t.Context()
	_, err := m.UpsertWorker(ctx, WorkerRegistration{WorkerID: "old", TTL: time.Millisecond})
	checked(t, err)
	advance(time.Second)
	opts := WithRuntime(RuntimeOptions{SchedulerOnly: true, RescueInterval: 5 * time.Millisecond})
	defaults := New(WithBackend(m), opts)
	stop, done := startTest(t, defaults)
	time.Sleep(30 * time.Millisecond)
	stop()
	checked(t, receive(t, done))
	rows, err := defaults.ListWorkers(ctx, WorkerFilter{})
	checked(t, err)
	if len(rows) != 1 {
		t.Fatal("rescue enabled physical deletion")
	}
	auto := New(WithBackend(m), opts, WithMaintenance(time.Second, RetentionPolicy{Workers: time.Millisecond}))
	stop, done = startTest(t, auto)
	eventually(t, func() bool { rows, err := auto.ListWorkers(ctx, WorkerFilter{}); return err == nil && len(rows) == 0 })
	stop()
	checked(t, receive(t, done))
	if _, err = m.Cleanup(ctx, RetentionPolicy{Workers: time.Millisecond}); err != nil {
		t.Fatal("shutdown did not release maintenance term")
	}
}
