package jobloom

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type policySlotProbe struct {
	*MemoryBackend
	claims atomic.Int32
}

func (p *policySlotProbe) Claim(ctx context.Context, r ClaimRequest) ([]ClaimedJob, error) {
	p.claims.Add(1)
	return p.MemoryBackend.Claim(ctx, r)
}

func TestPolicySlotAcrossStartAndDrain(t *testing.T) {
	ctx := t.Context()
	store := &policySlotProbe{MemoryBackend: NewMemoryBackend()}
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{PollInterval: time.Millisecond}), WithQueuePolicy(QueuePolicy{Strategy: QueueRoundRobin, Queues: []string{"a", "b"}}))
	entered := make(chan string, 2)
	release := make(chan struct{})
	checked(t, app.RegisterJob("fetch", func(ctx context.Context, j *Job) error {
		entered <- j.Queue
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	for _, q := range []string{"a", "b"} {
		_, err := app.Enqueue(ctx, "fetch", nil, WithQueue(q))
		checked(t, err)
	}
	done := make(chan error, 1)
	go func() { _, err := app.RunOnce(ctx, "", 1); done <- err }()
	if receive(t, entered) != "a" {
		t.Fatal("wrong first queue")
	}
	stop, shutdown := startTest(t, app)
	// Wait until the background slot actually sees the standalone owner.
	eventually(t, func() bool { app.mu.RLock(); defer app.mu.RUnlock(); return app.running.available != nil })
	if n, err := app.RunOnce(ctx, "b", 1); err != nil || n != 0 || store.claims.Load() != 1 {
		t.Fatal("background or named probe bypassed pre-Start invocation")
	}
	app.mu.RLock()
	g := app.running
	app.mu.RUnlock()
	app.applyRuntimeConfig(g, []byte(`{"draining":true}`))
	release <- struct{}{}
	checked(t, receive(t, done))
	for _, q := range []string{"", "b"} {
		if n, err := app.RunOnce(ctx, q, 1); err != nil || n != 0 || store.claims.Load() != 1 {
			t.Fatal("draining still admitted")
		}
	}
	app.applyRuntimeConfig(g, []byte(`{"draining":false}`))
	if receive(t, entered) != "b" {
		t.Fatal("drain spent a ticket")
	}
	stop()
	close(release)
	checked(t, receive(t, shutdown))
}

func TestManagedOneShotStopsAdmissionButDrainsActiveWork(t *testing.T) {
	store := &policySlotProbe{MemoryBackend: NewMemoryBackend()}
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true}), WithQueuePolicy(QueuePolicy{Strategy: QueueRoundRobin, Queues: []string{"a", "b"}}))
	started, release := make(chan struct{}), make(chan struct{})
	checked(t, app.RegisterJob("fetch", func(ctx context.Context, _ *Job) error {
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	for range 2 {
		_, err := app.Enqueue(t.Context(), "fetch", nil, WithQueue("a"))
		checked(t, err)
	}
	stop, shutdown := startTest(t, app)
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() { n, err := app.RunOnce(t.Context(), "a", 2); done <- result{n, err} }()
	receive(t, started)
	stop()
	eventually(t, func() bool { app.mu.RLock(); defer app.mu.RUnlock(); return app.running != nil && app.running.stopping })
	if n, err := app.RunOnce(t.Context(), "", 1); n != 0 || err != nil {
		t.Fatal("new claim after shutdown")
	}
	close(release)
	result1 := receive(t, done)
	if result1.n != 1 || result1.err != nil && result1.err != context.Canceled || store.claims.Load() != 1 {
		t.Fatal("shutdown discarded an active claim or admitted a second")
	}
	checked(t, receive(t, shutdown))
}

func TestUnconfiguredRunOnceStillParallel(t *testing.T) {
	for _, opt := range []Option{WithMemory(), WithFairQueues("default")} {
		app := New(opt)
		entered := make(chan struct{}, 2)
		release := make(chan struct{})
		checked(t, app.RegisterJob("fetch", func(ctx context.Context, _ *Job) error {
			entered <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}))
		done := make(chan error, 2)
		for range 2 {
			_, err := app.Enqueue(t.Context(), "fetch", nil)
			checked(t, err)
			go func() { _, err := app.RunOnce(t.Context(), "", 1); done <- err }()
		}
		for range 2 {
			receive(t, entered)
		}
		close(release)
		for range 2 {
			checked(t, receive(t, done))
		}
	}
}
