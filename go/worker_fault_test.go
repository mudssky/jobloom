package jobloom

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

type workerSettlementGate struct {
	*MemoryBackend
	entered, release chan struct{}
	commit           bool
}

func (s *workerSettlementGate) Complete(ctx context.Context, id, attempt string, token int64, result json.RawMessage) (Job, error) {
	if s.commit {
		if _, err := s.MemoryBackend.Complete(ctx, id, attempt, token, result); err != nil {
			return Job{}, err
		}
	}
	close(s.entered)
	select {
	case <-s.release:
		if !s.commit {
			return Job{}, ErrBackendUnavailable
		}
		return Job{}, fmt.Errorf("PRIVATE: %w", ErrOutcomeUnknown)
	case <-ctx.Done():
		return Job{}, ctx.Err()
	}
}

func TestWorkerDrainSettlementFailure(t *testing.T) {
	for _, tc := range []struct {
		code      string
		committed bool
		status    JobStatus
	}{
		{"backend_unavailable", false, JobStatusRunning},
		{"outcome_unknown", true, JobStatusCompleted},
	} {
		t.Run(tc.code, func(t *testing.T) {
			store := &workerSettlementGate{NewMemoryBackend(), make(chan struct{}), make(chan struct{}), tc.committed}
			app := New(WithBackend(store))
			monitor := app.Monitor()
			var calls atomic.Int32
			checked(t, app.RegisterJob("work", func(context.Context, *Job) error { calls.Add(1); return nil }))
			out, err := app.Enqueue(t.Context(), "work", nil)
			checked(t, err)
			stop, done := startTest(t, app)
			receive(t, store.entered)
			stop() // Stop admission before the in-flight settlement replies.
			close(store.release)
			checked(t, receive(t, done))
			if len(app.Observe()) != 1 {
				t.Fatal("expected one settlement error during drain")
			}
			if e := <-app.Observe(); e.Kind != ObservedError || e.Code != tc.code {
				t.Fatal("unexpected observation", e)
			}
			monitorMetrics(t, monitor, "jobloom_queue_wait_seconds_count 1", "jobloom_job_duration_seconds_count 0")
			job, err := store.GetJob(t.Context(), out.Job.ID)
			checked(t, err)
			n, err := app.RunOnce(t.Context(), "default", 1)
			checked(t, err)
			if job.Status != tc.status || job.Attempts != 1 || n != 0 || calls.Load() != 1 {
				t.Fatal("unexpected settlement or direct replay")
			}
		})
	}
}

type firstWorkerFaults struct {
	*MemoryBackend
	claims  atomic.Int32
	pending chan struct{}
}

func (s *firstWorkerFaults) Claim(ctx context.Context, r ClaimRequest) ([]ClaimedJob, error) {
	switch s.claims.Add(1) {
	case 1:
		return nil, ErrBackendUnavailable
	case 3:
		close(s.pending)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.MemoryBackend.Claim(ctx, r)
}

func (s *firstWorkerFaults) Heartbeat(context.Context, string, string, int64, time.Duration, string) error {
	return ErrBackendUnavailable
}

func TestWorkerClaimAndRenewalFailures(t *testing.T) {
	db, advance := controlledStore()
	store := &firstWorkerFaults{MemoryBackend: db, pending: make(chan struct{})}
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{LeaseDuration: 150 * time.Millisecond, PollInterval: 5 * time.Millisecond}))
	monitor := app.Monitor()
	checked(t, app.RegisterJob("work", func(ctx context.Context, j *Job) error {
		if j.Attempts == 1 {
			<-ctx.Done()
		}
		return nil // A late success after losing the lease must not settle the Job.
	}))
	out, err := app.Enqueue(t.Context(), "work", nil, WithMaxAttempts(2))
	checked(t, err)
	stop, done := startTest(t, app)
	for range 2 {
		if e := receive(t, app.Observe()); e.Kind != ObservedError || e.Code != "backend_unavailable" {
			t.Fatal("expected claim and renewal errors", e)
		}
	}
	receive(t, store.pending)
	stop()
	checked(t, receive(t, done))
	if len(app.Observe()) != 0 {
		t.Fatal("cancelling a pending claim is not a backend fault")
	}
	monitorMetrics(t, monitor, "jobloom_queue_wait_seconds_count 1", "jobloom_job_duration_seconds_count 0", "jobloom_backend_degraded 0")
	job, err := db.GetJob(t.Context(), out.Job.ID)
	checked(t, err)
	if job.Status != JobStatusRunning || job.Attempts != 1 {
		t.Fatal("unexpected retry or early settlement")
	}
	advance(time.Second)
	ids, err := db.RescueExpiredLeases(t.Context())
	checked(t, err)
	if len(ids) != 1 || ids[0] != job.ID {
		t.Fatal("missing expired lease")
	}
	next := New(WithBackend(db))
	checked(t, next.RegisterJob("work", func(context.Context, *Job) error { return nil }))
	n, err := next.RunOnce(t.Context(), "default", 1)
	checked(t, err)
	job, err = db.GetJob(t.Context(), out.Job.ID)
	checked(t, err)
	if n != 1 || job.Status != JobStatusCompleted || job.Attempts != 2 {
		t.Fatal("expected one new attempt after takeover")
	}
}
