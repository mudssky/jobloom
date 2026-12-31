package main

import (
	"context"
	"errors"
	jl "github.com/mudssky/jobloom/go"
	"path/filepath"
	"testing"
	"time"
)

func fixture(t *testing.T) *indexer {
	t.Helper()
	s, err := open(t.Context(), filepath.Join(t.TempDir(), "documents.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.db.Close() })
	return s
}

func TestCheckpointSurvivesTakeover(t *testing.T) {
	ctx := t.Context()
	s := fixture(t)
	l := jl.New(jl.WithBackend(s.db))
	_, err := l.Enqueue(ctx, kind, []string{"first page", "last"}, jl.WithMaxAttempts(2))
	if err != nil {
		t.Fatal(err)
	}
	claim := func(lease time.Duration) jl.Job {
		t.Helper()
		jobs, err := s.db.Claim(ctx, jl.ClaimRequest{Queue: "default", WorkerID: "reader", Limit: 1, LeaseDuration: lease})
		if err != nil || len(jobs) != 1 {
			t.Fatalf("claim: %v %d", err, len(jobs))
		}
		return jobs[0].Job
	}
	old := claim(300 * time.Millisecond)
	if err = s.save(ctx, &old, progress{1, 2}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(*old.LockedUntil) + 5*time.Millisecond)
	if err = s.save(ctx, &old, progress{2, 55}); !errors.Is(err, jl.ErrFencingMismatch) {
		t.Fatal("expired write:", err)
	}
	if _, err = s.db.RescueExpiredLeases(ctx); err != nil {
		t.Fatal(err)
	}
	current := claim(time.Minute)
	if current.FencingToken <= old.FencingToken || current.ID != old.ID {
		t.Fatal("missing takeover")
	}
	if err = s.index(ctx, &current); err != nil {
		t.Fatal(err)
	}
	if err = s.save(ctx, &old, progress{3, 99}); !errors.Is(err, jl.ErrFencingMismatch) {
		t.Fatal("stale write:", err)
	}
	if _, err = s.db.Complete(ctx, old.ID, old.ActiveAttemptID, old.FencingToken, nil); !errors.Is(err, jl.ErrFencingMismatch) {
		t.Fatal("stale ack:", err)
	}
	if _, err = s.db.Complete(ctx, current.ID, current.ActiveAttemptID, current.FencingToken, current.Result); err != nil {
		t.Fatal(err)
	}
	p, err := s.load(ctx, current.ID)
	if err != nil || p != (progress{2, 3}) {
		t.Fatal(p, err)
	}
}

func TestRunPauseAndActiveCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := fixture(t)
	l := jl.New(jl.WithBackend(s.db), jl.WithRuntime(jl.RuntimeOptions{LeaseDuration: 600 * time.Millisecond}))
	started := make(chan jl.Job, 1)
	if err := l.RegisterJob(kind, func(work context.Context, j *jl.Job) error {
		started <- *j
		<-work.Done()
		return work.Err()
	}); err != nil {
		t.Fatal(err)
	}
	run, err := l.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: kind, Queue: "default", RunConcurrency: 1, MaxAttempts: 1, Items: []jl.SubmitRunItem{{ItemKey: "one", Payload: []byte("{}")}, {ItemKey: "two", Payload: []byte("{}")}}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := l.RunOnce(ctx, "default", 1); done <- err }()
	var active jl.Job
	select {
	case active = <-started:
	case err := <-done:
		t.Fatalf("worker stopped: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if n, err := l.RunOnce(ctx, "default", 1); n != 0 || err != nil {
		t.Fatal("run budget", n, err)
	}
	if _, err = s.db.PauseRun(ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	if err = s.save(ctx, &active, progress{1, 2}); err != nil {
		t.Fatal("pause interrupted owner", err)
	}
	if _, err = s.db.CancelJob(ctx, active.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, jl.ErrFencingMismatch) {
			t.Fatal("lost lease:", err)
		}
	case <-ctx.Done():
		t.Fatal("worker did not observe cancellation")
	}
	if n, err := l.RunOnce(ctx, "default", 1); n != 0 || err != nil {
		t.Fatal("paused admission", n, err)
	}
	if _, err = s.db.ResumeRun(ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	remaining, err := s.db.Claim(ctx, jl.ClaimRequest{Queue: "default", WorkerID: "second", LeaseDuration: time.Minute, Limit: 2})
	if err != nil || len(remaining) != 1 || remaining[0].Job.ID == active.ID {
		t.Fatal("resume", err)
	}
}

func TestFastPagesFlushOnlyFinalSummary(t *testing.T) {
	s := fixture(t)
	ctx := t.Context()
	l := jl.New(jl.WithBackend(s.db))
	if err := l.RegisterJob(kind, s.index); err != nil {
		t.Fatal(err)
	}
	// Any per-page progress writes would require updating the first row.
	if _, err := s.db.DB().ExecContext(ctx, `CREATE TRIGGER count_once BEFORE UPDATE ON document_index
 BEGIN SELECT RAISE(ABORT,'extra flush'); END`); err != nil {
		t.Fatal(err)
	}
	out, err := l.Enqueue(ctx, kind, []string{"a b", "c", "d e"})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := l.RunOnce(ctx, "default", 1); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if p, err := s.load(ctx, out.Job.ID); err != nil || p != (progress{3, 5}) {
		t.Fatal(p, err)
	}
}
