package jobloom

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestRetentionBoundsAndSupervision(t *testing.T) {
	store, advance := controlledStore()
	l := New(WithBackend(store))
	out, err := l.Enqueue(t.Context(), "fetch", nil)
	checked(t, err)
	_, err = store.CancelJob(t.Context(), out.Job.ID)
	checked(t, err)
	advance(time.Millisecond)
	for _, policy := range []RetentionPolicy{
		{Jobs: -time.Second}, {Dead: time.Nanosecond}, {ScheduleRuns: time.Millisecond + 1},
		{Receipts: 315360000001 * time.Millisecond}, {Jobs: time.Millisecond, Limit: -1}, {Jobs: time.Millisecond, Limit: 65},
	} {
		if _, err := l.Cleanup(t.Context(), policy); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("accepted invalid policy")
		}
	}
	normalized, err := (RetentionPolicy{Receipts: 315360000000 * time.Millisecond}).Normalize()
	checked(t, err)
	if normalized.Limit != 16 {
		t.Fatal("wrong default page size")
	}
	if _, err := store.GetJob(t.Context(), out.Job.ID); err != nil {
		t.Fatal("invalid retention mutated job")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.RunCleanup(ctx, time.Hour, RetentionPolicy{Jobs: time.Millisecond}) }()
	eventually(t, func() bool { _, err := store.GetJob(t.Context(), out.Job.ID); return errors.Is(err, ErrNotFound) })
	cancel()
	if err := receive(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal("cleanup not cancellable")
	}
	if err := l.RunCleanup(t.Context(), 0, RetentionPolicy{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("accepted hot loop")
	}
}

func TestMemoryRetentionRevisitsProtectedGroups(t *testing.T) {
	store, advance := controlledStore()
	ctx := t.Context()
	for _, n := range []int{1025, 620, 430} {
		r, err := store.SubmitRun(ctx, SubmitRunRequest{TaskType: "work", Items: make([]SubmitRunItem, n)})
		checked(t, err)
		_, err = store.CancelRun(ctx, r.ID)
		checked(t, err)
	}
	advance(time.Millisecond)
	for _, count := range []int{620, 430, 0} {
		report, err := store.Cleanup(ctx, RetentionPolicy{Jobs: time.Millisecond})
		checked(t, err)
		if report.Jobs != count || report.Runs != min(1, count) {
			t.Fatal("membership budget violation", report)
		}
	}
	stats, err := store.QueueStats(ctx)
	checked(t, err)
	if len(stats) != 1 || stats[0].Cancelled != 1025 {
		t.Fatal("oversized group was partly removed")
	}
}

func TestMemoryRetentionUsesLaterFinishAndFrozenPage(t *testing.T) {
	store, advance := controlledStore()
	ctx := t.Context()
	r, err := store.SubmitRun(ctx, SubmitRunRequest{TaskType: "work", Items: make([]SubmitRunItem, 2)})
	checked(t, err)
	claimed, err := store.Claim(ctx, ClaimRequest{WorkerID: "owner"})
	checked(t, err)
	c := claimed[0]
	_, err = store.FailOrRetry(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "fail", "", nil)
	checked(t, err)
	advance(2 * time.Hour)
	_, err = store.CancelRun(ctx, r.ID)
	checked(t, err)
	advance(time.Millisecond)
	p := RetentionPolicy{Jobs: time.Millisecond, Dead: time.Hour}
	report, err := store.Cleanup(ctx, p)
	checked(t, err)
	if report.Jobs != 0 {
		t.Fatal("expired member shortened Run window")
	}
	advance(time.Hour)
	report, err = store.Cleanup(ctx, p)
	checked(t, err)
	if report.Jobs != 2 || report.Runs != 1 || len(store.attempts) != 0 {
		t.Fatal("protected group was not revisited")
	}

	input := make([]EnqueueRequest, 65)
	for i := range input {
		input[i].JobType = "work"
	}
	jobs, err := store.EnqueueBatch(ctx, input)
	checked(t, err)
	_, err = store.CancelJob(ctx, jobs[64].ID)
	checked(t, err)
	advance(time.Millisecond)
	report, err = store.Cleanup(ctx, p)
	checked(t, err)
	if report.Jobs != 0 {
		t.Fatal("unbounded memory scan")
	}
	_, err = store.EnqueueBatch(ctx, input)
	checked(t, err)
	report, err = store.Cleanup(ctx, p)
	checked(t, err)
	if report.Jobs != 1 {
		t.Fatal("new arrivals starved the sweep")
	}
}

func TestMemoryRevokesSaturatedClaims(t *testing.T) {
	store := NewMemoryBackend()
	ctx := t.Context()
	a, err := store.Enqueue(ctx, EnqueueRequest{JobType: "work", Priority: 10})
	checked(t, err)
	b, err := store.Enqueue(ctx, EnqueueRequest{JobType: "work"})
	checked(t, err)
	store.jobs[a.Job.ID].FencingToken = math.MaxInt64 - 1
	store.jobs[b.Job.ID].FencingToken = math.MaxInt64
	if _, err = store.Claim(ctx, ClaimRequest{WorkerID: "a", Limit: 2}); !errors.Is(err, ErrInvalidTransition) || len(store.running) != 0 || len(store.attempts) != 0 {
		t.Fatal("overflow mutated the claim set")
	}
	claims, err := store.Claim(ctx, ClaimRequest{WorkerID: "a"})
	checked(t, err)
	for _, id := range []string{a.Job.ID, b.Job.ID} {
		row, err := store.CancelJob(ctx, id)
		checked(t, err)
		if row.FencingToken != math.MaxInt64 || row.ActiveAttemptID != "" {
			t.Fatal("token wrap or active attempt")
		}
	}
	if _, err = store.Complete(ctx, a.Job.ID, claims[0].Attempt.ID, math.MaxInt64, nil); !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("stale claim remained live")
	}
}
