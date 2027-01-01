package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// RunRuntimeConformance checks worker, scheduling and policy behavior on
// the same store as the backend suite, with a fresh namespace for each case.
func RunRuntimeConformance(t *testing.T, factory Factory) {
	for _, tc := range []struct {
		name string
		run  func(*scenario)
	}{
		{"C06", retryAfter}, {"C15", rateAndCache}, {"C22", typedWorker},
		{"C28", coalesced}, {"C28_pinned_calendars", pinnedCalendars}, {"lease-loss-cancels-worker", workerLease},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := factory(t)
			if f.Peer == nil {
				f.Peer = f.Store
			}
			tc.run(&scenario{t, f, t.Context()})
		})
	}
}

func typedWorker(s *scenario) {
	l := jl.New(jl.WithBackend(s.Store))
	unknown := s.enqueue(jl.EnqueueRequest{JobType: "convert", Priority: jl.PriorityUrgent}).Job
	known := s.enqueue(jl.EnqueueRequest{JobType: "fetch"}).Job
	var calls int
	s.check(l.RegisterJob("fetch", func(_ context.Context, job *jl.Job) error {
		calls++
		if job.ID != known.ID {
			return jl.ErrInvalidArgument
		}
		return nil
	}))
	s.code(l.RegisterJob("fetch", func(context.Context, *jl.Job) error { return nil }), "already_exists")
	n, err := l.RunOnce(s.ctx, "default", 1)
	s.check(err)
	s.want(n == 1 && calls == 1, "typed worker did not consume its queue")
	empty := jl.New(jl.WithBackend(s.Store))
	n, err = empty.RunOnce(s.ctx, "default", 1)
	s.code(err, "registry_not_configured")
	s.want(n == 0, "empty registry consumed another job")
	a, b := s.job(unknown.ID), s.job(known.ID)
	s.want(a.Attempts == 0 && a.Status == jl.JobStatusPending && b.Attempts == 1 && b.Status == jl.JobStatusCompleted, "unexpected handler resolution")
	stats, err := s.Store.QueueStats(s.ctx)
	s.check(err)
	s.want(len(stats) == 1 && stats[0].Dead == 0, "unregistered type was moved to DLQ")
}

func coalesced(s *scenario) {
	for _, tc := range []struct{ zone, expression, after, next string }{
		{"America/New_York", "30 2 * * *", "2026-03-08T05:00:00Z", "2026-03-09T06:30:00Z"},
		{"America/New_York", "30 1 * * *", "2026-11-01T04:00:00Z", "2026-11-01T05:30:00Z"},
		{"America/New_York", "30 1 * * *", "2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z"},
		{"UTC", "5 * * * * *", "2026-01-01T00:00:00Z", "2026-01-01T00:00:05Z"},
	} {
		def := jl.Cron("calendar-"+tc.after, tc.expression)
		def.Timezone = tc.zone
		after, err := time.Parse(time.RFC3339, tc.after)
		s.check(err)
		next, err := def.NextAfter(after, after)
		s.check(err)
		s.want(next.UTC().Format(time.RFC3339Nano) == tc.next, "non-portable cron instant after "+tc.after)
		st, err := s.Store.UpsertSchedule(s.ctx, def, &next)
		s.check(err)
		s.want(st.Timezone == tc.zone && st.NextRunAt != nil && st.NextRunAt.Equal(next), "zone or occurrence did not round-trip")
	}

	def := jl.Every("overdue", 10*time.Second)
	start := s.now().Add(-33500 * time.Millisecond)
	_, err := s.Store.UpsertSchedule(s.ctx, def, &start)
	s.check(err)
	l := jl.New(jl.WithBackend(s.Store))
	fired := make(chan struct{}, 1)
	st, err := l.RegisterSchedule(s.ctx, def, func(context.Context) (string, error) {
		select {
		case fired <- struct{}{}:
		default:
		}
		return "", nil
	})
	s.check(err)
	s.want(st.Revision == 1 && st.NextRunAt.Equal(start), "registration reset a pending occurrence")
	ctx, stop := context.WithCancel(s.ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- l.Start(ctx) }()
	select {
	case <-fired:
	case err := <-done:
		s.Fatalf("scheduler exited before dispatch: %v", err)
	case <-time.After(5 * time.Second):
		s.Fatal("overdue occurrence was never dispatched")
	}
	stop()
	select {
	case err := <-done:
		s.check(err)
	case <-time.After(5 * time.Second):
		s.Fatal("scheduler did not drain")
	}
	current := s.scheduleState(def.ID)
	s.want(current.NextRunAt.Equal(start.Add(40*time.Second)), "misfire shifted the fixed-rate anchor")
	rows := s.history(def.ID)
	s.want(len(rows) == 1 && rows[0].ScheduledFor.Equal(start) && rows[0].Status == jl.ScheduleRunCompleted, "unexpected coalesced execution history")
}

func retryAfter(s *scenario) {
	app := jl.New(jl.WithBackend(s.Store))
	calls := 0
	s.check(app.RegisterJob("fetch", func(context.Context, *jl.Job) error {
		calls++
		if calls == 2 {
			return jl.RetryAfter(time.Millisecond, errors.New("last retry"))
		}
		return jl.RetryAfter(321*time.Millisecond, errors.New("retry"))
	}, jl.WithRetryPolicy(jl.RetryPolicy{MaxAttempts: 2, BaseDelay: 5 * time.Second, Jitter: 200 * time.Millisecond})))
	out, err := app.Enqueue(s.ctx, "fetch", nil)
	s.check(err)
	s.want(out.Job.MaxAttempts == 2, "handler retry budget was not persisted")
	begin := s.now()
	n, err := app.RunOnce(s.ctx, "default", 1)
	s.check(err)
	j := s.job(out.Job.ID)
	s.want(n == 1 && j.Status == jl.JobStatusRetryWait, "initial failure not acknowledged as retry")
	// Bound the backend clock at the retry decision. For a frozen clock this
	// is exact; on a live server the actual write may straddle a millisecond.
	s.want(!j.RunAt.Before(begin.Add(321*time.Millisecond)) && !j.RunAt.After(j.UpdatedAt.Add(321*time.Millisecond)), "RetryAfter included policy delay or jitter")
	if s.AdvanceTo != nil {
		s.at(j.RunAt.Add(-time.Millisecond))
	}
	n, err = app.RunOnce(s.ctx, "default", 1)
	s.check(err)
	s.want(n == 0 && calls == 1, "delay bypassed")
	s.at(j.RunAt)
	n, err = app.RunOnce(s.ctx, "default", 1)
	s.check(err)
	j = s.job(j.ID)
	s.want(n == 1 && calls == 2 && j.Status == jl.JobStatusDead && j.Attempts == 2, "retry budget did not terminate")
	s.statuses(j.ID, jl.AttemptStatusRetry, jl.AttemptStatusFailed)
	stats, err := s.Store.QueueStats(s.ctx)
	s.check(err)
	s.want(len(stats) == 1 && stats[0].Dead == 1, "DLQ inventory")
}

func rateAndCache(s *scenario) {
	app := jl.New(jl.WithBackend(s.Store), jl.WithRuntime(jl.RuntimeOptions{Concurrency: 2, PollInterval: 10 * time.Millisecond}))
	var mu sync.Mutex
	var starts []time.Time
	active, peak := 0, 0
	handler := func(_ context.Context, j *jl.Job) error {
		mu.Lock()
		starts = append(starts, time.Now())
		active++
		peak = max(peak, active)
		mu.Unlock()
		time.Sleep(60 * time.Millisecond)
		j.Result = json.RawMessage(`{"v":1}`)
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	}
	for _, typ := range []string{"fetch", "scrape"} {
		s.check(app.RegisterJob(typ, handler,
			jl.WithRateLimit(jl.RateLimitPolicy{Resource: "origin", MaxConcurrency: 1, MinStartInterval: 100 * time.Millisecond}),
			jl.WithCache(jl.CachePolicy{TTL: time.Second})))
	}
	add := func(typ, key string, priority jl.Priority) jl.Job {
		out, err := app.Enqueue(s.ctx, typ, nil, jl.WithPriority(priority), jl.WithCacheKey(key))
		s.check(err)
		return out.Job
	}
	x := add("fetch", "v1:x", 10)
	y := add("scrape", "v1:y", 0)
	ctx, stop := context.WithTimeout(s.ctx, 8*time.Second)
	done := make(chan struct{})
	var exit error
	go func() { defer close(done); exit = app.Start(ctx) }()
	defer func() {
		stop()
		select {
		case <-done:
			if exit != nil {
				s.Errorf("shutdown failed: %v", exit)
			}
		case <-time.After(5 * time.Second):
			s.Error("workers did not drain")
		}
	}()
	await := func(hit bool) {
		for {
			if ctx.Err() != nil {
				s.Fatal("timed out waiting for completion")
			}
			select {
			case <-done:
				s.Fatalf("runtime stopped before settling jobs: %v", exit)
			case event := <-app.Observe():
				if event.Kind == jl.ObservedError {
					s.Fatalf("runtime error: %s", event.Code)
				}
				if event.Kind == jl.ObservedJob {
					s.want(event.Status == jl.JobStatusCompleted, "job failed instead of completing")
					s.want(event.CacheHit == hit, "incorrect cache-hit event")
					return
				}
			case <-ctx.Done():
				s.Fatal("runtime did not settle jobs")
			}
		}
	}
	await(false)
	await(false)
	s.want(s.job(x.ID).Status == jl.JobStatusCompleted && s.job(y.ID).Status == jl.JobStatusCompleted, "worker pool did not drain")
	calls := func() int { mu.Lock(); defer mu.Unlock(); return len(starts) }
	mu.Lock()
	count, maxActive := len(starts), peak
	var gap time.Duration
	if count == 2 {
		gap = starts[1].Sub(starts[0])
	}
	mu.Unlock()
	s.want(count == 2 && maxActive == 1, "resource gate did not share capacity")
	s.want(gap >= 100*time.Millisecond, "actual handler starts were not paced")
	run := func(hit bool) {
		j := add("fetch", "v1:x", 0)
		await(hit)
		s.want(s.job(j.ID).Status == jl.JobStatusCompleted, "acknowledgement not visible")
		s.statuses(j.ID, jl.AttemptStatusCompleted)
		var result struct{ V int }
		s.check(json.Unmarshal(s.job(j.ID).Result, &result))
		s.want(result.V == 1, "cached result differs")
	}
	run(true)
	s.want(calls() == 2, "cache hit executed callback")
	s.at(s.now().Add(1100 * time.Millisecond))
	run(false)
	s.want(calls() == 3, "expired value reused")
}

// Exercise real renewal against the backend, not only a mocked beat counter.
// Cancelling from a peer must reach a blocked handler and prevent its late ack.
func workerLease(s *scenario) {
	l := jl.New(jl.WithBackend(s.Store), jl.WithRuntime(jl.RuntimeOptions{LeaseDuration: 900 * time.Millisecond}))
	started := make(chan time.Time, 1)
	stopped := make(chan struct{})
	s.check(l.RegisterJob("fetch", func(ctx context.Context, j *jl.Job) error {
		started <- *j.LockedUntil
		<-ctx.Done()
		close(stopped)
		return nil
	}))
	j := s.enqueue(jl.EnqueueRequest{JobType: "fetch"}).Job
	ctx, cancel := context.WithTimeout(s.ctx, 6*time.Second)
	defer cancel()
	var n int
	var err error
	done := make(chan struct{})
	go func() { defer close(done); n, err = l.RunOnce(ctx, "default", 1) }()
	var original time.Time
	select {
	case original = <-started:
	case <-ctx.Done():
		s.Fatal("handler did not start")
	case <-done:
		s.Fatalf("worker returned before handler: %v", err)
	}
	if s.AdvanceTo != nil {
		s.at(original.Add(-500 * time.Millisecond))
	}
	for {
		state, e := s.Peer.GetJob(ctx, j.ID)
		s.check(e)
		if state.LockedUntil != nil && state.LockedUntil.After(original) {
			break
		}
		select {
		case <-ctx.Done():
			s.Fatal("no automatic renewal")
		case <-done:
			s.Fatalf("premature lease loss: %v", err)
		case <-time.After(15 * time.Millisecond):
		}
	}
	_, e := s.Peer.CancelJob(ctx, j.ID)
	s.check(e)
	select {
	case <-stopped:
	case <-ctx.Done():
		s.Fatal("blocked handler did not observe lease loss")
	}
	select {
	case <-done:
	case <-ctx.Done():
		s.Fatal("worker did not return after cancellation")
	}
	s.want(ctx.Err() == nil && n == 0 && err != nil, "late completion counted as successful")
	s.want(s.job(j.ID).Status == jl.JobStatusCancelled, "worker overwrote peer cancellation")
	s.statuses(j.ID, jl.AttemptStatusLost)
}
