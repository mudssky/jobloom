package conformance

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func replaceLimits(s *scenario) {
	ids := make([]string, 4)
	for i := range ids {
		ids[i] = s.enqueue(jl.EnqueueRequest{ConcurrencyKey: "A", Priority: jl.Priority(4 - i)}).Job.ID
	}
	set := func(interval *time.Duration, cap *int) jl.ResourceLimit {
		v, err := s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: "A", MinInterval: interval, MaxConcurrency: cap})
		s.check(err)
		return v
	}
	set(durPtr(time.Minute), nil)
	c := s.claim("a", 1, ids[0])[0]
	s.complete(c)
	replaced := set(durPtr(time.Millisecond), nil)
	s.want(replaced.NextAllowedAt != nil && replaced.NextAllowedAt.Equal(c.Attempt.StartedAt.Add(time.Minute)), "positive interval shortened a live start gate")
	s.claim("a", 1)
	s.want(set(nil, intPtr(2)).NextAllowedAt == nil, "omitted interval did not clear ordinary gate")
	s.complete(s.claim("a", 1, ids[1])[0])
	set(durPtr(time.Minute), nil)
	s.complete(s.claim("a", 1, ids[2])[0])
	s.want(set(durPtr(0), nil).NextAllowedAt == nil, "explicit zero did not clear ordinary gate")
	s.complete(s.claim("a", 1, ids[3])[0])
	rl, err := s.Store.(jl.ResourceLimitStore).GetResourceLimit(s.ctx, "A")
	s.check(err)
	s.want(rl != nil && rl.NextAllowedAt == nil, "zero pacing issued an ordinary start gate")
}

func explicitCooldown(s *scenario) {
	ops := s.controls()
	key := "A"
	j := s.enqueue(jl.EnqueueRequest{ConcurrencyKey: key, Priority: 10}).Job
	k := s.enqueue(jl.EnqueueRequest{ConcurrencyKey: key, Priority: 9}).Job
	b := s.enqueue(jl.EnqueueRequest{ConcurrencyKey: "B"}).Job
	_, err := ops.CooldownResource(s.ctx, key, time.Second)
	s.code(err, "not_found")
	_, err = s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: key, MaxConcurrency: intPtr(2)})
	s.check(err)
	for _, d := range []time.Duration{0, -time.Millisecond, time.Millisecond + 1, 24*time.Hour + time.Millisecond} {
		_, err = ops.CooldownResource(s.ctx, key, d)
		s.code(err, "invalid_argument")
	}
	start := s.now()
	u, err := ops.CooldownResource(s.ctx, key, 350*time.Millisecond)
	s.check(err)
	s.want(!u.Before(start.Add(350*time.Millisecond)), "cooldown not based on store time")
	same, err := s.governance().CooldownResource(s.ctx, key, 10*time.Millisecond)
	s.check(err)
	s.want(same.Equal(u), "shorter cooldown replaced a longer one")
	end, err := ops.CooldownResource(s.ctx, key, 600*time.Millisecond)
	s.check(err)
	s.want(end.After(u), "longer cooldown not persisted")
	limit, err := s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: key, MinInterval: durPtr(0)})
	s.check(err)
	s.want(limit.CooldownUntil != nil && limit.CooldownUntil.Equal(end) && limit.NextAllowedAt == nil, "replacement reset cooldown")
	_, err = s.limits().DeleteResourceLimit(s.ctx, key)
	s.code(err, "invalid_state_transition")
	s.complete(s.claim("a", 1, b.ID)[0])
	if s.AdvanceTo != nil {
		s.at(end.Add(-time.Millisecond))
	}
	s.claim("a", 1)
	s.at(end)
	_, err = s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: key, MinInterval: durPtr(time.Minute)})
	s.check(err)
	first := s.claim("a", 1, j.ID)[0]
	retry := s.now().Add(time.Minute)
	s.fail(first, &retry)
	secondEnd, err := ops.CooldownResource(s.ctx, key, 20*time.Millisecond)
	s.check(err)
	s.at(secondEnd)
	s.claim("a", 1)
	removed, err := s.limits().DeleteResourceLimit(s.ctx, key)
	s.check(err)
	s.want(removed, "elapsed cooldown still prevented deletion")
	fresh, err := s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: key, MaxConcurrency: intPtr(1)})
	s.check(err)
	s.want(fresh.NextAllowedAt == nil && fresh.CooldownUntil == nil, "recreated resource retained gates")
	s.claim("a", 1, k.ID)
	s.want(s.job(j.ID).Status == jl.JobStatusRetryWait && s.job(j.ID).RunAt.Equal(retry), "cooldown modified retry timing")
}

func attemptDeadline(s *scenario) {
	timeout := 350 * time.Millisecond
	j := s.enqueue(jl.EnqueueRequest{ExecutionTimeout: &timeout, Priority: 3, MaxAttempts: 2, CacheKey: "result_v1"}).Job
	last := s.enqueue(jl.EnqueueRequest{ExecutionTimeout: &timeout, Priority: 2, MaxAttempts: 1}).Job
	early := s.enqueue(jl.EnqueueRequest{ExecutionTimeout: durPtr(250 * time.Millisecond), Priority: 1, MaxAttempts: 1}).Job
	c := s.reserve("default", 1, 200*time.Millisecond)[0]
	tie := s.reserve("default", 1, timeout)[0]
	short := s.reserve("default", 1, 90*time.Millisecond)[0]
	s.want(c.Job.ID == j.ID && tie.Job.ID == last.ID && short.Job.ID == early.ID, "wrong timeout claim order")
	s.check(s.Store.Heartbeat(s.ctx, j.ID, c.Attempt.ID, 1, time.Minute, "progress"))
	until := c.Attempt.StartedAt.Add(timeout)
	stored, err := s.Peer.GetJob(s.ctx, j.ID)
	s.check(err)
	s.want(c.Attempt.ExecutionDeadline != nil && c.Attempt.ExecutionDeadline.Equal(until) && stored.LockedUntil.Equal(until) && tie.Job.LockedUntil.Equal(*tie.Attempt.ExecutionDeadline) &&
		short.Job.LockedUntil.Before(*short.Attempt.ExecutionDeadline), "lease did not respect the immutable cutoff")
	s.at(*tie.Attempt.ExecutionDeadline)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var failures [4]error
	var rescued []string
	var rescueErr error
	after := s.now().Add(time.Second)
	for _, action := range []func(){
		func() { failures[0] = s.Store.Heartbeat(s.ctx, j.ID, c.Attempt.ID, 1, time.Minute, "late") },
		func() {
			_, failures[1] = s.Peer.Complete(s.ctx, j.ID, c.Attempt.ID, 1, json.RawMessage(`{"late":true}`))
		},
		func() { _, failures[2] = s.Store.FailOrRetry(s.ctx, j.ID, c.Attempt.ID, 1, "late", "late", nil) },
		func() { _, failures[3] = s.Peer.FailOrRetry(s.ctx, j.ID, c.Attempt.ID, 1, "late", "late", &after) },
		func() { rescued, rescueErr = s.Peer.RescueExpiredLeases(s.ctx) },
	} {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; action() }()
	}
	close(start)
	wg.Wait()
	for _, err := range failures {
		s.code(err, "fencing_mismatch")
	}
	s.check(rescueErr)
	later, err := s.Store.RescueExpiredLeases(s.ctx)
	s.check(err)
	s.want(len(rescued)+len(later) == 3, "rescue winner did not settle exactly once")
	s.rescue(0)
	for id, cause := range map[string]string{j.ID: "execution_timeout", last.ID: "execution_timeout", early.ID: "lease_expired"} {
		a := s.attempts(id)
		s.want(len(a) == 1 && a[0].Status == jl.AttemptStatusLost && a[0].ErrorCode == cause && a[0].ExecutionDeadline != nil && len(a[0].Result) == 0, "late result or wrong lost cause")
		if id != j.ID {
			s.want(s.job(id).Status == jl.JobStatusDead, "exhausted rescue did not enter DLQ")
		}
	}
	next := s.reserve("default", 1, time.Minute)
	s.want(len(next) == 1 && next[0].Job.FencingToken == 2 && next[0].Job.Attempts == 2 &&
		next[0].Job.LockedUntil.Equal(next[0].Attempt.StartedAt.Add(timeout)) && next[0].Job.LockedUntil.After(until), "new claim reused first attempt deadline")
	s.complete(next[0])
	// Include a real runtime with a long renewable lease. A timed-out
	// callback returning a result cannot settle or publish into the cache.
	app := jl.New(jl.WithBackend(s.Store))
	s.check(app.RegisterJob("slow", func(ctx context.Context, j *jl.Job) error {
		<-ctx.Done()
		j.Result = json.RawMessage(`"too late"`)
		return nil
	}, jl.WithCache(jl.CachePolicy{TTL: time.Minute})))
	admitted, err := app.Enqueue(s.ctx, "slow", nil, jl.WithExecutionTimeout(180*time.Millisecond), jl.WithCacheKey("result_v1"))
	s.check(err)
	ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
	defer cancel()
	n, err := app.RunOnce(ctx, "default", 1)
	s.code(err, "fencing_mismatch")
	s.want(n == 0 && len(s.job(admitted.Job.ID).Result) == 0, "late handler counted or persisted")
	value, err := s.Store.(jl.CacheStore).CacheGet(s.ctx, "result_v1")
	s.check(err)
	s.want(value == nil, "late handler filled cache")
}

func expiryPass(s *scenario) {
	ops := s.controls()
	_, err := ops.PauseQueue(s.ctx, "default")
	s.check(err)
	now := s.now()
	for _, d := range []time.Duration{0, -time.Second, time.Millisecond + 1, 24*time.Hour + time.Millisecond} {
		_, err = s.Store.Enqueue(s.ctx, jl.EnqueueRequest{JobType: "fetch", ExecutionTimeout: &d})
		s.code(err, "invalid_argument")
	}
	_, err = s.Store.(jl.BatchEnqueuer).EnqueueBatch(s.ctx, []jl.EnqueueRequest{{JobType: "fetch"}, {JobType: "fetch", ExpiresAt: &now}})
	s.code(err, "invalid_argument")
	later := now.Add(time.Minute)
	_, err = s.Store.Enqueue(s.ctx, jl.EnqueueRequest{JobType: "fetch", RunAt: later, ExpiresAt: &later})
	s.code(err, "invalid_argument")
	_, err = s.Store.SubmitRun(s.ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{}, {ExpiresAt: &now}}})
	s.code(err, "invalid_argument")
	s.totals(0, 0)
	now = s.now()
	expiry := now.Add(350 * time.Millisecond)
	memberExpiry := expiry.Add(10 * time.Millisecond)
	req := jl.EnqueueRequest{JobType: "fetch", RunAt: now.Add(100 * time.Millisecond), ExpiresAt: &expiry, DedupKey: "shared", SubmissionID: "rec"}
	j := s.enqueue(req).Job
	r := s.run(jl.SubmitRunRequest{Items: []jl.SubmitRunItem{{ItemKey: "m", ExpiresAt: &memberExpiry}}})
	_, err = s.Store.PauseRun(s.ctx, r.ID)
	s.check(err)
	_, err = ops.ExpireJobs(s.ctx, 65)
	s.code(err, "invalid_argument")
	n, err := ops.ExpireJobs(s.ctx, 1)
	s.check(err)
	s.want(n == 0, "future job expired")
	s.at(memberExpiry)
	duplicate := s.enqueue(jl.EnqueueRequest{DedupKey: "shared", Priority: 10})
	s.want(duplicate.Deduplicated && !duplicate.PriorityBumped && duplicate.Job.ID == j.ID, "unsettled expiry released or revived active key")
	n, err = ops.ExpireJobs(s.ctx, 1)
	s.check(err)
	s.want(n == 1 && s.job(j.ID).LastErrorCode == "job_expired" && s.items(r.ID)["m"].Status == jl.JobStatusPending, "expiry did not respect due order and limit")
	n, err = ops.ExpireJobs(s.ctx, 1)
	s.check(err)
	s.want(n == 1, "paused member not expired")
	n, err = ops.ExpireJobs(s.ctx, 1)
	s.check(err)
	s.want(n == 0, "expiry counted a transition twice")
	member := s.items(r.ID)["m"]
	for _, item := range []jl.Job{s.job(j.ID), member} {
		s.want(item.Status == jl.JobStatusCancelled && item.LastErrorCode == "job_expired" && item.Attempts == 0 && item.FinishedAt != nil, "expiry charged budget or lost private reason")
		s.statuses(item.ID)
	}
	parent := s.state(r.ID)
	s.want(parent.Status == jl.RunStatusFailed && parent.CancelledItems == 1 && parent.RunningItems == 0 && parent.FailedItems == 0, "expiry did not recompute paused Run")
	receipt := s.enqueue(req)
	s.want(receipt.Deduplicated && receipt.Job.ID == j.ID, "expiry lost submission receipt")
	s.want(!s.enqueue(jl.EnqueueRequest{DedupKey: "shared"}).Deduplicated, "expiry retained active dedup")
	_, err = s.Store.CloneRun(s.ctx, r.ID, "elapsed")
	s.code(err, "invalid_state_transition")
	// Expiry runs in the regular rescue loop even on a consumer-free host.
	expireAt := s.now().Add(120 * time.Millisecond)
	waiting := s.enqueue(jl.EnqueueRequest{ExpiresAt: &expireAt}).Job
	s.at(expireAt)
	app := jl.New(jl.WithBackend(s.Store), jl.WithRuntime(jl.RuntimeOptions{SchedulerOnly: true, RescueInterval: 20 * time.Millisecond}))
	ctx, cancel := context.WithTimeout(s.ctx, 4*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- app.Start(ctx) }()
	for s.job(waiting.ID).Status != jl.JobStatusCancelled && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	s.want(ctx.Err() == nil, "handler-free reconciler missed expired Job")
	cancel()
	s.check(<-done)
}

func runningExpiry(s *scenario) {
	expireAt := s.now().Add(350 * time.Millisecond)
	for i := 3; i >= 0; i-- {
		req := jl.EnqueueRequest{Priority: jl.Priority(i), ExpiresAt: &expireAt}
		if i == 1 {
			req.ExecutionTimeout = durPtr(300 * time.Millisecond)
		}
		s.enqueue(req)
	}
	rows := s.reserve("default", 3, time.Minute)
	s.want(len(rows) == 3, "missing timed claims")
	finish, retry, lost := rows[0], rows[1], rows[2]
	s.at(expireAt)
	if lost.Attempt.ExecutionDeadline.After(expireAt) {
		s.at(*lost.Attempt.ExecutionDeadline)
	}
	s.claim("a", 1)
	s.check(s.Peer.Heartbeat(s.ctx, finish.Job.ID, finish.Attempt.ID, 1, time.Minute, "finishing"))
	next := s.now().Add(time.Second)
	failed := s.fail(retry, &next)
	s.rescue(1)
	s.complete(finish)
	n, err := s.controls().ExpireJobs(s.ctx, 16)
	s.check(err)
	s.want(n == 1 && failed.Status == jl.JobStatusCancelled && failed.LastErrorCode == "job_expired" && failed.Attempts == 1, "elapsed retry was requeued")
	s.statuses(retry.Job.ID, jl.AttemptStatusFailed)
	lostJob := s.job(lost.Job.ID)
	history := s.attempts(lost.Job.ID)
	s.want(lostJob.Status == jl.JobStatusCancelled && lostJob.LastErrorCode == "job_expired" && len(history) == 1 &&
		history[0].Status == jl.AttemptStatusLost && history[0].ErrorCode == "execution_timeout", "expiry overwrote the losing Attempt")
	until := s.now().Add(300 * time.Millisecond)
	input := jl.SubmitRunItem{ItemKey: "m", ExecutionTimeout: durPtr(time.Second), ExpiresAt: &until}
	r := s.run(jl.SubmitRunRequest{Items: []jl.SubmitRunItem{input}, MaxAttempts: 1})
	member := s.items(r.ID)["m"]
	c := s.claim("a", 1, member.ID)[0]
	s.fail(c, nil)
	for _, copy := range []func(context.Context, string, string) (jl.Run, error){s.Store.CloneRun, s.Store.RerunFailed} {
		child, err := copy(s.ctx, r.ID, "copy")
		s.check(err)
		j := s.items(child.ID)["m"]
		s.want(j.ExpiresAt != nil && j.ExpiresAt.Equal(until) && j.ExecutionTimeout != nil && *j.ExecutionTimeout == time.Second, "child refreshed or lost bounds")
	}
	s.at(until)
	_, err = s.Store.RetryDeadJob(s.ctx, member.ID)
	s.code(err, "invalid_state_transition")
	_, err = s.Peer.RerunFailed(s.ctx, r.ID, "expired")
	s.code(err, "invalid_state_transition")
}

func keyCancel(s *scenario) {
	ops := s.controls()
	j := s.enqueue(jl.EnqueueRequest{DedupKey: "shared"}).Job
	read := func() *jl.Job { v, err := ops.GetJobByDedupKey(s.ctx, "default", "shared"); s.check(err); return v }
	old := read()
	s.want(old != nil && old.ID == j.ID && old.FencingToken == 0, "missing active key")
	c := s.claim("a", 1, j.ID)[0]
	cancel := func(j jl.Job) error {
		_, err := ops.CancelByDedupKey(s.ctx, "default", "shared", j.ID, j.FencingToken)
		return err
	}
	s.code(cancel(*old), "invalid_state_transition")
	s.complete(c)
	s.want(read() == nil, "terminal owner remained active")
	s.code(cancel(c.Job), "not_found")
	fresh := s.enqueue(jl.EnqueueRequest{DedupKey: "shared"}).Job
	s.code(cancel(*old), "invalid_state_transition")
	s.want(read().ID == fresh.ID && s.job(fresh.ID).Status == jl.JobStatusPending, "stale proof cancelled replacement")
	s.check(cancel(fresh))
	s.want(read() == nil && s.job(fresh.ID).Attempts == 0 && s.job(fresh.ID).Status == jl.JobStatusCancelled, "fresh binding not cancelled")
	active := s.enqueue(jl.EnqueueRequest{DedupKey: "shared"}).Job
	owner := s.claim("a", 1, active.ID)[0]
	var heartbeat, revoked error
	race(func() {
		heartbeat = s.Store.Heartbeat(s.ctx, active.ID, owner.Attempt.ID, owner.Job.FencingToken, time.Minute, "active")
	},
		func() { revoked = cancel(owner.Job) })
	s.check(revoked)
	if heartbeat != nil {
		s.code(heartbeat, "fencing_mismatch")
	}
	s.statuses(active.ID, jl.AttemptStatusLost)
	replacement := s.enqueue(jl.EnqueueRequest{DedupKey: "shared"}).Job
	s.code(cancel(owner.Job), "invalid_state_transition")
	s.want(read().ID == replacement.ID && s.job(replacement.ID).Attempts == 0, "late cancellation crossed owners")
}
