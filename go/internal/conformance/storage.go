package conformance

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// RunStorageChecks probes optional capabilities used by the built-in backends.
// These are additional invariants, not replacements for the scenario vectors.
func RunStorageChecks(t *testing.T, factory Factory) {
	for _, tc := range []struct {
		name string
		run  func(*scenario)
	}{
		{"atomic-receipts", receipts}, {"reader-cursor", pagination}, {"leader-proof", generations},
		{"cache-isolation", cacheLifetime}, {"schedule-change", definitionChange}, {"defensive-transitions", defensive},
		{"retention-classes", retentionClasses}, {"retention-group-history", retentionGroup},
		{"retention-limits", retentionLimits}, {"cleanup-retry-race", retentionRace},
		{"fair-chunks", fairChunks},
		{"worker-contention", workerContention},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := factory(t)
			if f.Peer == nil {
				f.Peer = f.Store
			}
			tc.run(&scenario{t, f, t.Context()})
		})
	}
}

func receipts(s *scenario) {
	req := jl.EnqueueRequest{JobType: "fetch", DedupKey: "k", SubmissionID: "admit-once"}
	var a, b jl.EnqueueOutcome
	var ae, be error
	race(func() { a, ae = s.Store.Enqueue(s.ctx, req) }, func() { b, be = s.Peer.Enqueue(s.ctx, req) })
	s.check(ae)
	s.check(be)
	s.want(a.Job.ID == b.Job.ID && a.Deduplicated != b.Deduplicated, "receipt race created multiple jobs")
	req.SubmissionID = "admit-another"
	_, err := s.Store.Enqueue(s.ctx, req)
	s.code(err, "already_exists")
	s.complete(s.claim("a", 1, a.Job.ID)[0])
	s.want(s.enqueue(req).Job.ID != a.Job.ID, "terminal dedup key not reusable")
	req.SubmissionID = "admit-once"
	same := s.enqueue(req)
	s.want(same.Deduplicated && same.Job.ID == a.Job.ID && same.Job.Status == jl.JobStatusCompleted, "receipt lost after completion")
	batch := s.Store.(jl.BatchEnqueuer)
	_, err = batch.EnqueueBatch(s.ctx, []jl.EnqueueRequest{{JobType: "first"}, req})
	s.code(err, "already_exists")
	s.totals(2, 0)
	out, err := batch.EnqueueBatch(s.ctx, []jl.EnqueueRequest{
		{JobType: "first", ItemKey: "一", Payload: json.RawMessage("null")},
		{JobType: "second", TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
	})
	s.check(err)
	s.want(len(out) == 2 && out[0].ItemKey == "一" && out[1].JobType == "second", "batch order")
	s.want(string(s.job(out[0].ID).Payload) == "null" && s.job(out[1].ID).TraceParent == out[1].TraceParent && out[1].TraceParent != "", "lost nullable payload or trace")
	s.totals(4, 0)
}

func pagination(s *scenario) {
	for i := 0; i < 7; i++ {
		s.enqueue(jl.EnqueueRequest{JobType: "fetch", Queue: "pages"})
		s.enqueue(jl.EnqueueRequest{JobType: "different", Queue: "pages"})
	}
	filter := jl.JobFilter{JobType: "fetch", Queue: "pages", Status: jl.JobStatusPending, Page: jl.Page{Limit: 3}}
	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		rows, err := s.Store.ListJobs(s.ctx, filter)
		s.check(err)
		s.want(len(rows) == min(3, 7-len(seen)), "pagination applied before filters")
		for _, j := range rows {
			s.want(!seen[j.ID] && j.JobType == "fetch" && filter.Includes(j.CreatedAt, j.ID), "reader cursor is not strictly descending")
			seen[j.ID] = true
			filter.Before = &jl.PageCursor{Time: j.CreatedAt, ID: j.ID}
		}
	}
	s.want(len(seen) == 7, "cursor dropped entries")
	_, err := s.Store.ListAttempts(s.ctx, "not-present", jl.Page{})
	s.code(err, "not_found")
	_, err = s.Store.ListScheduleRuns(s.ctx, "not-present", jl.Page{})
	s.code(err, "not_found")
}

func generations(s *scenario) {
	a, b := s.Store.(jl.LeaderLock), s.Peer.(jl.LeaderLock)
	old, err := a.TryAcquire(s.ctx, "scheduler", "holder", time.Minute)
	s.check(err)
	s.want(old != nil, "first acquisition")
	other, err := b.TryAcquire(s.ctx, "scheduler", "holder", time.Second)
	s.check(err)
	s.want(other == nil, "same name silently extended the old acquisition")
	ok, err := a.Release(s.ctx, *old)
	s.check(err)
	s.want(ok, "guard not released")
	next, err := b.TryAcquire(s.ctx, "scheduler", "holder", time.Minute)
	s.check(err)
	s.want(next != nil && next.Generation > old.Generation, "generation reset on release")
	stale, err := a.Renew(s.ctx, *old, time.Minute)
	s.want(stale == nil && (err == nil || jl.IsCode(err, "fencing_mismatch")), "stale renewal")
	ok, err = a.Release(s.ctx, *old)
	s.want(!ok && (err == nil || jl.IsCode(err, "fencing_mismatch")), "stale release")
	fresh, err := b.Renew(s.ctx, *next, time.Minute)
	s.check(err)
	s.want(fresh != nil && fresh.Generation == next.Generation, "stale release killed current guard")
	due := s.now()
	def := jl.Every("guarded", time.Minute)
	def.Mode = jl.ScheduleModeLeader
	state, err := s.Store.UpsertSchedule(s.ctx, def, &due)
	s.check(err)
	tick := due.Add(time.Minute)
	claim := jl.ScheduleClaim{ScheduleID: def.ID, TriggerSource: jl.TriggerSchedule, InstanceID: "holder", ExpectedRevision: state.Revision, ScheduledFor: &due, NextRunAt: &tick, Leader: old}
	_, err = s.Store.ClaimScheduleRun(s.ctx, claim)
	s.code(err, "fencing_mismatch")
	claim.Leader = fresh
	exec, err := s.Peer.ClaimScheduleRun(s.ctx, claim)
	s.check(err)
	s.want(exec.ScheduledFor.Equal(due) && len(s.history(def.ID)) == 1, "old acquisition consumed the occurrence")
	ok, err = b.Release(s.ctx, *fresh)
	s.check(err)
	s.want(ok, "live guard release")
}

func cacheLifetime(s *scenario) {
	a, b := s.Store.(jl.CacheStore), s.Peer.(jl.CacheStore)
	expires := s.now().Add(250 * time.Millisecond)
	s.check(a.CacheSet(s.ctx, "v1:test", json.RawMessage("null"), &expires))
	value, err := b.CacheGet(s.ctx, "v1:test")
	s.check(err)
	s.want(string(value) == "null", "JSON null must not be a cache miss")
	s.at(expires)
	value, err = b.CacheGet(s.ctx, "v1:test")
	s.check(err)
	s.want(value == nil, "expired entry returned")
}

func defensive(s *scenario) {
	ctx, cancel := context.WithCancel(s.ctx)
	cancel()
	_, err := s.Store.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	s.want(err != nil, "cancelled context accepted")
	s.totals(0, 0)
	j := s.enqueue(jl.EnqueueRequest{}).Job
	items, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "a", AcceptedJobTypes: []string{}})
	s.check(err)
	s.want(len(items) == 0, "explicit empty filter claimed everything")
	c := s.claim("a", 1, j.ID)[0]
	_, err = s.Store.Complete(s.ctx, j.ID, c.Attempt.ID, 2, nil)
	s.code(err, "fencing_mismatch")
	_, err = s.Store.FailOrRetry(s.ctx, j.ID, "wrong", 1, "failure", "failure", nil)
	s.code(err, "fencing_mismatch")
	s.code(s.Store.Heartbeat(s.ctx, j.ID, "wrong", 1, time.Second, "no"), "fencing_mismatch")
	s.want(s.job(j.ID).Phase == "", "wrong heartbeat changed phase")
	s.complete(c)
}

// A definition replacement must not orphan executions admitted under
// allow_concurrent or silently unpause the automatic cursor.
func definitionChange(s *scenario) {
	due := s.now()
	def := jl.Every("interval", time.Minute)
	def.AllowConcurrent = true
	initial, err := s.Store.UpsertSchedule(s.ctx, def, &due)
	s.check(err)
	_, err = s.Store.PauseSchedule(s.ctx, def.ID)
	s.check(err)
	manual := jl.ScheduleClaim{ScheduleID: def.ID, TriggerSource: jl.TriggerManual, InstanceID: "a"}
	first, err := s.Store.ClaimScheduleRun(s.ctx, manual)
	s.check(err)
	def.AllowConcurrent = false
	def.IntervalSeconds = 120
	next := due.Add(2 * time.Minute)
	current, err := s.Peer.UpsertSchedule(s.ctx, def, &next)
	s.check(err)
	s.want(current.Revision == initial.Revision+1 && current.Paused && current.NextRunAt.Equal(next), "definition reset control or revision")
	_, err = s.Peer.ClaimScheduleRun(s.ctx, manual)
	s.code(err, "schedule_already_running")
	s.check(s.Store.HeartbeatScheduleRun(s.ctx, first.Owner(), jl.DefaultLease))
	_, err = s.Store.FinishScheduleRun(s.ctx, first.Owner(), jl.ScheduleRunCompleted, "ok", "")
	s.check(err)
	second, err := s.Peer.ClaimScheduleRun(s.ctx, manual)
	s.check(err)
	_, err = s.Store.FinishScheduleRun(s.ctx, first.Owner(), jl.ScheduleRunFailed, "", "late")
	s.code(err, "fencing_mismatch")
	state := s.scheduleState(def.ID)
	s.want(state.RunningRunID == second.ID && state.ConsecutiveFailures == 0 && state.NextRunAt.Equal(next), "late finish changed cursor or ownership")
}
