package conformance

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// RunTokenBoundary uses test-only injection on exclusively owned pending
// fixtures. No production API can request a token or bypass a claim.
func RunTokenBoundary(t *testing.T, store jl.Backend, seed func(string, int64)) {
	s := &scenario{t, Fixture{Store: store, Peer: store}, t.Context()}
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	seed(id, math.MaxInt64-1)
	claim := s.claim("a", 1, id)[0]
	s.want(claim.Attempt.FencingToken == math.MaxInt64, "claim lost precision at the ceiling")
	cancelled, err := store.CancelJob(s.ctx, id)
	s.check(err)
	s.want(cancelled.Status == jl.JobStatusCancelled && cancelled.FencingToken == math.MaxInt64 && cancelled.ActiveAttemptID == "", "single cancellation wrapped")
	s.staleWrites(claim)
	s.statuses(id, jl.AttemptStatusLost)

	r := s.run(jl.SubmitRunRequest{RunConcurrency: 2, Items: []jl.SubmitRunItem{{ItemKey: "a", Priority: 9}, {ItemKey: "b", Priority: 1}}})
	items := s.items(r.ID)
	x, y := items["a"].ID, items["b"].ID
	seed(x, math.MaxInt64-1)
	seed(y, math.MaxInt64)
	_, err = store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "a", Limit: 2})
	s.code(err, "invalid_state_transition")
	s.want(s.job(x).Attempts == 0 && s.state(r.ID).RunningItems == 0 && len(s.attempts(x)) == 0, "exhausted multi-claim partly committed")
	claim = s.claim("a", 1, x)[0]
	closed, err := store.CancelRun(s.ctx, r.ID)
	s.check(err)
	s.want(closed.Status == jl.RunStatusCancelled && closed.CancelledItems == 2 && closed.RunningItems == 0, "saturated run did not close")
	for _, id := range []string{x, y} {
		j := s.job(id)
		s.want(j.FencingToken == math.MaxInt64 && j.Status == jl.JobStatusCancelled && j.ActiveAttemptID == "", "run cancellation wrapped a token")
	}
	s.staleWrites(claim)
	s.statuses(x, jl.AttemptStatusLost)
}

func (s *scenario) clean(p jl.RetentionPolicy, want jl.CleanupReport) {
	s.Helper()
	got, err := s.Peer.(jl.RetentionStore).Cleanup(s.ctx, p)
	s.check(err)
	if got != want {
		s.Fatalf("got cleanup %+v, want %+v", got, want)
	}
}

func retentionClasses(s *scenario) {
	const ms = time.Millisecond
	receipt := jl.EnqueueRequest{JobType: "fetch", SubmissionID: "receipt", DedupKey: "shared"}
	first := s.enqueue(receipt).Job.ID
	s.complete(s.claim("a", 1, first)[0])
	dead := s.enqueue(jl.EnqueueRequest{}).Job.ID
	s.fail(s.claim("a", 1, dead)[0], nil)
	retry := s.enqueue(jl.EnqueueRequest{}).Job.ID
	future := s.now().Add(time.Minute)
	s.fail(s.claim("a", 1, retry)[0], &future)
	cancelled := s.enqueue(jl.EnqueueRequest{}).Job.ID
	_, err := s.Store.CancelJob(s.ctx, cancelled)
	s.check(err)
	key := jl.EnqueueRequest{DedupKey: "shared"}
	active := s.enqueue(key)
	s.at(s.now().Add(ms))
	s.clean(jl.RetentionPolicy{}, jl.CleanupReport{})
	s.clean(jl.RetentionPolicy{Receipts: ms}, jl.CleanupReport{})
	s.clean(jl.RetentionPolicy{Jobs: ms}, jl.CleanupReport{Jobs: 1})
	s.want(s.enqueue(receipt).Job.ID == first, "receipt was dropped with normal jobs")
	_, err = s.Store.GetJob(s.ctx, cancelled)
	s.code(err, "not_found")
	s.clean(jl.RetentionPolicy{Dead: ms}, jl.CleanupReport{Jobs: 1})
	_, err = s.Store.GetJob(s.ctx, dead)
	s.code(err, "not_found")
	s.clean(jl.RetentionPolicy{Jobs: ms, Receipts: ms}, jl.CleanupReport{Jobs: 1})
	_, err = s.Store.ListAttempts(s.ctx, first, jl.Page{})
	s.code(err, "not_found")
	s.want(s.enqueue(key).Job.ID == active.Job.ID, "cleanup removed a newer dedup owner")
	receipt.DedupKey = ""
	s.want(!s.enqueue(receipt).Deduplicated, "expired receipt is still reserved")
	s.want(s.job(retry).Status == jl.JobStatusRetryWait, "cleanup removed a delayed retry")
	s.totals(3, 0)
}

func retentionGroup(s *scenario) {
	const ms = time.Millisecond
	parent, x, y := s.pair()
	s.fail(s.claim("a", 1, x.ID)[0], nil)
	s.complete(s.claim("a", 1, y.ID)[0])
	child, err := s.Store.CloneRun(s.ctx, parent.ID, "copy")
	s.check(err)
	due := s.now().Add(time.Hour)
	s.schedule("sync", false, time.Hour, due)
	req := jl.ScheduleClaim{InstanceID: "owner", ScheduleID: "sync", TriggerSource: jl.TriggerManual}
	one, err := s.Store.ClaimScheduleRun(s.ctx, req)
	s.check(err)
	_, err = s.Store.FinishScheduleRun(s.ctx, one.Owner(), jl.ScheduleRunFailed, "", "failure")
	s.check(err)
	live, err := s.Store.ClaimScheduleRun(s.ctx, req)
	s.check(err)
	s.at(s.now().Add(2 * ms))
	s.clean(jl.RetentionPolicy{Jobs: ms}, jl.CleanupReport{})
	s.clean(jl.RetentionPolicy{Dead: ms}, jl.CleanupReport{})
	s.want(len(s.items(parent.ID)) == 2, "a mixed terminal Run was partially removed")
	s.clean(jl.RetentionPolicy{Jobs: ms, Dead: ms, ScheduleRuns: ms}, jl.CleanupReport{Jobs: 2, Runs: 1, ScheduleRuns: 1})
	_, err = s.Store.GetRun(s.ctx, parent.ID)
	s.code(err, "not_found")
	s.totals(2, 1)
	s.want(s.state(child.ID).ParentRunID == parent.ID, "deleting parent detached child lineage")
	rows := s.history("sync")
	st := s.scheduleState("sync")
	s.want(len(rows) == 1 && rows[0].ID == live.ID && st.ConsecutiveFailures == 1 && st.RunningRunID == live.ID && st.NextRunAt.Equal(due), "cleanup changed a live schedule or summary")
	_, err = s.Store.FinishScheduleRun(s.ctx, live.Owner(), jl.ScheduleRunCompleted, "", "")
	s.check(err)
}

func retentionLimits(s *scenario) {
	s.schedule("sync", false, time.Hour, s.now().Add(time.Hour))
	for range 2 {
		_, err := s.Store.CancelJob(s.ctx, s.enqueue(jl.EnqueueRequest{}).Job.ID)
		s.check(err)
		parent, _, _ := s.pair()
		_, err = s.Store.CancelRun(s.ctx, parent.ID)
		s.check(err)
		r, err := s.Store.ClaimScheduleRun(s.ctx, jl.ScheduleClaim{InstanceID: "owner", ScheduleID: "sync", TriggerSource: jl.TriggerManual})
		s.check(err)
		_, err = s.Store.FinishScheduleRun(s.ctx, r.Owner(), jl.ScheduleRunCompleted, "", "")
		s.check(err)
	}
	s.at(s.now().Add(time.Millisecond))
	p := jl.RetentionPolicy{Jobs: time.Millisecond, ScheduleRuns: time.Millisecond, Limit: 1}
	for range 2 {
		s.clean(p, jl.CleanupReport{Jobs: 3, Runs: 1, ScheduleRuns: 1})
	}
	s.clean(p, jl.CleanupReport{})
	s.totals(0, 0)
	stats, err := s.Store.QueueStats(s.ctx)
	s.check(err)
	s.want(len(stats) == 0 && len(s.history("sync")) == 0, "cleanup left queue counts or execution history")
}

func retentionRace(s *scenario) {
	parent, x, y := s.pair()
	s.fail(s.claim("a", 1, x.ID)[0], nil)
	s.fail(s.claim("a", 1, y.ID)[0], nil)
	s.at(s.now().Add(2 * time.Millisecond))
	var report jl.CleanupReport
	var retryErr, cleanupErr error
	race(func() { _, retryErr = s.Store.RetryDeadJob(s.ctx, x.ID) }, func() {
		report, cleanupErr = s.Peer.(jl.RetentionStore).Cleanup(s.ctx, jl.RetentionPolicy{Jobs: time.Millisecond, Dead: time.Millisecond})
	})
	s.check(cleanupErr)
	if retryErr == nil {
		s.want(report == (jl.CleanupReport{}) && s.job(x.ID).Status == jl.JobStatusPending && len(s.items(parent.ID)) == 2, "retry lost to partial cleanup")
	} else {
		s.code(retryErr, "not_found")
		s.want(report == (jl.CleanupReport{Jobs: 2, Runs: 1}), "cleanup did not retire the entire group")
		s.totals(0, 0)
	}
}

func fairChunks(s *scenario) {
	l := jl.New(jl.WithBackend(s.Store), jl.WithFairQueues("bulk", "fast"))
	var order []jl.Priority
	s.check(l.RegisterJob("f", func(_ context.Context, j *jl.Job) error {
		order = append(order, j.Priority)
		return nil
	}))
	inputs := []jl.EnqueueRequest{
		{Queue: "bulk", JobType: "f", Priority: 1}, {Queue: "fast", JobType: "f", Priority: 2}, {Queue: "bulk", JobType: "f", Priority: 3},
	}
	var sizes []int
	for rows, err := range l.EnqueueChunks(s.ctx, 2, func(yield func(jl.EnqueueRequest, error) bool) {
		for _, item := range inputs {
			if !yield(item, nil) {
				return
			}
		}
	}) {
		s.check(err)
		sizes = append(sizes, len(rows))
	}
	s.want(slices.Equal(sizes, []int{2, 1}), "unexpected admission chunks")
	n, err := l.RunOnce(s.ctx, "", 4)
	s.check(err)
	s.want(n == 3 && slices.Equal(order, []jl.Priority{3, 2, 1}), "queue rotation lost priority or skipped eligible work")
}
