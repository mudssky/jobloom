package conformance

import (
	"encoding/json"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func pause(s *scenario) {
	r, x, y := s.pair()
	a := s.claim("a", 1, x.ID)[0]
	_, err := s.Store.PauseRun(s.ctx, r.ID)
	s.check(err)
	s.complete(a)
	s.claim("b", 1)
	_, err = s.Store.ResumeRun(s.ctx, r.ID)
	s.check(err)
	b := s.claim("b", 1, y.ID)[0]
	if s.AdvanceTo != nil {
		s.at(b.Attempt.StartedAt.Add(6 * time.Millisecond))
	}
	s.complete(b)
	r = s.state(r.ID)
	s.want(r.Status == jl.RunStatusCompleted && r.ControlStatus == jl.RunControlActive && r.CompletedItems == 2 &&
		r.RunningItems == 0 && r.TotalItems == 2 && r.FinishedAt != nil, "pause/resume lifecycle")
	if s.AdvanceTo != nil {
		s.want(r.FinishedAt.Equal(s.now()), "run completion instant")
	}
}

func children(s *scenario) {
	r := s.run(jl.SubmitRunRequest{Metadata: json.RawMessage(`{"batch":"april"}`), Items: []jl.SubmitRunItem{
		{ItemKey: "x", Priority: 10, Payload: json.RawMessage(`{"n":1}`)}, {ItemKey: "y", Payload: json.RawMessage(`{"n":2}`)},
	}})
	_, err := s.Store.RerunFailed(s.ctx, r.ID, "empty")
	s.code(err, "invalid_argument")
	items := s.items(r.ID)
	first := s.claim("a", 1, items["x"].ID)[0]
	s.complete(first)
	s.at(first.Attempt.StartedAt.Add(time.Millisecond))
	second := s.claim("a", 1, items["y"].ID)[0]
	dead := s.fail(second, nil)
	subset, err := s.Store.RerunFailed(s.ctx, r.ID, "failed")
	s.check(err)
	all, err := s.Store.CloneRun(s.ctx, r.ID, "clone")
	s.check(err)
	s.totals(5, 3)
	r = s.state(r.ID)
	s.want(r.Status == jl.RunStatusPartialFailed && r.FailedItems == 1 && r.CompletedItems == 1, "partial result")
	s.want(r.StartedAt != nil && r.StartedAt.Equal(first.Attempt.StartedAt) && r.FinishedAt != nil &&
		r.FinishedAt.Equal(dead.UpdatedAt) && r.RunningItems == 0, "partial result timestamps or slot")
	s.want(subset.RerunKind == "failed" && subset.TotalItems == 1 && all.RerunKind == "clone" && all.TotalItems == 2, "child counts")
	seen := map[string]bool{items["x"].ID: true, items["y"].ID: true}
	for _, child := range []jl.Run{subset, all} {
		var meta struct{ Batch string }
		s.check(json.Unmarshal(child.Metadata, &meta))
		s.want(meta.Batch == "april" && child.ParentRunID == r.ID && child.Status == jl.RunStatusPending, "child fields")
		rows := s.items(child.ID)
		s.want(int64(len(rows)) == child.TotalItems && rows["y"].ID != "", "child membership")
		for key, j := range rows {
			var p struct{ N int }
			s.check(json.Unmarshal(j.Payload, &p))
			s.want(!seen[j.ID] && p.N == map[string]int{"x": 1, "y": 2}[key] && j.Priority == items[key].Priority &&
				j.FencingToken == 0 && j.Status == jl.JobStatusPending && j.Attempts == 0, "inherited execution or lost input")
			seen[j.ID] = true
		}
	}

	// Keep child jobs out of the claim while replaying the original dead member.
	for _, child := range []jl.Run{subset, all} {
		_, err := s.Store.PauseRun(s.ctx, child.ID)
		s.check(err)
	}
	s.at(r.FinishedAt.Add(time.Millisecond))
	pending, err := s.Store.RetryDeadJob(s.ctx, dead.ID)
	s.check(err)
	reopened := s.state(r.ID)
	s.want(reopened.Status == jl.RunStatusRunning && reopened.RunningItems == 0 && reopened.CompletedItems == 1 &&
		reopened.FailedItems == 0 && reopened.StartedAt != nil && reopened.StartedAt.Equal(*r.StartedAt) &&
		reopened.FinishedAt == nil && reopened.UpdatedAt.Equal(pending.UpdatedAt), "partial result not reopened")
	retry := s.claim("a", 1, dead.ID)[0]
	_, err = s.Store.Complete(s.ctx, dead.ID, second.Attempt.ID, second.Job.FencingToken, nil)
	s.code(err, "fencing_mismatch")
	s.want(s.state(r.ID).RunningItems == 1, "stale completion released the retry slot")
	done := s.complete(retry)
	final := s.state(r.ID)
	s.want(final.Status == jl.RunStatusCompleted && final.RunningItems == 0 && final.CompletedItems == 2 &&
		final.FailedItems == 0 && final.CancelledItems == 0 && final.StartedAt != nil && final.StartedAt.Equal(*r.StartedAt) &&
		final.FinishedAt != nil && final.FinishedAt.After(*r.FinishedAt) && final.FinishedAt.Equal(done.UpdatedAt), "replayed result")
}

func cancel(s *scenario) {
	r := s.run(jl.SubmitRunRequest{Items: []jl.SubmitRunItem{
		{ItemKey: "dead", Priority: 4}, {ItemKey: "delayed", Priority: 3}, {ItemKey: "live", Priority: 2}, {ItemKey: "waiting"},
	}})
	items := s.items(r.ID)
	dead := items["dead"].ID
	s.fail(s.claim("a", 1, dead)[0], nil)
	next := s.now().Add(300 * time.Millisecond)
	s.fail(s.claim("a", 1, items["delayed"].ID)[0], &next)
	c := s.claim("a", 1, items["live"].ID)[0]
	_, err := s.Store.CancelRun(s.ctx, r.ID)
	s.check(err)
	_, err = s.Store.Complete(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil)
	s.code(err, "fencing_mismatch")
	_, err = s.Store.RetryDeadJob(s.ctx, dead)
	s.code(err, "invalid_state_transition")
	r = s.state(r.ID)
	s.want(r.Status == jl.RunStatusCancelled && r.ControlStatus == jl.RunControlCancelled && r.FailedItems == 1 &&
		r.RunningItems == 0 && r.CancelledItems == 3, "cancel counters")
	for key, j := range s.items(r.ID) {
		if key == "dead" {
			s.want(j.Status == jl.JobStatusDead, "cancel rewrote dead job")
		} else {
			s.want(j.Status == jl.JobStatusCancelled, "member not cancelled")
		}
	}
	s.statuses(c.Job.ID, jl.AttemptStatusLost)
}

func capacity(s *scenario) {
	r, x, y := s.pair()
	var a, b []jl.ClaimedJob
	var ea, eb error
	race(func() { a, ea = s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "a", Limit: 10}) },
		func() { b, eb = s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "b", Limit: 10}) })
	s.check(ea)
	s.check(eb)
	s.want(len(a)+len(b) == 1, "overbooked run")
	s.claim("b", 10)
	r = s.state(r.ID)
	s.want(r.RunningItems == 1 && r.TotalItems == 2 && s.job(x.ID).Status == jl.JobStatusRunning &&
		s.job(y.ID).Status == jl.JobStatusPending && s.job(y.ID).Attempts == 0, "run slot or order")
	s.statuses(x.ID, jl.AttemptStatusRunning)
	s.statuses(y.ID)
}

func cancelRace(s *scenario) {
	r, x, y := s.pair()
	c := s.claim("a", 1, x.ID)[0]
	var ec, ed error
	race(func() { _, ec = s.Store.Complete(s.ctx, x.ID, c.Attempt.ID, c.Job.FencingToken, nil) },
		func() { _, ed = s.Peer.CancelRun(s.ctx, r.ID) })
	s.check(ed)
	r = s.state(r.ID)
	s.want(r.Status == jl.RunStatusCancelled && r.ControlStatus == jl.RunControlCancelled && r.TotalItems == 2 &&
		r.RunningItems == 0 && s.job(y.ID).Status == jl.JobStatusCancelled, "cancel race")
	if ec == nil {
		s.want(s.job(x.ID).Status == jl.JobStatusCompleted && r.CompletedItems == 1 && r.CancelledItems == 1, "completion winner")
		s.statuses(x.ID, jl.AttemptStatusCompleted)
	} else {
		s.code(ec, "fencing_mismatch")
		s.want(s.job(x.ID).Status == jl.JobStatusCancelled && r.CompletedItems == 0 && r.CancelledItems == 2, "cancellation winner")
		s.statuses(x.ID, jl.AttemptStatusLost)
	}
}

func activeKeys(s *scenario) {
	r := s.run(jl.SubmitRunRequest{Items: []jl.SubmitRunItem{{ItemKey: "j", DedupKey: "k"}}})
	for _, pair := range [][2]string{{"z", "z"}, {"p", "k"}} {
		_, err := s.Store.SubmitRun(s.ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{DedupKey: pair[0]}, {DedupKey: pair[1]}}})
		s.code(err, "already_exists")
	}
	_, err := s.Store.CloneRun(s.ctx, r.ID, "")
	s.code(err, "already_exists")
	j := s.items(r.ID)["j"]
	s.fail(s.claim("a", 1, j.ID)[0], nil)
	fresh := s.enqueue(jl.EnqueueRequest{DedupKey: "k"}).Job
	_, err = s.Store.RetryDeadJob(s.ctx, j.ID)
	s.code(err, "already_exists")
	_, err = s.Store.RerunFailed(s.ctx, r.ID, "")
	s.code(err, "already_exists")
	s.totals(2, 1)
	r = s.state(r.ID)
	s.want(r.Status == jl.RunStatusFailed && r.FailedItems == 1 && s.job(j.ID).Status == jl.JobStatusDead &&
		fresh.RunID == "" && s.job(fresh.ID).Status == jl.JobStatusPending, "batch conflict leaked a partial write")
}
