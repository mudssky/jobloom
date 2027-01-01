package conformance

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
)

func (s *scenario) governance() jl.GovernanceStore { return s.Store.(jl.GovernanceStore) }
func (s *scenario) controls() jl.GovernanceStore   { return s.Peer.(jl.GovernanceStore) }
func (s *scenario) limits() jl.ResourceLimitStore  { return s.Peer.(jl.ResourceLimitStore) }

func (s *scenario) reserve(queue string, limit int, lease time.Duration) []jl.ClaimedJob {
	s.Helper()
	rows, err := s.Store.Claim(s.ctx, jl.ClaimRequest{Queue: queue, WorkerID: "a", Limit: limit, LeaseDuration: lease})
	s.check(err)
	return rows
}

func pauseIntersection(s *scenario) {
	ops := s.controls()
	_, err := ops.PauseQueue(s.ctx, "bulk")
	s.check(err)
	_, err = ops.PauseJobType(s.ctx, "bulk", "fetch")
	s.check(err)
	filter := jl.QueuePauseFilter{Queue: "bulk"}
	initial, err := s.governance().ListQueuePauses(s.ctx, filter)
	s.check(err)
	s.want(len(initial) == 2, "empty queue pauses missing")
	_, err = ops.PauseQueue(s.ctx, "bulk")
	s.check(err)
	again, err := s.governance().ListQueuePauses(s.ctx, filter)
	s.check(err)
	s.want(len(again) == 2 && initial[0] == again[0] && initial[1] == again[1], "repeated pause changed identity")
	j := s.enqueue(jl.EnqueueRequest{Queue: "bulk"}).Job
	k := s.enqueue(jl.EnqueueRequest{Queue: "bulk", JobType: "index"}).Job
	other := s.enqueue(jl.EnqueueRequest{Queue: "live"}).Job
	r := s.run(jl.SubmitRunRequest{Queue: "bulk", Items: []jl.SubmitRunItem{{ItemKey: "m"}}})
	_, err = s.Peer.PauseRun(s.ctx, r.ID)
	s.check(err)
	s.want(len(s.reserve("bulk", 3, time.Minute)) == 0, "queue pause bypassed")
	active := s.reserve("live", 1, time.Minute)
	s.want(len(active) == 1 && active[0].Job.ID == other.ID, "type pause leaked across queues")
	s.complete(active[0])
	for range 2 {
		state, err := ops.ResumeQueue(s.ctx, "bulk")
		s.check(err)
		s.want(!state.Paused, "queue not resumed")
	}
	rows := s.reserve("bulk", 3, time.Minute)
	s.want(len(rows) == 1 && rows[0].Job.ID == k.ID, "type restriction removed with queue")
	_, err = ops.ResumeJobType(s.ctx, "bulk", "fetch")
	s.check(err)
	rows = s.reserve("bulk", 2, time.Minute)
	s.want(len(rows) == 1 && rows[0].Job.ID == j.ID, "paused Run bypassed or queue failed to reopen")
	_, err = ops.PauseQueue(s.ctx, "bulk")
	s.check(err)
	_, err = ops.PauseJobType(s.ctx, "bulk", "fetch")
	s.check(err)
	_, err = ops.ResumeJobType(s.ctx, "bulk", "fetch")
	s.check(err)
	recreated, err := s.governance().ListQueuePauses(s.ctx, filter)
	s.check(err)
	s.want(len(recreated) == 1 && recreated[0].ID != initial[0].ID && recreated[0].ID != initial[1].ID, "resume reused old pause identity")
	extra := s.enqueue(jl.EnqueueRequest{Queue: "bulk"}).Job
	s.want(len(s.reserve("bulk", 1, time.Minute)) == 0 && s.job(extra.ID).Attempts == 0, "clearing the type bypassed the queue")
	c := rows[0]
	s.check(s.Store.Heartbeat(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, time.Minute, "working"))
	s.complete(c)
	_, err = ops.ResumeQueue(s.ctx, "bulk")
	s.check(err)
	after, err := ops.ListQueuePauses(s.ctx, filter)
	s.check(err)
	member := s.items(r.ID)["m"]
	s.want(len(after) == 0 && s.state(r.ID).ControlStatus == jl.RunControlPaused && member.Status == jl.JobStatusPending && member.Attempts == 0, "independent control state changed")
	for _, bad := range []string{"", " ", "bad\n"} {
		_, err = ops.PauseQueue(s.ctx, bad)
		s.code(err, "invalid_argument")
		_, err = ops.ResumeJobType(s.ctx, "bulk", bad)
		s.code(err, "invalid_argument")
	}
}

func pauseClaimRace(s *scenario) {
	// Both serial orders, then an unscheduled race on untouched scopes.
	for i := range 5 {
		queue := fmt.Sprintf("race%d", i)
		high := s.enqueue(jl.EnqueueRequest{Queue: queue, Priority: 10}).Job
		low := s.enqueue(jl.EnqueueRequest{Queue: queue}).Job
		var rows []jl.ClaimedJob
		var claimErr, pauseErr error
		claim := func() {
			rows, claimErr = s.Store.Claim(s.ctx, jl.ClaimRequest{Queue: queue, WorkerID: "a", LeaseDuration: time.Minute})
		}
		pause := func() { _, pauseErr = s.controls().PauseQueue(s.ctx, queue) }
		switch i {
		case 0:
			pause()
			claim()
		case 1:
			claim()
			pause()
		default:
			race(claim, pause)
		}
		s.check(claimErr)
		s.check(pauseErr)
		s.want(len(rows) <= 1 && (i != 0 || len(rows) == 0) && (i != 1 || len(rows) == 1), "invalid pause/claim serialization")
		h := s.job(high.ID)
		if len(rows) > 0 {
			s.want(rows[0].Job.ID == h.ID && h.LockedBy == "a" && h.Attempts == 1 && h.Status == jl.JobStatusRunning, "wrong first owner")
		} else {
			s.want(h.Attempts == 0 && h.Status == jl.JobStatusPending, "pause spent a retry")
		}
		s.want(len(s.reserve(queue, 1, time.Minute)) == 0 && s.job(low.ID).Attempts == 0, "post-acknowledgement start")
	}
}

type windowSpec struct {
	Shapes          []string `json:"shapes"`
	Budget          int      `json:"candidate_budget"`
	Limit           int      `json:"limit"`
	Blocked, Winner struct {
		Key      string      `json:"concurrency_key"`
		Priority jl.Priority `json:"priority"`
	}
	Windows []windowSize `json:"windows"`
}

type windowSize struct {
	N   int `json:"blocked_count"`
	Max int `json:"max_calls"`
}

func claimWindows(t *testing.T, factory Factory) {
	_, source, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(source), "../../../spec/v1/conformance/claim-windows.json"))
	if err != nil {
		t.Fatal("cannot read shared claim windows")
	}
	var spec windowSpec
	if json.Unmarshal(raw, &spec) != nil || len(spec.Shapes) != 2 || len(spec.Windows) < 4 || spec.Budget != 256 || spec.Limit != 1 || spec.Winner.Key == "" || spec.Blocked.Key == "" {
		t.Fatal("invalid shared claim fixture")
	}
	for _, shape := range spec.Shapes {
		for _, gate := range []string{"capacity", "cooldown", "reopen"} {
			for _, window := range append(spec.Windows, windowSize{N: 513, Max: 9}) {
				if gate == "reopen" && window.N != 513 {
					continue
				}
				t.Run(fmt.Sprintf("%s-%s-%d", shape, gate, window.N), func(t *testing.T) {
					f := factory(t)
					if f.Peer == nil {
						f.Peer = f.Store
					}
					s := &scenario{t, f, t.Context()}
					s.blockedPrefix(spec, shape, gate, window)
				})
			}
		}
	}
}

func (s *scenario) measuredClaim(req jl.ClaimRequest) []jl.ClaimedJob {
	s.Helper()
	var counts claimstats.Counts
	var finish func() claimstats.Counts
	if s.ObserveClaim != nil {
		finish = s.ObserveClaim()
	}
	rows, err := s.Store.Claim(claimstats.Measure(s.ctx, &counts), req)
	s.check(err)
	if finish != nil {
		counts = finish()
	}
	s.Logf("inspected=%d index_lookups=%d promoted=%d selected=%d", counts.Candidates, counts.Lookups, counts.Promoted, len(rows))
	s.want(counts.Candidates > 0 && counts.Candidates <= min(4096, max(256, req.Limit*16)) && counts.Promoted == 0, "claim work exceeded inspection budget or was not measured")
	return rows
}

func (s *scenario) blockedPrefix(spec windowSpec, shape, gate string, w windowSize) {
	_, err := s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: spec.Blocked.Key, MaxConcurrency: intPtr(1)})
	s.check(err)
	var holder jl.ClaimedJob
	if gate != "cooldown" {
		s.enqueue(jl.EnqueueRequest{Queue: "other", ConcurrencyKey: spec.Blocked.Key})
		owner := s.reserve("other", 1, time.Minute)
		s.want(len(owner) == 1, "missing other-queue holder")
		holder = owner[0]
	}
	items := make([]jl.SubmitRunItem, w.N+1)
	for i := range w.N {
		items[i] = jl.SubmitRunItem{ConcurrencyKey: spec.Blocked.Key, Priority: spec.Blocked.Priority}
	}
	items[w.N] = jl.SubmitRunItem{ItemKey: "winner", ConcurrencyKey: spec.Winner.Key, Priority: spec.Winner.Priority}
	// The extra fixture exceeds both a page and the alternate-key seek
	// budget. A low-priority key discovered earlier must never win.
	if w.N == 513 && gate != "cooldown" {
		for i := range 30 {
			items = append(items, jl.SubmitRunItem{ConcurrencyKey: fmt.Sprintf("0%02d", i), Priority: spec.Winner.Priority - 1})
		}
	}
	switch shape {
	case "standalone":
		inputs := make([]jl.EnqueueRequest, len(items))
		for i, item := range items {
			inputs[i] = item.Request(jl.SubmitRunRequest{TaskType: "fetch"})
		}
		_, err = s.Store.(jl.BatchEnqueuer).EnqueueBatch(s.ctx, inputs)
		s.check(err)
	case "run":
		s.run(jl.SubmitRunRequest{TaskType: "fetch", RunConcurrency: 1, Items: items})
	default:
		s.Fatal("unexpected window shape")
	}
	var until time.Time
	if gate == "cooldown" {
		until, err = s.controls().CooldownResource(s.ctx, spec.Blocked.Key, 500*time.Millisecond)
		s.check(err)
	}
	req := jl.ClaimRequest{WorkerID: "reader", Limit: spec.Limit, LeaseDuration: time.Minute, AcceptedJobTypes: []string{"fetch"}}
	var winner []jl.ClaimedJob
	for i := 0; i < w.Max; i++ {
		winner = s.measuredClaim(req)
		if len(winner) > 0 || gate == "reopen" {
			break
		}
	}
	if gate != "reopen" || len(winner) > 0 {
		s.want(len(winner) == 1 && winner[0].Job.ItemKey == "winner" && winner[0].Job.ConcurrencyKey == spec.Winner.Key, "stable key prefix starved eligible work")
		s.complete(winner[0])
		s.enqueue(jl.EnqueueRequest{Priority: spec.Winner.Priority, ConcurrencyKey: spec.Winner.Key})
	}
	// Count actual untouched waiting Jobs across all pages, including
	// the members hidden behind an active Run head.
	f := jl.JobFilter{Queue: "default", Status: jl.JobStatusPending, Page: jl.Page{Limit: 200}}
	untouched := 0
	for {
		rows, err := s.Peer.ListJobs(s.ctx, f)
		s.check(err)
		for _, j := range rows {
			if j.ConcurrencyKey == spec.Blocked.Key {
				s.want(j.Attempts == 0 && j.FencingToken == 0, "blocked claim spent a retry")
				untouched++
			}
		}
		if len(rows) < f.Limit {
			break
		}
		last := rows[len(rows)-1]
		f.Before = &jl.PageCursor{Time: last.CreatedAt, ID: last.ID}
	}
	s.want(untouched == w.N, "wrong number of blocked jobs")
	if gate == "cooldown" {
		s.at(until)
	} else {
		s.complete(holder)
	}
	next := s.measuredClaim(req)
	s.want(len(next) == 1 && next[0].Job.ConcurrencyKey == spec.Blocked.Key && next[0].Job.Priority == spec.Blocked.Priority, "reopened head lost priority")
}
