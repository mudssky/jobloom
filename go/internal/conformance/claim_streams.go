package conformance

import (
	"fmt"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func (s *scenario) holdStream(key string) jl.ClaimedJob {
	s.Helper()
	_, err := s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: key, MaxConcurrency: intPtr(1)})
	s.check(err)
	s.enqueue(jl.EnqueueRequest{Queue: "holders", ConcurrencyKey: key})
	return s.oneClaim("holders")
}

func (s *scenario) seedStreams(shape string, items []jl.SubmitRunItem) {
	s.Helper()
	req := jl.SubmitRunRequest{TaskType: "fetch", Items: items, RunConcurrency: 1}
	switch shape {
	case "standalone":
		inputs := make([]jl.EnqueueRequest, len(items))
		for i, item := range items {
			inputs[i] = item.Request(req)
		}
		_, err := s.Store.(jl.BatchEnqueuer).EnqueueBatch(s.ctx, inputs)
		s.check(err)
	case "run":
		s.run(req)
	default:
		s.Fatal("unknown shared stream shape")
	}
}

func addLowerKeys(items []jl.SubmitRunItem, n int, priority jl.Priority) []jl.SubmitRunItem {
	for i := range n {
		// The winner is deliberately outside the first key-index page.
		items = append(items, jl.SubmitRunItem{ConcurrencyKey: fmt.Sprintf("0%02d", i), Priority: priority})
	}
	return items
}

func (s *scenario) untouchedStreams(want map[string]int) {
	s.Helper()
	filter := jl.JobFilter{Queue: "default", Page: jl.Page{Limit: 200}}
	for {
		rows, err := s.Peer.ListJobs(s.ctx, filter)
		s.check(err)
		for _, j := range rows {
			if _, ok := want[j.ConcurrencyKey]; ok {
				s.want(j.Status == jl.JobStatusPending && j.Attempts == 0 && j.FencingToken == 0, "closed stream consumed a lease")
				want[j.ConcurrencyKey]--
			}
		}
		if len(rows) < filter.Limit {
			break
		}
		last := rows[len(rows)-1]
		filter.Before = &jl.PageCursor{ID: last.ID, Time: last.CreatedAt}
	}
	for _, left := range want {
		s.want(left == 0, "missing blocked inputs")
	}
}

func (s *scenario) mixedKeys(spec windowSpec, shape, order string, n int) {
	keys := spec.Mixed.Keys
	a, b := s.holdStream(keys[0]), s.holdStream(keys[1])
	items := make([]jl.SubmitRunItem, 2*n)
	for i := range items {
		k := i % 2
		if order == "grouped" {
			k = i / n
		}
		// IDs are opaque. Use distinct priorities to reproduce the exact
		// alternating or grouped order on every backend.
		items[i] = jl.SubmitRunItem{ConcurrencyKey: keys[k], Priority: jl.Priority(2*n - i)}
	}
	items = append(items, jl.SubmitRunItem{ConcurrencyKey: spec.Mixed.Winner, ItemKey: "winner"})
	if n >= 128 {
		items = addLowerKeys(items, spec.Reopen.OtherKeys, -1)
	}
	s.seedStreams(shape, items)
	req := jl.ClaimRequest{WorkerID: "reader", Limit: spec.Limit, LeaseDuration: time.Minute, AcceptedJobTypes: []string{"fetch"}}
	var winner []jl.ClaimedJob
	for range spec.Mixed.MaxCalls {
		winner = s.measuredClaim(req)
		if len(winner) > 0 {
			break
		}
	}
	s.want(len(winner) == 1 && winner[0].Job.ItemKey == "winner" && winner[0].Job.ConcurrencyKey == spec.Mixed.Winner, "two blocked streams starved eligible work")
	s.untouchedStreams(map[string]int{keys[0]: n, keys[1]: n})
	s.complete(winner[0])
	s.complete(b)
	// A grouped stream can still have n closed A entries ahead of B.
	// Empty bounded pages are legal; a lower-priority reservation is not.
	var second []jl.ClaimedJob
	for range (n + 64) / 64 {
		second = s.measuredClaim(req)
		if len(second) > 0 {
			break
		}
	}
	s.want(len(second) == 1 && second[0].Job.ConcurrencyKey == keys[1], "reopened second key was bypassed")
	s.complete(second[0])
	s.complete(a)
	first := s.measuredClaim(req)
	s.want(len(first) == 1 && first[0].Job.ConcurrencyKey == keys[0], "reopened first key was bypassed")
}

func (s *scenario) reopenMiddle(spec windowSpec, shape, change string) {
	key := spec.Blocked.Key
	r := spec.Reopen
	priority := r.Priorities
	s.holdStream(key)
	items := make([]jl.SubmitRunItem, 0, r.Head+r.Tail+1+r.OtherKeys)
	for range r.Head {
		items = append(items, jl.SubmitRunItem{ConcurrencyKey: key, Priority: priority[0]})
	}
	for range r.Tail {
		items = append(items, jl.SubmitRunItem{ConcurrencyKey: key, Priority: priority[2]})
	}
	items = append(items, jl.SubmitRunItem{ConcurrencyKey: spec.Mixed.Winner, Priority: priority[3], ItemKey: "winner"})
	s.seedStreams(shape, addLowerKeys(items, r.OtherKeys, priority[3]-1))
	// The unkeyed X is initially hidden in the gap after the first page,
	// while the first A's ID and priority remain unchanged throughout.
	x := jl.EnqueueRequest{JobType: "middle", ItemKey: "x", Priority: priority[1]}
	var paused string
	switch change {
	case "insert":
	case "due":
		x.RunAt = s.now().Add(400 * time.Millisecond)
		s.enqueue(x)
	case "type":
		_, err := s.controls().PauseJobType(s.ctx, "default", x.JobType)
		s.check(err)
		s.enqueue(x)
	case "run":
		run := s.run(jl.SubmitRunRequest{TaskType: x.JobType, Items: []jl.SubmitRunItem{{ItemKey: x.ItemKey, Priority: x.Priority}}})
		_, err := s.Store.PauseRun(s.ctx, run.ID)
		s.check(err)
		paused = run.ID
	}
	req := jl.ClaimRequest{WorkerID: "reader", Limit: spec.Limit, LeaseDuration: time.Minute, AcceptedJobTypes: []string{"fetch", "middle"}}
	initial := s.measuredClaim(req)
	if len(initial) > 0 {
		s.want(len(initial) == 1 && initial[0].Job.ItemKey == "winner", "wrong initial alternate head")
		s.complete(initial[0])
		s.enqueue(jl.EnqueueRequest{ConcurrencyKey: spec.Mixed.Winner, Priority: priority[3], ItemKey: "winner2"})
	}
	promotions := 0
	switch change {
	case "insert":
		s.enqueue(x)
	case "due":
		s.at(x.RunAt)
		if s.Store.Mode() == jl.BackendModeMemory || s.Store.Mode() == jl.BackendModeRedis {
			promotions = 1
		}
	case "type":
		_, err := s.controls().ResumeJobType(s.ctx, "default", x.JobType)
		s.check(err)
	case "run":
		_, err := s.Peer.ResumeRun(s.ctx, paused)
		s.check(err)
	}
	var selected []jl.ClaimedJob
	for range spec.Mixed.MaxCalls {
		selected = s.measureClaim(req, promotions)
		promotions = 0
		if len(selected) > 0 {
			break
		}
	}
	s.want(len(selected) == 1 && selected[0].Job.ItemKey == "x" && selected[0].Job.Priority == priority[1] && selected[0].Job.ConcurrencyKey == "", "stale prefix bypassed eligible middle")
	s.untouchedStreams(map[string]int{key: r.Head + r.Tail})
}
