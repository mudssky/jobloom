package conformance

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"sync"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// Exercise two independent connections, eight live slots and both queues.
// The first eight callbacks rendezvous before settling so that a fast actor
// cannot accidentally turn this into a serial test. This tests a fault-free
// pass; a killed worker may of course repeat an external effect.
func workerContention(s *scenario) {
	const (
		slots   = 8
		members = 12
		trace   = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	)
	count := 64
	if raw := os.Getenv("JOBLOOM_STRESS_JOBS"); raw != "" {
		var err error
		count, err = strconv.Atoi(raw)
		s.want(err == nil && count >= slots*2 && count <= 8192, "JOBLOOM_STRESS_JOBS must be 16..8192")
	}
	ctx, stop := context.WithTimeout(s.ctx, 2*time.Minute)
	defer stop()
	engines := []*jl.Loom{
		jl.New(jl.WithBackend(s.Store), jl.WithFairQueues("fast", "bulk")),
		jl.New(jl.WithBackend(s.Peer), jl.WithFairQueues("fast", "bulk")),
	}
	jobs := map[string]bool{}
	input := func(yield func(jl.EnqueueRequest, error) bool) {
		for i := range count {
			queue := "bulk"
			if i%4 == 0 {
				queue = "fast"
			}
			if !yield(jl.EnqueueRequest{Queue: queue, JobType: "f", TraceParent: trace, SubmissionID: "input-" + strconv.Itoa(i)}, nil) {
				return
			}
		}
	}
	for rows, err := range engines[0].EnqueueChunks(ctx, 128, input) {
		s.check(err)
		for _, row := range rows {
			jobs[row.ID] = false
		}
	}
	group := jl.SubmitRunRequest{Queue: "bulk", TaskType: "f", RunConcurrency: 2}
	for i := range members {
		group.Items = append(group.Items, jl.SubmitRunItem{Priority: 10, ItemKey: strconv.Itoa(i), TraceParent: trace})
	}
	parent := s.run(group)
	for _, row := range s.items(parent.ID) {
		jobs[row.ID] = false
	}
	s.want(len(jobs) == count+members, "admission lost an identity")

	var mu sync.Mutex
	var seen, active int
	ready := make(chan struct{})
	handler := func(ctx context.Context, j *jl.Job) error {
		mu.Lock()
		previous, known := jobs[j.ID]
		jobs[j.ID] = true
		seen++
		if seen == slots {
			close(ready)
		}
		if j.RunID != "" {
			active++
			if active > group.RunConcurrency {
				s.Error("exceeded run cap")
			}
			defer func() { mu.Lock(); active--; mu.Unlock() }()
		}
		mu.Unlock()
		if previous || !known || j.FencingToken != 1 || j.Attempts != 1 || j.TraceParent != trace {
			s.Error("unexpected claim identity, trace or duplicate delivery")
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return ctx.Err()
		}
		j.Result = json.RawMessage("true")
		return nil
	}
	for _, l := range engines {
		s.check(l.RegisterJob("f", handler))
	}
	timeout := time.AfterFunc(15*time.Second, func() {
		select {
		case <-ready:
		default:
			stop()
		}
	})
	defer timeout.Stop()
	type result struct {
		n   int
		err error
	}
	done := make(chan result, slots)
	for i := range slots {
		go func() {
			n, err := engines[i%2].RunOnce(ctx, "", count+members)
			if err != nil {
				stop()
			}
			done <- result{n, err}
		}()
	}
	total := 0
	for range slots {
		r := <-done
		if r.err != nil {
			s.Errorf("concurrent slot: %v", r.err)
		}
		total += r.n
	}
	s.want(total == len(jobs) && seen == total, "not all jobs were settled once")
	for _, done := range jobs {
		s.want(done, "a claim was lost")
	}
	s.want(s.state(parent.ID).Status == jl.RunStatusCompleted, "unfinished run")
	stats, err := s.Store.QueueStats(ctx)
	s.check(err)
	var completed int64
	for _, q := range stats {
		completed += q.Completed
	}
	s.want(completed == int64(total), "incorrect final queue counters")
	s.Logf("confirmed %d jobs across %d slots", total, slots)
}
