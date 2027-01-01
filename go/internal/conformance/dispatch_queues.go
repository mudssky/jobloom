package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

type selection struct {
	jl.QueuePolicy
	Cycle  []string
	Probes [][]string
}

type queueSpec struct {
	Queues         []string
	Turns          int
	Backlog, Holes []selection
	Invalid        []json.RawMessage
}

func queuePolicies(t *testing.T) queueSpec {
	t.Helper()
	_, src, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(src), "../../../spec/v1/conformance/queue-policies.json"))
	var spec queueSpec
	if err != nil || json.Unmarshal(raw, &spec) != nil || len(spec.Backlog) != 3 || len(spec.Holes) != 3 || spec.Turns != 12 || len(spec.Invalid) != 13 {
		t.Fatal("invalid shared queue policy fixture")
	}
	return spec
}

type queueTrace struct {
	jl.Backend
	mu      sync.Mutex
	probes  []string
	claimed []jl.Job
	after   func(string, []jl.ClaimedJob) error
	before  func(string) error
}

func (q *queueTrace) Claim(ctx context.Context, r jl.ClaimRequest) ([]jl.ClaimedJob, error) {
	q.mu.Lock()
	q.probes = append(q.probes, r.Queue)
	q.mu.Unlock()
	if r.Limit != 1 || len(r.AcceptedJobTypes) != 1 || r.AcceptedJobTypes[0] != "fetch" {
		return nil, jl.ErrInternal
	}
	if q.before != nil {
		if err := q.before(r.Queue); err != nil {
			return nil, err
		}
	}
	rows, err := q.Backend.Claim(ctx, r)
	if err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		q.mu.Lock()
		q.claimed = append(q.claimed, rows[0].Job)
		q.mu.Unlock()
	}
	if q.after != nil {
		if err := q.after(r.Queue, rows); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (q *queueTrace) check(s *scenario, want ...string) {
	s.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()
	if !slices.Equal(q.probes, want) {
		s.Fatalf("queue probes %v, want %v", q.probes, want)
	}
	q.probes = nil
}

func testScenario(t *testing.T, factory Factory) *scenario {
	f := factory(t)
	if f.Peer == nil {
		f.Peer = f.Store
	}
	return &scenario{t, f, t.Context()}
}

func (s *scenario) consumer(q *queueTrace, opts ...jl.Option) *jl.Loom {
	app := jl.New(append([]jl.Option{jl.WithBackend(q)}, opts...)...)
	s.check(app.RegisterJob("fetch", func(context.Context, *jl.Job) error { return nil }))
	return app
}

func (s *scenario) addBacklog(queues []string, n int) {
	items := make([]jl.EnqueueRequest, 0, n*len(queues))
	for _, queue := range queues {
		for i := range n {
			items = append(items, jl.EnqueueRequest{JobType: "fetch", Queue: queue, Priority: jl.Priority(i)})
		}
	}
	_, err := s.Store.(jl.BatchEnqueuer).EnqueueBatch(s.ctx, items)
	s.check(err)
}

func queueDistribution(t *testing.T, factory Factory) {
	spec := queuePolicies(t)
	for _, tc := range spec.Backlog {
		t.Run(string(tc.Strategy), func(t *testing.T) {
			s := testScenario(t, factory)
			s.addBacklog(spec.Queues, spec.Turns)
			q := &queueTrace{Backend: s.Store}
			tc.Queues = slices.Clone(spec.Queues)
			app := s.consumer(q, jl.WithQueuePolicy(tc.QueuePolicy))
			tc.Queues[0] = "mutated"
			if len(tc.Weights) > 0 {
				tc.Weights[0] = 64
			}
			got := map[string]int{}
			for turn := range spec.Turns {
				n, err := app.RunOnce(s.ctx, "", 1)
				s.check(err)
				key := tc.Cycle[turn%len(tc.Cycle)]
				q.check(s, key)
				s.want(n == 1 && len(q.claimed) == turn+1 && q.claimed[turn].Queue == key && int(q.claimed[turn].Priority) == spec.Turns-1-got[key], "queue order or within-queue priority")
				got[key]++
			}
			t.Logf("confirmed claims: %v", got)
		})
	}
	t.Run("invalid", func(t *testing.T) {
		s := testScenario(t, factory)
		q := &queueTrace{Backend: s.Store}
		reject := func(opts ...jl.Option) {
			app := jl.New(append([]jl.Option{jl.WithBackend(q)}, opts...)...)
			s.code(app.RegisterJob("fetch", func(context.Context, *jl.Job) error { return nil }), "invalid_argument")
			_, err := app.RunOnce(s.ctx, "", 1)
			s.code(err, "invalid_argument")
			ctx, cancel := context.WithCancel(s.ctx)
			cancel()
			s.code(app.Start(ctx), "invalid_argument")
			q.check(s)
		}
		for _, raw := range spec.Invalid {
			var p jl.QueuePolicy
			if err := json.Unmarshal(raw, &p); err != nil {
				var e *json.UnmarshalTypeError
				s.want(errors.As(err, &e), "unexpected decode error")
				continue
			}
			reject(jl.WithQueuePolicy(p))
		}
		p := jl.QueuePolicy{Strategy: jl.QueueWeighted}
		for i := range 64 {
			p.Queues = append(p.Queues, fmt.Sprint(i))
			p.Weights = append(p.Weights, 1+63*(i%2))
		}
		app := s.consumer(q, jl.WithQueuePolicy(p))
		n, err := app.RunOnce(s.ctx, "", 1)
		s.check(err)
		s.want(n == 0, "phantom claim")
		q.check(s, p.Queues...)
		reject(jl.WithQueuePolicy(p), jl.WithFairQueues("a"))
		reject(jl.WithFairQueues("a"), jl.WithQueuePolicy(p))
		reject(jl.WithQueuePolicy(p), jl.WithQueuePolicy(p))
		reject(jl.WithRuntime(jl.RuntimeOptions{Queue: "default"}), jl.WithQueuePolicy(p))
		p.Queues = append(p.Queues, "65")
		p.Weights = append(p.Weights, 1)
		reject(jl.WithQueuePolicy(p))
	})
	t.Run("legacy", func(t *testing.T) {
		s := testScenario(t, factory)
		q := &queueTrace{Backend: s.Store}
		s.addBacklog([]string{"default", "b", "c"}, 3)
		n, err := s.consumer(q).RunOnce(s.ctx, "", 1)
		s.check(err)
		q.check(s, "default")
		s.want(n == 1 && q.claimed[0].Priority == 2, "default priority changed")
		app := s.consumer(q, jl.WithFairQueues(spec.Queues...))
		for _, expect := range [][]string{{"a", "b"}, {"b"}, {"c"}} {
			n, err = app.RunOnce(s.ctx, "", 1)
			s.check(err)
			q.check(s, expect...)
			s.want(n == 1, "legacy rotation no longer fills a hole")
		}
	})
}

func queueHoles(t *testing.T, factory Factory) {
	spec := queuePolicies(t)
	for _, tc := range spec.Holes {
		tc.Queues = spec.Queues
		for _, hole := range []string{"empty", "queue_paused", "type_paused", "unsupported_type", "run_paused", "saturated", "cooldown", "expired", "all_empty", "failure", "lost_reply", "shutdown"} {
			t.Run(string(tc.Strategy)+"-"+hole, func(t *testing.T) {
				s := testScenario(t, factory)
				q := &queueTrace{Backend: s.Store}
				app := s.consumer(q, jl.WithQueuePolicy(tc.QueuePolicy))
				if hole != "all_empty" {
					s.addBacklog(spec.Queues[1:], 3)
				}
				ctx, cancel := context.WithCancel(s.ctx)
				defer cancel()
				switch hole {
				case "all_empty":
					n, err := app.RunOnce(ctx, "", 1)
					s.check(err)
					q.check(s, "a", "b", "c")
					s.want(n == 0, "all empty claimed")
					return
				case "failure", "lost_reply", "shutdown":
					if hole == "failure" {
						q.before = func(name string) error {
							if name == "b" {
								return jl.ErrBackendUnavailable
							}
							return nil
						}
					} else {
						q.after = func(name string, rows []jl.ClaimedJob) error {
							if hole == "shutdown" {
								cancel()
							} else if name == "b" && len(rows) == 1 {
								return jl.ErrOutcomeUnknown
							}
							return nil
						}
					}
					n, err := app.RunOnce(ctx, "", 1)
					s.want(n == 0, "failed claim acknowledged")
					if hole == "shutdown" {
						q.check(s, "a")
						s.want(errors.Is(err, context.Canceled) && len(q.claimed) == 0, "shutdown admitted further work")
					} else {
						q.check(s, "a", "b")
						if hole == "failure" {
							s.code(err, "backend_unavailable")
							s.want(len(q.claimed) == 0, "error created a lease")
						} else {
							s.code(err, "outcome_unknown")
							s.want(len(q.claimed) == 1 && s.job(q.claimed[0].ID).Status == jl.JobStatusRunning, "uncertain claim rerouted or acknowledged")
						}
					}
					return
				}
				id := blockedQueue(s, hole)
				for _, probes := range tc.Probes {
					n, err := app.RunOnce(ctx, "", 1)
					s.check(err)
					q.check(s, probes...)
					s.want(n == 1 && q.claimed[len(q.claimed)-1].Queue == probes[len(probes)-1], "wrong hole winner")
				}
				if id != "" {
					s.want(len(s.attempts(id)) == 0, "blocked Job acquired lease")
				}
			})
		}
	}
}

func blockedQueue(s *scenario, hole string) string {
	r := jl.EnqueueRequest{Queue: "a", JobType: "fetch"}
	switch hole {
	case "empty":
		return ""
	case "queue_paused":
		_, err := s.controls().PauseQueue(s.ctx, "a")
		s.check(err)
	case "type_paused":
		_, err := s.controls().PauseJobType(s.ctx, "a", "fetch")
		s.check(err)
	case "unsupported_type":
		r.JobType = "other"
	case "run_paused":
		run := s.run(jl.SubmitRunRequest{Queue: "a", Items: []jl.SubmitRunItem{{ItemKey: "x"}}})
		_, err := s.Peer.PauseRun(s.ctx, run.ID)
		s.check(err)
		return s.items(run.ID)["x"].ID
	case "saturated", "cooldown":
		r.ConcurrencyKey = "shared"
		_, err := s.limits().SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: r.ConcurrencyKey, MaxConcurrency: intPtr(1)})
		s.check(err)
		if hole == "saturated" {
			s.enqueue(jl.EnqueueRequest{Queue: "outside", ConcurrencyKey: r.ConcurrencyKey})
			s.oneClaim("outside")
		} else {
			_, err = s.controls().CooldownResource(s.ctx, r.ConcurrencyKey, time.Minute)
			s.check(err)
		}
	case "expired":
		until := s.now().Add(80 * time.Millisecond)
		r.ExpiresAt = &until
		j := s.enqueue(r).Job
		s.at(until)
		return j.ID
	}
	return s.enqueue(r).Job.ID
}

func sharedQueueTickets(s *scenario) {
	s.addBacklog([]string{"b"}, 1)
	s.addBacklog([]string{"c"}, 4)
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	started, bClaimed, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	q := &queueTrace{Backend: s.Store}
	q.after = func(name string, rows []jl.ClaimedJob) error {
		if name == "a" {
			once.Do(func() { close(started) })
			select {
			case <-bClaimed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if name == "b" && len(rows) == 1 {
			close(bClaimed)
		}
		return nil
	}
	app := jl.New(jl.WithBackend(q), jl.WithRuntime(jl.RuntimeOptions{Concurrency: 2}), jl.WithQueuePolicy(jl.QueuePolicy{Strategy: jl.QueueWeighted, Queues: []string{"a", "b", "c"}, Weights: []int{1, 1, 1}}))
	entered := make(chan string, 2)
	s.check(app.RegisterJob("fetch", func(ctx context.Context, j *jl.Job) error {
		entered <- j.Queue
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	done := make(chan error, 2)
	run := func() {
		n, err := app.RunOnce(ctx, "", 1)
		if n != 1 && err == nil {
			err = jl.ErrInternal
		}
		done <- err
	}
	go run()
	select {
	case <-started:
	case <-ctx.Done():
		s.Fatal("first ticket did not reach storage")
	}
	go run()
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			s.Fatal("ticket lock held across I/O")
		}
	}
	q.check(s, "a", "b", "b", "c")
	s.want(len(q.claimed) == 2 && q.claimed[0].Queue == "b" && q.claimed[1].Queue == "c", "late slot did not skip B")
	running, err := s.Peer.ListJobs(s.ctx, jl.JobFilter{Status: jl.JobStatusRunning})
	s.check(err)
	s.want(len(running) == 2, "claimed beyond free slots")
	close(release)
	s.check(<-done)
	s.check(<-done)
	for _, named := range []string{"c", ""} {
		n, err := app.RunOnce(ctx, named, 1)
		s.check(err)
		q.check(s, "c")
		s.want(n == 1, "explicit claim consumed a ticket or late adjustment rewound cursor")
	}
	submitted, err := app.Enqueue(s.ctx, "fetch", nil)
	s.check(err)
	s.want(submitted.Job.Queue == "default", "queue policy rerouted producer")
	for _, background := range []bool{false, true} {
		s.singlePolicySlot(background)
	}
}

// Hold a real active lease, not merely a handler-side semaphore. Both a
// rotated and a named one-shot must return idle without an extra reservation.
func (s *scenario) singlePolicySlot(background bool) {
	s.Helper()
	queues := []string{"one-a", "one-b"}
	if background {
		queues = []string{"bg-a", "bg-b"}
	}
	s.addBacklog(queues, 1)
	trace := &queueTrace{Backend: s.Store}
	app := jl.New(jl.WithBackend(trace), jl.WithQueuePolicy(jl.QueuePolicy{Strategy: jl.QueueRoundRobin, Queues: queues}))
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	s.check(app.RegisterJob("fetch", func(ctx context.Context, j *jl.Job) error {
		if j.Queue == queues[0] {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}))
	done := make(chan error, 1)
	if background {
		go func() { done <- app.Start(ctx) }()
	} else {
		go func() {
			n, err := app.RunOnce(ctx, "", 1)
			if n != 1 && err == nil {
				err = jl.ErrInternal
			}
			done <- err
		}()
	}
	select {
	case <-entered:
	case <-ctx.Done():
		s.Fatal("single slot worker did not enter")
	}
	trace.check(s, queues[0])
	for _, named := range []string{"", queues[1]} {
		n, err := app.RunOnce(ctx, named, 1)
		s.check(err)
		s.want(n == 0, "one-shot bypassed occupied slot")
		trace.check(s)
	}
	if background {
		cancel()
	}
	close(release)
	select {
	case err := <-done:
		s.check(err)
	case <-time.After(5 * time.Second):
		s.Fatal("single-slot worker failed to drain")
	}
	n, err := app.RunOnce(s.ctx, "", 1)
	s.check(err)
	trace.check(s, queues[1])
	s.want(n == 1, "busy one-shot spent a ticket or leaked a slot")
}
