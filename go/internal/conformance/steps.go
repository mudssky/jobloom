package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/stepwire"
)

func (s *scenario) runStepHandler(store jl.Backend, fn jl.JobHandler) {
	s.Helper()
	l := jl.New(jl.WithBackend(store))
	s.check(l.RegisterJob("fetch", fn))
	n, err := l.RunOnce(s.ctx, "", 1)
	s.check(err)
	s.want(n == 1, "expected one acknowledged handler settlement")
}

func (s *scenario) timeline(id string, present bool, count int) []jl.JobStep {
	s.Helper()
	v, err := s.Peer.(jl.StepReader).ListJobSteps(s.ctx, id)
	s.check(err)
	s.want(v.JobID == id && v.Present == present && v.Steps != nil && len(v.Steps) == count, "wrong step inventory")
	for i, step := range v.Steps {
		s.want(step.Ordinal == i+1 && step.SizeBytes > 0 && step.SizeBytes <= 4096 && jl.ValidInstant(step.CommittedAt), "bad step order, size or time")
	}
	return v.Steps
}

func stepRetry(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{MaxAttempts: 3}).Job.ID
	calls := 0
	run := func(ctx context.Context, j *jl.Job) error {
		attempt := j.Attempts
		j.ID, j.ActiveAttemptID, j.FencingToken = "different", "other", -1
		for range 2 {
			v, err := jl.Step(ctx, "parse@v1", func(context.Context) (any, error) { calls++; return nil, nil })
			s.check(err)
			s.want(v == nil && calls == 1, "saved null ran again")
		}
		if attempt == 1 {
			return jl.RetryAfter(0, errors.New("retry this Job"))
		}
		for range 2 {
			v, err := jl.Step(ctx, "parse@v2", func(context.Context) ([]int, error) { calls++; return []int{7}, nil })
			s.check(err)
			s.want(len(v) == 1 && v[0] == 7, "cached value aliased a previous call")
			v[0] = 8
		}
		return nil
	}
	s.runStepHandler(s.Store, run)
	s.want(s.job(id).Status == jl.JobStatusRetryWait, "first attempt did not retry")
	s.runStepHandler(s.Peer, run)
	rows := s.timeline(id, true, 2)
	s.want(calls == 2 && s.job(id).Status == jl.JobStatusCompleted && len(s.attempts(id)) == 2 &&
		rows[0].CommittedAttempt == 1 && rows[0].SizeBytes == 4 && rows[0].ReusedAttempt == 2 && rows[0].ReusedAt != nil &&
		rows[1].CommittedAttempt == 2 && rows[1].ReusedAt == nil, "versioned retry lost identity or receipt")
}

func stepCodec(s *scenario) {
	_, source, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(source), "../../../spec/v1/conformance/steps.json"))
	s.check(err)
	var probes struct {
		ValidKeys []string       `json:"valid_keys"`
		BadKeys   []string       `json:"invalid_keys"`
		Valid     []string       `json:"valid_json"`
		Bad       []string       `json:"invalid_json"`
		Limits    map[string]int `json:"limits"`
	}
	s.check(json.Unmarshal(raw, &probes))
	s.want(len(probes.ValidKeys) > 0 && len(probes.BadKeys) > 0 && len(probes.Valid) > 0 && len(probes.Bad) > 0 &&
		probes.Limits["max_steps"] == stepwire.MaxCount && probes.Limits["max_depth"] == stepwire.MaxDepth &&
		probes.Limits["max_result_bytes"] == stepwire.MaxBytes && probes.Limits["max_total_bytes"] == stepwire.MaxTotal, "step probes drifted")
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	s.runStepHandler(s.Store, func(ctx context.Context, j *jl.Job) error {
		store := s.Peer.(jl.StepStore)
		proof := jl.StepProof{JobID: j.ID, AttemptID: j.ActiveAttemptID, FencingToken: j.FencingToken}
		eager := false
		never := func(context.Context) (int, error) { eager = true; return 1, nil }
		for _, key := range probes.BadKeys {
			_, err := jl.Step(ctx, key, never)
			s.code(err, "invalid_argument")
			_, err = store.LoadStep(ctx, proof, key)
			s.code(err, "invalid_argument")
		}
		for _, label := range []string{"", "bad@v1", " no", "bad\n", strings.Repeat("x", 65)} {
			_, err := jl.Step(ctx, "bad@v1", never, label)
			s.code(err, "invalid_argument")
		}
		for _, key := range probes.ValidKeys {
			_, err := jl.Step(ctx, key, func(context.Context) (bool, error) { return true, nil })
			s.check(err)
		}
		depth := func(n int) string { return strings.Repeat("[", n) + "1" + strings.Repeat("]", n) }
		full := `"` + strings.Repeat("界", 1364) + `ab"`
		for _, value := range append(probes.Bad, depth(17), full+" ", string([]byte{'"', 0xff, '"'}), `"\udfff"`) {
			s.code(store.CommitStep(ctx, proof, "invalid@v1", json.RawMessage(value), ""), "invalid_argument")
		}
		cycle := map[string]any{}
		cycle["x"] = cycle
		var shared any = "leaf"
		for range 16 {
			shared = []any{shared, shared, shared, shared}
		}
		for _, bad := range []any{cycle, shared, json.Number(""), string([]byte{0xff}), map[int]string{1: "x"}, 1.2, func() {}, int64(9007199254740992)} {
			_, err := jl.Step(ctx, "invalid@v1", func(context.Context) (any, error) { return bad, nil })
			s.code(err, "invalid_argument")
		}
		values := append(probes.Valid, depth(16), full, `"\ud83c\udf31"`, `"\\ud800"`)
		for i, value := range values {
			key := fmt.Sprintf("wire%d@v1", i)
			s.check(store.CommitStep(ctx, proof, key, json.RawMessage(value), ""))
			hit, err := store.LoadStep(ctx, proof, key)
			s.check(err)
			s.want(string(hit) == value, "raw JSON was re-encoded")
		}
		_, err := jl.Step(ctx, "wire0@v1", never)
		s.code(err, "invalid_state_transition")
		s.want(!eager, "invalid key or incompatible result caused eager execution")
		s.timeline(id, true, len(probes.ValidKeys)+len(values))
		return nil
	})
	s.want(s.job(id).Status == jl.JobStatusCompleted, "codec handler failed")
}

func stepTakeover(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{MaxAttempts: 3}).Job.ID
	store := s.Store.(jl.StepStore)
	claims, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "old", Limit: 1, LeaseDuration: 300 * time.Millisecond})
	s.check(err)
	old := claims[0].StepProof()
	s.check(store.CommitStep(s.ctx, old, "read@v1", json.RawMessage("1"), ""))
	s.at(*claims[0].Job.LockedUntil)
	_, err = store.LoadStep(s.ctx, old, "read@v1")
	s.code(err, "fencing_mismatch")
	s.code(store.CommitStep(s.ctx, old, "read@v1", json.RawMessage("1"), ""), "fencing_mismatch")
	_, err = s.Peer.RescueExpiredLeases(s.ctx)
	s.check(err)
	fresh := s.claim("b", 1, id)[0]
	for _, p := range []jl.StepProof{old, {JobID: id, AttemptID: fresh.Attempt.ID, FencingToken: old.FencingToken}} {
		s.code(store.CommitStep(s.ctx, p, "late@v1", json.RawMessage("2"), ""), "fencing_mismatch")
		_, err = store.LoadStep(s.ctx, p, "read@v1")
		s.code(err, "fencing_mismatch")
	}
	load := func() time.Time {
		raw, err := store.LoadStep(s.ctx, fresh.StepProof(), "read@v1")
		s.check(err)
		s.want(string(raw) == "1", "lost checkpoint on takeover")
		row := s.timeline(id, true, 1)[0]
		s.want(row.ReusedAttempt == 2 && row.ReusedAt != nil, "missing reuse receipt")
		return *row.ReusedAt
	}
	first := load()
	s.at(s.now().Add(time.Millisecond))
	s.want(first.Equal(load()), "second same-attempt load moved receipt")
	s.complete(fresh)
}

func stepCapacity(s *scenario) {
	for _, byCount := range []bool{true, false} {
		id := s.enqueue(jl.EnqueueRequest{}).Job.ID
		claims, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "fill", Limit: 1, LeaseDuration: time.Minute})
		s.check(err)
		p := claims[0].StepProof()
		left, right := s.Store.(jl.StepStore), s.Peer.(jl.StepStore)
		n, budget := 31, 32
		if !byCount {
			n, budget = 4, 16384
		}
		for i := range n {
			value := "0"
			if !byCount {
				value = `"` + strings.Repeat("x", 4094-i/3) + `"`
			}
			s.check(left.CommitStep(s.ctx, p, fmt.Sprintf("fill%d@v1", i), json.RawMessage(value), ""))
		}
		var a, b error
		race(func() { a = left.CommitStep(s.ctx, p, "left@v1", json.RawMessage("1"), "") },
			func() { b = right.CommitStep(s.ctx, p, "right@v1", json.RawMessage("2"), "") })
		s.want((a == nil) != (b == nil), "last slot not serialized")
		if a == nil {
			a = b
		}
		s.code(a, "invalid_state_transition")
		used := 0
		for _, row := range s.timeline(id, true, n+1) {
			used += row.SizeBytes
		}
		s.want(used == budget, "capacity race spent wrong budget")
		s.complete(claims[0])

		// Low-level refusal doesn't settle anything. Propagating it from a
		// handler, however, must not automatically repeat the final effect.
		id = s.enqueue(jl.EnqueueRequest{MaxAttempts: 3}).Job.ID
		count, value := 32, "x"
		if !byCount {
			count, value = 4, strings.Repeat("x", 4094)
		}
		calls := 0
		s.runStepHandler(s.Store, func(ctx context.Context, _ *jl.Job) error {
			work := func(context.Context) (string, error) {
				calls++
				return value, nil
			}
			for i := 0; i <= count; i++ {
				if _, err := jl.Step(ctx, fmt.Sprintf("fill%d@v1", i), work); err != nil {
					return fmt.Errorf("checkpoint: %w", err)
				}
			}
			return nil
		})
		j := s.job(id)
		s.want(j.Status == jl.JobStatusDead && j.Attempts == 1 && j.LastErrorCode == "invalid_state_transition" &&
			calls == count+1, "propagated commit rejection did not fail permanently")
		s.timeline(id, true, count)
	}
}

func stepConcurrency(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	s.runStepHandler(s.Store, func(ctx context.Context, j *jl.Job) error {
		var reentered bool
		never := func(context.Context) (int, error) { reentered = true; return 0, nil }
		_, err := jl.Step(ctx, "nested@v1", func(ctx context.Context) (int, error) {
			_, err := jl.Step(ctx, "nested@v1", never)
			s.code(err, "invalid_state_transition")
			done := make(chan error, 1)
			go func() { _, err := jl.Step(ctx, "nested@v1", never); done <- err }()
			select {
			case err := <-done:
				s.code(err, "invalid_state_transition")
			case <-time.After(2 * time.Second):
				s.Fatal("overlapping step blocked")
			}
			return 0, context.Canceled
		})
		s.want(errors.Is(err, context.Canceled) && !reentered, "callback failure or guard lost")
		_, err = jl.Step(ctx, "nested@v1", func(context.Context) (int, error) { return 9, nil })
		s.check(err)
		p := jl.StepProof{JobID: j.ID, AttemptID: j.ActiveAttemptID, FencingToken: j.FencingToken}
		left, right := s.Store.(jl.StepStore), s.Peer.(jl.StepStore)
		var a, b error
		race(func() { a = left.CommitStep(ctx, p, "race@v1", json.RawMessage("[1]"), "reviewed") },
			func() { b = right.CommitStep(ctx, p, "race@v1", json.RawMessage("[ 1 ]"), "reviewed") })
		s.want((a == nil) != (b == nil), "same-key bytes were normalized")
		if a == nil {
			a = b
		}
		s.code(a, "invalid_state_transition")
		raw, err := right.LoadStep(ctx, p, "race@v1")
		s.check(err)
		s.check(left.CommitStep(ctx, p, "race@v1", raw, "reviewed"))
		s.code(right.CommitStep(ctx, p, "race@v1", raw, "changed"), "invalid_state_transition")
		row := s.timeline(id, true, 2)[1]
		s.want(row.Label == "reviewed" && row.SizeBytes == len(raw), "winner changed after duplicate")
		return nil
	})
	s.want(s.job(id).Status == jl.JobStatusCompleted, "concurrent handler failed")
}

func stepIsolation(s *scenario) {
	r := s.run(jl.SubmitRunRequest{MaxAttempts: 1, Items: []jl.SubmitRunItem{{ItemKey: "x"}}})
	id := s.items(r.ID)["x"].ID
	old := s.claim("a", 1, id)[0]
	s.check(s.Store.(jl.StepStore).CommitStep(s.ctx, old.StepProof(), "x@v1", json.RawMessage("true"), ""))
	s.want(s.fail(old, nil).Status == jl.JobStatusDead, "expected dead member")
	clone, err := s.Peer.CloneRun(s.ctx, r.ID, "clone")
	s.check(err)
	rerun, err := s.Peer.RerunFailed(s.ctx, r.ID, "rerun")
	s.check(err)
	seen := map[string]bool{id: true}
	for _, child := range []jl.Run{clone, rerun} {
		job := s.items(child.ID)["x"]
		s.want(job.ID != "" && !seen[job.ID], "child inherited identity")
		seen[job.ID] = true
		s.timeline(job.ID, true, 0)
		_, err = s.Peer.PauseRun(s.ctx, child.ID)
		s.check(err)
	}
	_, err = s.Peer.RetryDeadJob(s.ctx, id)
	s.check(err)
	calls := 0
	s.runStepHandler(s.Store, func(ctx context.Context, j *jl.Job) error {
		s.want(j.ID == id, "wrong replay identity")
		hit, err := jl.Step(ctx, "x@v1", func(context.Context) (bool, error) { calls++; return false, nil })
		s.check(err)
		s.want(hit, "missing original archive")
		return nil
	})
	s.want(calls == 0 && s.timeline(id, true, 1)[0].ReusedAttempt == 2 && s.job(id).Status == jl.JobStatusCompleted, "replay recomputed a confirmed result")
}

func stepCleanup(s *scenario) {
	store := s.Store.(jl.StepStore)
	id := s.enqueue(jl.EnqueueRequest{MaxAttempts: 1}).Job.ID
	current := s.claim("a", 1, id)[0]
	s.check(store.CommitStep(s.ctx, current.StepProof(), "x@v1", json.RawMessage("1"), ""))
	s.fail(current, nil)
	s.at(s.now().Add(2 * time.Millisecond))
	var replay, cleanup error
	var report jl.CleanupReport
	race(func() { _, replay = s.Store.RetryDeadJob(s.ctx, id) },
		func() {
			report, cleanup = s.Peer.(jl.RetentionStore).Cleanup(s.ctx, jl.RetentionPolicy{Dead: time.Millisecond})
		})
	s.check(cleanup)
	if replay == nil {
		s.want(report.Jobs == 0 && s.StepCount(id) == 1, "live Job lost its checkpoint")
		s.timeline(id, true, 1)
		s.complete(s.claim("a", 1, id)[0])
		s.at(s.now().Add(2 * time.Millisecond))
		s.clean(jl.RetentionPolicy{Jobs: time.Millisecond}, jl.CleanupReport{Jobs: 1})
	} else {
		s.code(replay, "not_found")
		s.want(report.Jobs == 1, "neither racer won")
	}
	s.timeline(id, false, 0)
	s.want(s.StepCount(id) == 0, "orphan standalone steps")
	_, err := store.LoadStep(s.ctx, current.StepProof(), "x@v1")
	s.code(err, "not_found")
	s.code(store.CommitStep(s.ctx, current.StepProof(), "x@v1", json.RawMessage("1"), ""), "not_found")
	_, x, y := s.pair()
	for _, item := range []jl.Job{x, y} {
		c := s.claim("a", 1, item.ID)[0]
		s.check(store.CommitStep(s.ctx, c.StepProof(), "x@v1", json.RawMessage("true"), ""))
		s.complete(c)
		s.want(s.StepCount(item.ID) == 1, "missing physical step")
	}
	s.at(s.now().Add(2 * time.Millisecond))
	s.clean(jl.RetentionPolicy{Jobs: time.Millisecond}, jl.CleanupReport{Jobs: 2, Runs: 1})
	for _, item := range []jl.Job{x, y} {
		s.timeline(item.ID, false, 0)
		s.want(s.StepCount(item.ID) == 0, "orphan Run member step")
	}
}

func stepProjection(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{Payload: json.RawMessage(`"PRIVATE_input"`)}).Job.ID
	path := "jobs/" + id + "/steps"
	auth := jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
		if string(p) != r.Header.Get("Test-Grant") {
			return jl.ErrForbidden
		}
		return nil
	})
	h := jl.ReadOnlyHTTPHandler(s.Peer, nil, auth, jl.WithPublicLabels("download"))
	absent := s.dispatchHTTP(h, jl.OpsRead, "jobs/gone/steps", "", 200)
	empty := s.dispatchHTTP(h, jl.OpsRead, path, "", 200)
	s.want(absent["present"] == false && empty["present"] == true && len(absent["steps"].([]any)) == 0 && len(empty["steps"].([]any)) == 0, "missing and empty conflated")
	s.SeedToken(id, 9007199254740992)
	old := s.claim("a", 1, id)[0]
	store := s.Store.(jl.StepStore)
	s.check(store.CommitStep(s.ctx, old.StepProof(), "PRIVATE_key@v1", json.RawMessage(`"PRIVATE_value"`), "download"))
	s.check(store.CommitStep(s.ctx, old.StepProof(), "PRIVATE_other@v1", json.RawMessage("null"), "PRIVATE_label"))
	now := s.now()
	s.fail(old, &now)
	fresh := s.claim("b", 1, id)[0]
	_, err := store.LoadStep(s.ctx, fresh.StepProof(), "PRIVATE_key@v1")
	s.check(err)
	s.dispatchHTTP(h, jl.OpsControl, path+"?limit=1", "", 403)
	s.dispatchHTTP(h, jl.OpsRead, path+"?limit=1", "", 400)
	got := s.dispatchHTTP(h, jl.OpsRead, path, "", 200)
	rows := got["steps"].([]any)
	s.want(len(got) == 3 && got["job_id"] == id && got["present"] == true && len(rows) == 2, "bad envelope")
	a, b := rows[0].(map[string]any), rows[1].(map[string]any)
	s.want(len(a) == 7 && a["label"] == "download" && a["committed_attempt"] == "9007199254740993" && a["reused_attempt"] == "9007199254740994" &&
		a["reused_at"] != nil && len(b) == 7 && b["label"] == nil && b["reused_at"] == nil && b["reused_attempt"] == nil, "unsafe timeline or imprecise attempt")
	s.complete(fresh)
}

type stepProbe struct {
	jl.Backend
	loads, commits int
}

func (b *stepProbe) LoadStep(_ context.Context, _ jl.StepProof, key string) (json.RawMessage, error) {
	b.loads++
	if key == "bad@v1" {
		return nil, jl.ErrInvalidTransition
	}
	return nil, jl.ErrBackendUnavailable
}
func (b *stepProbe) CommitStep(context.Context, jl.StepProof, string, json.RawMessage, string) error {
	b.commits++
	return jl.ErrBackendUnavailable
}

func stepCapabilities(s *scenario) {
	p := &stepProbe{Backend: s.Store}
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	s.runStepHandler(p, func(context.Context, *jl.Job) error { return nil })
	s.want(p.loads == 0 && p.commits == 0 && s.StepCount(id) == 0 && s.job(id).Status == jl.JobStatusCompleted, "ordinary handler accessed step store")
	// Embedding only Backend hides both optional capabilities.
	legacy := struct{ jl.Backend }{s.Peer}
	for _, store := range []jl.Backend{p, legacy} {
		id = s.enqueue(jl.EnqueueRequest{}).Job.ID
		called := false
		s.runStepHandler(store, func(ctx context.Context, j *jl.Job) error {
			_, err := jl.Step(ctx, "x@v1", func(context.Context) (int, error) { called = true; return 1, nil })
			s.code(err, "backend_unavailable")
			return nil
		})
		s.want(!called && s.job(id).Status == jl.JobStatusCompleted, "missing capability executed user code")
	}
	s.want(p.loads == 1 && p.commits == 0, "unavailable lookup was retried")
	_, err := jl.New(jl.WithBackend(legacy)).ListJobSteps(s.ctx, id)
	s.code(err, "backend_unavailable")
	h := jl.ReadOnlyHTTPHandler(legacy, nil)
	s.dispatchHTTP(h, jl.OpsRead, "jobs/"+id+"/steps", "", 404)

	// Neither ordinary errors nor callback failures are transport markers,
	// even if the application chose the same public code.
	for _, fn := range []jl.JobHandler{
		func(context.Context, *jl.Job) error { return jl.ErrOutcomeUnknown },
		func(ctx context.Context, _ *jl.Job) error {
			_, err := jl.Step(ctx, "work@v1", func(context.Context) (int, error) { return 0, jl.ErrInvalidTransition })
			return err
		},
		func(ctx context.Context, _ *jl.Job) error {
			_, err := jl.Step(ctx, "work@v1", func(context.Context) (int, error) { return 0, jl.ErrBackendUnavailable })
			return err
		},
	} {
		id = s.enqueue(jl.EnqueueRequest{MaxAttempts: 3}).Job.ID
		s.runStepHandler(s.Store, fn)
		s.want(s.job(id).Status == jl.JobStatusRetryWait && s.StepCount(id) == 0, "business retry policy changed")
		_, err = s.Store.CancelJob(s.ctx, id)
		s.check(err)
	}
	for key, want := range map[string]error{"x@v1": jl.ErrBackendUnavailable, "bad@v1": jl.ErrInvalidTransition} {
		id = s.enqueue(jl.EnqueueRequest{}).Job.ID
		l := jl.New(jl.WithBackend(p))
		calls, before := 0, p.loads
		s.check(l.RegisterJob("fetch", func(ctx context.Context, _ *jl.Job) error {
			_, err := jl.Step(ctx, key, func(context.Context) (int, error) { calls++; return 1, nil })
			return fmt.Errorf("lookup: %w", err)
		}))
		n, err := l.RunOnce(s.ctx, "", 1)
		s.want(n == 0 && errors.Is(err, want) && s.job(id).Status == jl.JobStatusRunning &&
			p.loads == before+1 && p.commits == 0 && calls == 0, "lookup failure was silently retried or settled")
	}
}

func stepCancellation(s *scenario) {
	timeout := 300 * time.Millisecond
	store := s.Store.(jl.StepStore)
	id := s.enqueue(jl.EnqueueRequest{ExecutionTimeout: &timeout, MaxAttempts: 1}).Job.ID
	c := s.claim("a", 1, id)[0]
	s.check(s.Store.Heartbeat(s.ctx, id, c.Attempt.ID, c.Job.FencingToken, 10*time.Second, ""))
	s.at(*c.Attempt.ExecutionDeadline)
	s.code(store.CommitStep(s.ctx, c.StepProof(), "x@v1", json.RawMessage("0"), ""), "fencing_mismatch")
	s.timeline(id, true, 0)
	_, err := s.Peer.RescueExpiredLeases(s.ctx)
	s.check(err)
	id = s.enqueue(jl.EnqueueRequest{}).Job.ID
	c = s.claim("a", 1, id)[0]
	_, err = s.Peer.CancelJob(s.ctx, id)
	s.check(err)
	s.code(store.CommitStep(s.ctx, c.StepProof(), "x@v1", json.RawMessage("0"), ""), "fencing_mismatch")
	s.timeline(id, true, 0)
	id = s.enqueue(jl.EnqueueRequest{}).Job.ID
	var detached context.Context
	s.runStepHandler(s.Store, func(ctx context.Context, j *jl.Job) error {
		detached = context.WithoutCancel(ctx)
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		_, err := jl.Step(child, "x@v1", func(context.Context) (int, error) { cancel(); return 0, nil })
		s.want(errors.Is(err, context.Canceled), "cancelled callback submitted its result")
		s.timeline(id, true, 0)
		_, err = jl.Step(ctx, "x@v1", func(context.Context) (int, error) { return 1, nil })
		s.check(err)
		return nil
	})
	called := false
	_, err = jl.Step(detached, "late@v1", func(context.Context) (int, error) { called = true; return 1, nil })
	s.want(err != nil && !called && s.job(id).Status == jl.JobStatusCompleted, "escaped handler remained active")
	s.timeline(id, true, 1)
}
