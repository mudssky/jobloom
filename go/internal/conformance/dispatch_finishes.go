package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

const brief = `{"format":"brief"}`
const large = 9007199254740992

func finishRequest() jl.SubmitRunRequest {
	return jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{ItemKey: "x"}}, OnFinish: &jl.RunFinishPolicy{Target: jl.DispatchTarget{Queue: "reports", JobType: "summarize", Payload: json.RawMessage(brief)}}}
}

func (s *scenario) submitFinish(r jl.SubmitRunRequest) jl.Run {
	s.Helper()
	run, err := dispatcher(s.Store).SubmitRun(s.ctx, r)
	s.check(err)
	s.want(run.TerminalGeneration == 0 && len(s.finishes(run.ID).Finishes) == 0, "Run generated a finish on admission")
	return run
}

func (s *scenario) finishes(id string) jl.RunFinishHistory {
	s.Helper()
	v, err := s.Peer.(jl.DispatchReader).ListRunFinishes(s.ctx, id)
	s.check(err)
	return v
}

func (s *scenario) oneClaim(q string) jl.ClaimedJob {
	s.Helper()
	rows := s.reserve(q, 1, time.Minute)
	s.want(len(rows) == 1, "expected a claim on "+q)
	return rows[0]
}

func (s *scenario) checkEnvelope(f jl.RunFinish, job jl.Job, input string) {
	s.Helper()
	s.want(job.ID == f.JobID && job.Queue == "reports" && job.JobType == "summarize" && job.RunID == "" && job.MaxAttempts == 3 && job.SubmissionID == "" && job.DedupKey == "", "wrong independent finish Job")
	var actual, expected map[string]any
	decode := func(raw []byte, v *map[string]any) {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		s.check(dec.Decode(v))
	}
	decode(job.Payload, &actual)
	body, err := json.Marshal(map[string]any{"input": json.RawMessage(input), "run": map[string]any{
		"run_id": f.RunID, "terminal_generation": strconv.FormatInt(f.TerminalGeneration, 10), "status": f.Status, "total_items": f.TotalItems,
		"completed_items": f.CompletedItems, "failed_items": f.FailedItems, "cancelled_items": f.CancelledItems, "finished_at_ms": f.FinishedAt.UnixMilli()}})
	s.check(err)
	decode(body, &expected)
	s.want(reflect.DeepEqual(actual, expected), "finish envelope differs from frozen snapshot")
}

func (s *scenario) assertFinish(runID string, generation int64, status jl.RunStatus, outcome jl.DispatchOutcome) jl.RunFinish {
	s.Helper()
	h := s.finishes(runID)
	s.want(int64(len(h.Finishes)) == min(generation, 16) && h.Truncated == (generation > 16), "incorrect retained generation count")
	f := h.Finishes[0]
	r, err := s.Peer.GetRun(s.ctx, runID)
	s.check(err)
	s.want(f.RunID == runID && f.Status == status && r.Status == status && f.Outcome == outcome && f.TerminalGeneration == generation &&
		r.TerminalGeneration == generation && r.FinishedAt != nil && f.FinishedAt.Equal(*r.FinishedAt) && r.RunningItems == 0 && r.TotalItems == f.TotalItems &&
		f.TotalItems == f.CompletedItems+f.FailedItems+f.CancelledItems && r.CompletedItems == f.CompletedItems && r.FailedItems == f.FailedItems &&
		r.CancelledItems == f.CancelledItems, "inconsistent terminal projection")
	if f.Outcome == jl.DispatchEnqueued {
		s.want(f.JobID != "" && f.JobStatus == jl.JobStatusPending, "missing pending finish target")
		s.checkEnvelope(f, s.job(f.JobID), brief)
	} else {
		s.want(f.JobID == "" && f.JobStatus == "", "skipped target admitted")
	}
	return f
}

func finishRace(s *scenario) {
	req := finishRequest()
	req.RunConcurrency = 2
	req.Items[0].Priority = 1
	req.Items = append(req.Items, jl.SubmitRunItem{ItemKey: "y"})
	r := s.submitFinish(req)
	req.OnFinish.Target.Payload[0] = '!'
	first := s.oneClaim("default")
	second, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "b", Limit: 1, LeaseDuration: time.Minute})
	s.check(err)
	s.want(len(second) == 1 && first.Job.ItemKey == "x" && second[0].Job.ItemKey == "y", "member order")
	x, y := first, second[0]
	var ea, eb error
	race(func() { _, ea = s.Store.Complete(s.ctx, x.Job.ID, x.Attempt.ID, x.Job.FencingToken, nil) }, func() { _, eb = s.Peer.Complete(s.ctx, y.Job.ID, y.Attempt.ID, y.Job.FencingToken, nil) })
	s.check(ea)
	s.check(eb)
	_, err = s.Store.Complete(s.ctx, x.Job.ID, x.Attempt.ID, x.Job.FencingToken, nil)
	s.code(err, "fencing_mismatch")
	f := s.assertFinish(r.ID, 1, jl.RunStatusCompleted, jl.DispatchEnqueued)
	report := s.oneClaim("reports")
	s.checkEnvelope(f, report.Job, brief)
	s.fail(report, nil)
	h := s.finishes(r.ID)
	s.want(len(h.Finishes) == 1 && h.Finishes[0].JobStatus == jl.JobStatusDead && s.state(r.ID).Status == jl.RunStatusCompleted, "report failure propagated to original Run")
	s.totals(3, 1)
	checkDispatchBoundaries(s)
}

func checkDispatchBoundaries(s *scenario) {
	req := finishRequest()
	app := dispatcher(s.Store)
	_, err := jl.New(jl.WithBackend(s.Store)).SubmitRun(s.ctx, req)
	s.code(err, "forbidden")
	_, err = dispatcher(struct{ jl.Backend }{s.Store}).SubmitRun(s.ctx, req)
	s.code(err, "backend_unavailable")
	for _, when := range [][]jl.RunStatus{{}, {jl.RunStatusPending}, {jl.RunStatusFailed, jl.RunStatusFailed}} {
		req.OnFinish.When = when
		_, err = app.SubmitRun(s.ctx, req)
		s.code(err, "invalid_argument")
	}
	req.OnFinish.When = nil
	req.OnFinish.Target.DedupKey = "unsupported"
	_, err = app.SubmitRun(s.ctx, req)
	s.code(err, "invalid_argument")
	req.OnFinish.Target.DedupKey = ""
	size := 16 << 10
	payload := func(n int) json.RawMessage {
		prefix := `{"name":"中","id":9007199254740993,"extra":"`
		return json.RawMessage(prefix + strings.Repeat("z", n-len(prefix)-2) + `"}`)
	}
	d := declaration("size")
	d.Target.Payload = payload(size + 1)
	_, err = app.DeclareSchedule(s.ctx, d)
	s.code(err, "invalid_argument")
	req.OnFinish.Target.Payload = d.Target.Payload
	_, err = app.SubmitRun(s.ctx, req)
	s.code(err, "invalid_argument")
	s.totals(3, 1)
	d.Target.Payload = payload(size)
	d.Target.ConcurrencyKey = "delivery-limit"
	_, err = app.DeclareSchedule(s.ctx, d)
	s.check(err)
	v, err := app.DispatchScheduleNow(s.ctx, d.Definition.ID, 1, intentA)
	s.check(err)
	job := s.job(v.JobID)
	s.want(job.ConcurrencyKey == "delivery-limit" && bytes.Contains(job.Payload, []byte("9007199254740993")), "schedule payload lost precision or resource key")
	req.OnFinish.Target.Payload = d.Target.Payload
	req.OnFinish.Target.ConcurrencyKey = "finish-limit"
	r := s.submitFinish(req)
	s.complete(s.oneClaim("default"))
	h := s.finishes(r.ID)
	s.want(len(h.Finishes) == 1, "missing exact-size finish")
	report := s.job(h.Finishes[0].JobID)
	s.want(report.ConcurrencyKey == "finish-limit", "finish resource key lost")
	s.checkEnvelope(h.Finishes[0], report, string(d.Target.Payload))
}

func reopenedFinish(s *scenario) {
	r := s.submitFinish(finishRequest())
	first := s.oneClaim("default")
	s.fail(first, nil)
	f1 := s.assertFinish(r.ID, 1, jl.RunStatusFailed, jl.DispatchEnqueued)
	subset, err := s.Peer.RerunFailed(s.ctx, r.ID, "subset")
	s.check(err)
	copy, err := s.Peer.CloneRun(s.ctx, r.ID, "copy")
	s.check(err)
	for _, id := range []string{subset.ID, copy.ID} {
		_, err = s.Store.CancelRun(s.ctx, id)
		s.check(err)
		s.want(len(s.finishes(id).Finishes) == 0 && s.state(id).TerminalGeneration == 0, "child inherited finish target")
	}
	_, err = s.Store.RetryDeadJob(s.ctx, first.Job.ID)
	s.check(err)
	open := s.state(r.ID)
	s.want(open.TerminalGeneration == 1 && open.Status == jl.RunStatusRunning && open.FinishedAt == nil && s.finishes(r.ID).Finishes[0] == f1, "retry changed previous generation")
	second := s.oneClaim("default")
	s.want(second.Job.ID == first.Job.ID && second.Job.FencingToken == 2, "wrong reopened member")
	s.complete(second)
	f2 := s.assertFinish(r.ID, 2, jl.RunStatusCompleted, jl.DispatchEnqueued)
	s.want(f1.JobID != f2.JobID && s.finishes(r.ID).Finishes[1] == f1, "prior generation overwritten")
	s.totals(5, 3)
}

func cancelFinish(s *scenario) {
	count := 0
	for _, order := range []string{"cancel", "complete", "race"} {
		req := finishRequest()
		req.OnFinish.When = []jl.RunStatus{jl.RunStatusCancelled}
		r := s.submitFinish(req)
		req.OnFinish.When[0] = jl.RunStatusCompleted
		c := s.oneClaim("default")
		var ea, eb error
		complete := func() { _, ea = s.Store.Complete(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil) }
		cancel := func() { _, eb = s.Peer.CancelRun(s.ctx, r.ID) }
		switch order {
		case "complete":
			complete()
			cancel()
		case "cancel":
			cancel()
			complete()
		default:
			race(complete, cancel)
		}
		if ea == nil {
			s.code(eb, "invalid_state_transition")
			s.assertFinish(r.ID, 1, jl.RunStatusCompleted, jl.DispatchSkipped)
		} else {
			s.check(eb)
			s.code(ea, "fencing_mismatch")
			s.assertFinish(r.ID, 1, jl.RunStatusCancelled, jl.DispatchEnqueued)
			count++
		}
	}
	s.totals(3+count, 3)
	req := finishRequest()
	req.RunConcurrency = 2
	req.Items = []jl.SubmitRunItem{{ItemKey: "x"}, {ItemKey: "y"}, {ItemKey: "z"}}
	r := s.submitFinish(req)
	s.want(len(s.reserve("default", 2, time.Minute)) == 2, "missing two active members")
	_, err := s.Peer.CancelRun(s.ctx, r.ID)
	s.check(err)
	f := s.assertFinish(r.ID, 1, jl.RunStatusCancelled, jl.DispatchEnqueued)
	s.want(f.CancelledItems == 3, "partial cancellation generated a finish")
	s.totals(7+count, 4)
}

func maintenanceFinish(s *scenario) {
	req := finishRequest()
	until := s.now().Add(300 * time.Millisecond)
	req.Items = []jl.SubmitRunItem{{ItemKey: "x", Priority: 2}, {ItemKey: "y", ExpiresAt: &until}}
	mixed := s.submitFinish(req)
	s.complete(s.oneClaim("default"))
	_, err := s.Store.PauseRun(s.ctx, mixed.ID)
	s.check(err)
	req = finishRequest()
	timeout := 150 * time.Millisecond
	req.MaxAttempts = 1
	req.Items[0].ExecutionTimeout = &timeout
	lost := s.submitFinish(req)
	stale := s.oneClaim("default")
	single := s.submitFinish(finishRequest())
	_, err = s.Store.CancelJob(s.ctx, s.items(single.ID)["x"].ID)
	s.check(err)
	s.at(maxInstant(until, stale.Attempt.StartedAt.Add(timeout)))
	n, err := s.Peer.(jl.JobExpirer).ExpireJobs(s.ctx, 1)
	s.check(err)
	rescued, err := s.Peer.RescueExpiredLeases(s.ctx)
	s.check(err)
	s.want(n == 1 && len(rescued) == 1 && rescued[0] == stale.Job.ID, "expiry or timeout not settled")
	_, err = s.Store.Complete(s.ctx, stale.Job.ID, stale.Attempt.ID, stale.Job.FencingToken, nil)
	s.code(err, "fencing_mismatch")
	n, err = s.Peer.(jl.JobExpirer).ExpireJobs(s.ctx, 0)
	s.check(err)
	rescued, err = s.Peer.RescueExpiredLeases(s.ctx)
	s.check(err)
	s.want(n == 0 && len(rescued) == 0, "maintenance redelivered")
	s.assertFinish(mixed.ID, 1, jl.RunStatusPartialFailed, jl.DispatchEnqueued)
	s.assertFinish(lost.ID, 1, jl.RunStatusFailed, jl.DispatchEnqueued)
	f := s.assertFinish(single.ID, 1, jl.RunStatusFailed, jl.DispatchEnqueued)
	s.want(f.CancelledItems == 1 && f.FailedItems == 0, "member cancellation confused with whole Run")
	s.totals(7, 3)
	req = finishRequest()
	req.MaxAttempts = 1
	exhausted := s.submitFinish(req)
	when := s.now().Add(time.Second)
	s.fail(s.oneClaim("default"), &when)
	s.assertFinish(exhausted.ID, 1, jl.RunStatusFailed, jl.DispatchEnqueued)
	req.Items[0].CacheKey = "cached"
	cached := s.submitFinish(req)
	s.check(s.Store.(jl.CacheStore).CacheSet(s.ctx, "cached", json.RawMessage(`{"cached":true}`), nil))
	app := jl.New(jl.WithBackend(s.Peer))
	calls := 0
	s.check(app.RegisterJob("fetch", func(context.Context, *jl.Job) error { calls++; return nil }, jl.WithCache(jl.CachePolicy{TTL: time.Minute})))
	n, err = app.RunOnce(s.ctx, "default", 1)
	s.check(err)
	s.want(n == 1 && calls == 0, "expected cached settlement")
	s.assertFinish(cached.ID, 1, jl.RunStatusCompleted, jl.DispatchEnqueued)
	req = finishRequest()
	req.Items[0].DedupKey = "owner"
	bound := s.submitFinish(req)
	x := s.items(bound.ID)["x"]
	_, err = s.controls().CancelByDedupKey(s.ctx, x.Queue, x.DedupKey, x.ID, x.FencingToken)
	s.check(err)
	s.assertFinish(bound.ID, 1, jl.RunStatusFailed, jl.DispatchEnqueued)
}

func maxInstant(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Establish a real prior terminal edge, remove only its target, then
// install a consistent test-only generation window on the reopened parent.
func (s *scenario) largeRun() jl.Run {
	s.Helper()
	r := s.submitFinish(finishRequest())
	c := s.oneClaim("default")
	s.fail(c, nil)
	f := s.assertFinish(r.ID, 1, jl.RunStatusFailed, jl.DispatchEnqueued)
	_, err := s.Store.CancelJob(s.ctx, f.JobID)
	s.check(err)
	s.at(s.now().Add(2 * time.Millisecond))
	report, err := s.Peer.(jl.RetentionStore).Cleanup(s.ctx, jl.RetentionPolicy{Jobs: time.Millisecond})
	s.check(err)
	prior := s.finishes(r.ID).Finishes[0]
	s.want(report.Jobs == 1 && report.Runs == 0 && prior.JobID == f.JobID && prior.JobStatus == "", "target cleanup erased source association")
	_, err = s.Store.RetryDeadJob(s.ctx, c.Job.ID)
	s.check(err)
	s.seedHistory(r.ID, large)
	before := s.finishes(r.ID)
	s.want(before.Truncated && len(before.Finishes) == 16 && before.Finishes[0].TerminalGeneration == large && before.Finishes[15].TerminalGeneration == large-15, "inconsistent seeded history")
	return r
}

func generationRetention(s *scenario) {
	r := s.largeRun()
	s.complete(s.oneClaim("default"))
	f := s.assertFinish(r.ID, large+1, jl.RunStatusCompleted, jl.DispatchEnqueued)
	h := s.finishes(r.ID)
	s.want(h.Finishes[15].TerminalGeneration == large-14, "large generation window was rounded")
	s.at(s.now().Add(2 * time.Millisecond))
	rep, err := s.Store.(jl.RetentionStore).Cleanup(s.ctx, jl.RetentionPolicy{Jobs: time.Millisecond, Limit: 1})
	s.check(err)
	s.want(rep.Jobs == 1 && rep.Runs == 1, "source cleanup removed independent Job")
	_, err = s.Peer.GetRun(s.ctx, r.ID)
	s.code(err, "not_found")
	_, err = s.Peer.(jl.DispatchReader).ListRunFinishes(s.ctx, r.ID)
	s.code(err, "not_found")
	report := s.oneClaim("reports")
	s.checkEnvelope(f, report.Job, brief)
	s.complete(report)
	s.totals(1, 0)
	r = s.submitFinish(finishRequest())
	seen := map[string]bool{}
	var x string
	for generation := int64(1); generation <= 17; generation++ {
		if generation > 1 {
			_, err = s.Peer.RetryDeadJob(s.ctx, x)
			s.check(err)
		}
		member := s.oneClaim("default")
		x = member.Job.ID
		s.fail(member, nil)
		f := s.assertFinish(r.ID, generation, jl.RunStatusFailed, jl.DispatchEnqueued)
		s.want(!seen[f.JobID], "identical target ID across generations")
		seen[f.JobID] = true
	}
	s.want(s.finishes(r.ID).Finishes[15].TerminalGeneration == 2 && len(s.reserve("reports", 20, time.Minute)) == 17, "trimming removed active finish Jobs")
	s.seedHistory(r.ID, math.MaxInt64)
	_, err = s.Peer.RetryDeadJob(s.ctx, x)
	s.code(err, "invalid_state_transition")
	s.want(s.state(r.ID).TerminalGeneration == math.MaxInt64 && s.job(x).Status == jl.JobStatusDead, "overflow reopened source")
}
