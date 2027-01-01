// Package conformance exercises v1 invariants through the public Go store API.
// Persistent backend tests can supply an isolated database or key prefix and
// independent connections per case. No implementation type is assumed.
package conformance

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
)

// Fixture owns a fresh namespace per subtest. Peer may use an independent
// connection to the same authority. AdvanceTo is for deterministic clocks only;
// live tests wait on the server clock, never a client-supplied write timestamp.
type Fixture struct {
	DispatchSeed
	Store        jl.Backend
	Peer         jl.Backend
	AdvanceTo    func(time.Time)
	SeedToken    func(id string, token int64)
	StepCount    func(id string) int
	ObserveClaim func() func() claimstats.Counts
}

// Factory must register cleanup with t.Cleanup before returning.
type Factory func(t *testing.T) Fixture

type scenario struct {
	*testing.T
	Fixture
	ctx context.Context
}

// RunBackendConformance runs the shared storage cases in the v1 coverage matrix.
func RunBackendConformance(t *testing.T, factory Factory) {
	for _, tc := range []struct {
		name string
		run  func(*scenario)
	}{
		{"C01", basic}, {"C02", priority}, {"C03", dedup}, {"C04", bump}, {"C05", delayed},
		{"C07", replay}, {"C08", rescue}, {"C09", stale}, {"C10", pause}, {"C11", children},
		{"C12", cancel}, {"C13", occurrence}, {"C14", manual}, {"C17", expired},
		{"C18", renewRace}, {"C19", capacity}, {"C20", cancelRace}, {"C21", activeKeys},
		{"C23", scheduleRecovery},
		{"C31", workerRegistryLifecycle}, {"C32", sharedConcurrencyKeyCap},
		{"C33", sharedConcurrencyMinInterval}, {"C34", handlerPhaseAndCustomErrorCode},
		{"C35", layeredConfig}, {"C36", configSchema}, {"C37", runtimeLimit}, {"C38", runtimeDefaults},
		{"C39", handlerPhaseBoundaries},
		{"C40_queue_and_type_intersection", pauseIntersection},
		{"C41_pause_claim_serialization", pauseClaimRace},
		{"C43_resource_limit_replacement", replaceLimits},
		{"C44_explicit_cooldown", explicitCooldown},
		{"C45_attempt_deadline", attemptDeadline},
		{"C46_expiry_without_consumers", expiryPass},
		{"C47_running_expiry", runningExpiry},
		{"C48_conditional_key_cancel", keyCancel},
		{"C49_dead_preview", deadPreview},
		{"C50_confirmed_dead_replay", confirmedReplay},
		{"C51_governance_permissions", governancePermissions},
		{"C52_offline_worker_retention", workerRetention},
		{"C57_enqueue_schedule_competition", enqueueCompetition},
		{"C58_idle_leader_and_expired_dispatch", idleLeader},
		{"C59_manual_delivery_identity", manualIdentity},
		{"C60_delivery_dedup_binding", deliveryDedup},
		{"C61_retire_recreate_and_stale_tick", retireRace},
		{"C62_callback_retirement_fence", retireCallback},
		{"C63_due_cursor_ties_and_ineligible_page", dueCursor},
		{"C64_heterogeneous_callbacks_and_target_policy", mixedDispatch},
		{"C65_two_last_members_one_finish", finishRace},
		{"C66_reopened_run_new_generation", reopenedFinish},
		{"C67_cancel_versus_last_completion", cancelFinish},
		{"C68_expiry_rescue_and_member_cancel", maintenanceFinish},
		{"C69_finish_retention_and_large_generation", generationRetention},
		{"C72_shared_queue_tickets", sharedQueueTickets},
		{"C73_dispatch_permissions_and_revisions", dispatchPermissions},
		{"C74_delivery_and_finish_views", deliveryViews},
		{"C77_step_lazy_retry_and_version", stepRetry},
		{"C78_step_portable_codec", stepCodec},
		{"C79_step_takeover_fences_old_owner", stepTakeover},
		{"C80_step_capacity_race", stepCapacity},
		{"C81_step_same_key_and_recursion", stepConcurrency},
		{"C82_step_replay_and_new_job_isolation", stepIsolation},
		{"C83_step_cleanup_and_replay", stepCleanup},
		{"C84_step_read_only_projection", stepProjection},
		{"C85_step_capability_and_plain_fast_path", stepCapabilities},
		{"C86_step_execution_cutoff_and_cancel", stepCancellation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := factory(t)
			if f.Peer == nil {
				f.Peer = f.Store
			}
			tc.run(&scenario{t, f, t.Context()})
		})
	}
	t.Run("C42_bounded_key_progress", func(t *testing.T) { claimWindows(t, factory) })
	t.Run("C70_queue_priority_and_distribution", func(t *testing.T) { queueDistribution(t, factory) })
	t.Run("C71_queue_holes_and_faults", func(t *testing.T) { queueHoles(t, factory) })

}

func (s *scenario) check(err error) {
	s.Helper()
	if err != nil {
		s.Fatal(err)
	}
}

func (s *scenario) want(v bool, what string) {
	s.Helper()
	if !v {
		s.Fatal(what)
	}
}

func (s *scenario) code(err error, want string) {
	s.Helper()
	if !jl.IsCode(err, want) {
		s.Fatalf("got error %v, want %s", err, want)
	}
}

func (s *scenario) now() time.Time {
	t, err := s.Store.Now(s.ctx)
	s.check(err)
	return t
}

func (s *scenario) at(t time.Time) {
	s.Helper()
	if s.AdvanceTo != nil {
		s.AdvanceTo(t)
		return
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if delta := t.Sub(s.now()); delta <= 0 {
			return
		} else {
			time.Sleep(min(delta, 50*time.Millisecond))
		}
		if time.Now().After(deadline) {
			s.Fatal("authority clock did not reach fixture target")
		}
	}
}

func (s *scenario) enqueue(r jl.EnqueueRequest) jl.EnqueueOutcome {
	s.Helper()
	if r.JobType == "" {
		r.JobType = "fetch"
	}
	out, err := s.Store.Enqueue(s.ctx, r)
	s.check(err)
	return out
}

func (s *scenario) job(id string) jl.Job {
	s.Helper()
	j, err := s.Store.GetJob(s.ctx, id)
	s.check(err)
	return j
}

func (s *scenario) attempts(id string) []jl.Attempt {
	s.Helper()
	all, err := s.Store.ListAttempts(s.ctx, id, jl.Page{})
	s.check(err)
	slices.SortFunc(all, func(a, b jl.Attempt) int {
		if a.AttemptNo < b.AttemptNo {
			return -1
		}
		if a.AttemptNo > b.AttemptNo {
			return 1
		}
		return 0
	})
	return all
}

func (s *scenario) statuses(id string, want ...jl.AttemptStatus) {
	s.Helper()
	records := s.attempts(id)
	got := make([]jl.AttemptStatus, len(records))
	for i, a := range records {
		got[i] = a.Status
	}
	if !slices.Equal(got, want) {
		s.Fatalf("attempts %v, want %v", got, want)
	}
}

func (s *scenario) claim(worker string, limit int, expected ...string) []jl.ClaimedJob {
	s.Helper()
	store := s.Store
	if worker == "b" {
		store = s.Peer
	}
	all, err := store.Claim(s.ctx, jl.ClaimRequest{WorkerID: worker, Limit: limit, LeaseDuration: time.Second})
	s.check(err)
	got := make([]string, len(all))
	for i, c := range all {
		got[i] = c.Job.ID
	}
	if !slices.Equal(got, expected) {
		s.Fatalf("claim %q got %v, want %v", worker, got, expected)
	}
	return all
}

func (s *scenario) complete(c jl.ClaimedJob) jl.Job {
	s.Helper()
	j, err := s.Store.Complete(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil)
	s.check(err)
	return j
}

func (s *scenario) fail(c jl.ClaimedJob, at *time.Time) jl.Job {
	s.Helper()
	j, err := s.Store.FailOrRetry(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "test", "failure", at)
	s.check(err)
	return j
}

func (s *scenario) run(req jl.SubmitRunRequest) jl.Run {
	s.Helper()
	if req.TaskType == "" {
		req.TaskType = "fetch"
	}
	r, err := s.Store.SubmitRun(s.ctx, req)
	s.check(err)
	return r
}

func (s *scenario) state(id string) jl.Run {
	s.Helper()
	r, err := s.Store.GetRun(s.ctx, id)
	s.check(err)
	return r
}

func (s *scenario) items(id string) map[string]jl.Job {
	s.Helper()
	jobs, err := s.Store.ListJobs(s.ctx, jl.JobFilter{RunID: id})
	s.check(err)
	out := make(map[string]jl.Job, len(jobs))
	for _, j := range jobs {
		out[j.ItemKey] = j
	}
	s.want(len(out) == len(jobs), "unexpected duplicate item")
	return out
}

func (s *scenario) pair() (jl.Run, jl.Job, jl.Job) {
	r := s.run(jl.SubmitRunRequest{Items: []jl.SubmitRunItem{{ItemKey: "x", Priority: 10}, {ItemKey: "y"}}})
	items := s.items(r.ID)
	return r, items["x"], items["y"]
}

func (s *scenario) totals(jobs, runs int) {
	s.Helper()
	js, err := s.Store.ListJobs(s.ctx, jl.JobFilter{})
	s.check(err)
	rs, err := s.Store.ListRuns(s.ctx, jl.RunFilter{})
	s.check(err)
	s.want(len(js) == jobs && len(rs) == runs, "unexpected job/run count")
}

func race(a, b func()) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, f := range []func(){a, b} {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; f() }()
	}
	close(start)
	wg.Wait()
}

func basic(s *scenario) {
	out := s.enqueue(jl.EnqueueRequest{})
	s.want(!out.Deduplicated && out.Job.Status == jl.JobStatusPending, "unexpected admission")
	c := s.claim("a", 1, out.Job.ID)[0]
	s.want(c.Job.FencingToken == 1 && c.Attempt.FencingToken == 1, "first token")
	t := s.now()
	if s.AdvanceTo != nil {
		s.at(t.Add(100 * time.Millisecond))
	}
	s.check(s.Store.Heartbeat(s.ctx, c.Job.ID, c.Attempt.ID, 1, time.Second, "reading"))
	if s.AdvanceTo != nil {
		s.at(t.Add(200 * time.Millisecond))
	}
	result := json.RawMessage(`{"count":1}`)
	_, err := s.Store.Complete(s.ctx, c.Job.ID, c.Attempt.ID, 1, result)
	s.check(err)
	j := s.job(c.Job.ID)
	s.want(j.Status == jl.JobStatusCompleted && j.Attempts == 1 && j.ActiveAttemptID == "" && j.LockedBy == "" && j.LockedUntil == nil, "uncleared job lease")
	s.statuses(j.ID, jl.AttemptStatusCompleted)
	a := s.attempts(j.ID)[0]
	s.want(a.ID == c.Attempt.ID && a.AttemptNo == 1 && a.Phase == "reading" && a.WorkerID == "a" && a.FinishedAt != nil, "attempt mismatch")
	if s.AdvanceTo != nil {
		s.want(a.FinishedAt.Equal(t.Add(200*time.Millisecond)), "attempt completion clock")
	}
	for _, raw := range []json.RawMessage{j.Result, a.Result} {
		var v struct{ Count int }
		s.check(json.Unmarshal(raw, &v))
		s.want(v.Count == 1, "completion did not persist result")
	}
}

func priority(s *scenario) {
	t := s.now().Add(-2 * time.Millisecond)
	add := func(p jl.Priority, at time.Time) string {
		return s.enqueue(jl.EnqueueRequest{Priority: p, RunAt: at}).Job.ID
	}
	l, n, h, u := add(-10, t), add(0, t), add(10, t), add(100, t)
	late := add(1000, t.Add(time.Millisecond))
	a, b := add(1000, t), add(1000, t)
	s.claim("a", 7, min(a, b), max(a, b), late, u, h, n, l)
	for _, id := range []string{a, b, late, u, h, n, l} {
		s.statuses(id, jl.AttemptStatusRunning)
	}
}

func dedup(s *scenario) {
	r := jl.EnqueueRequest{DedupKey: "k", Payload: json.RawMessage(`{"n":1}`)}
	j := s.enqueue(r).Job
	r.Payload = json.RawMessage(`{"n":2}`)
	out := s.enqueue(r)
	s.want(out.Job.ID == j.ID && out.Deduplicated && !out.PriorityBumped, "pending dedup")
	first := s.claim("a", 1, j.ID)[0]
	r.Priority = 100
	out = s.enqueue(r)
	s.want(out.Job.ID == j.ID && out.Deduplicated && !out.PriorityBumped, "running dedup")
	r.Queue = "archive"
	other := s.enqueue(r)
	s.want(!other.Deduplicated && other.Job.Status == jl.JobStatusPending, "different queue")
	s.totals(2, 0)
	got := s.job(j.ID)
	var v struct{ N int }
	s.check(json.Unmarshal(got.Payload, &v))
	s.want(got.Status == jl.JobStatusRunning && got.ActiveAttemptID == first.Attempt.ID && got.Priority == 0 && v.N == 1, "running job changed")
}

func bump(s *scenario) {
	t := s.now()
	j := s.enqueue(jl.EnqueueRequest{DedupKey: "k", Priority: -10, RunAt: t.Add(5 * time.Second)}).Job
	n := s.enqueue(jl.EnqueueRequest{}).Job
	b := s.enqueue(jl.EnqueueRequest{DedupKey: "k", Priority: 10, RunAt: t})
	s.want(b.Job.ID == j.ID && b.Deduplicated && b.PriorityBumped && b.Job.RunAt.Equal(t), "no pending bump")
	c := s.claim("a", 1, j.ID)[0]
	at := s.now().Add(500 * time.Millisecond)
	s.fail(c, &at)
	b = s.enqueue(jl.EnqueueRequest{DedupKey: "k", Priority: 100})
	s.want(b.Job.ID == j.ID && b.PriorityBumped && b.Job.RunAt.Equal(at), "priority bypassed retry deadline")
	if s.AdvanceTo != nil {
		s.at(at.Add(-time.Millisecond))
	}
	s.claim("a", 2, n.ID)
	s.at(at)
	got := s.claim("a", 1, j.ID)[0].Job
	s.want(got.Priority == 100 && got.Status == jl.JobStatusRunning && got.Attempts == 2, "retry state")
	s.totals(2, 0)
}

func delayed(s *scenario) {
	due := s.now().Add(time.Second)
	j := s.enqueue(jl.EnqueueRequest{RunAt: due}).Job
	if s.AdvanceTo != nil {
		s.at(due.Add(-time.Millisecond))
	}
	s.claim("a", 1)
	s.at(due)
	c := s.claim("a", 1, j.ID)[0]
	s.want(c.Job.Status == jl.JobStatusRunning && c.Job.Attempts == 1, "delayed claim")
	s.statuses(j.ID, jl.AttemptStatusRunning)
}

func replay(s *scenario) {
	r := s.run(jl.SubmitRunRequest{MaxAttempts: 1, Items: []jl.SubmitRunItem{{ItemKey: "j"}}})
	j := s.items(r.ID)["j"]
	first := s.claim("a", 1, j.ID)[0]
	s.want(s.fail(first, nil).Status == jl.JobStatusDead && s.state(r.ID).Status == jl.RunStatusFailed, "parent should fail")
	j, err := s.Store.RetryDeadJob(s.ctx, j.ID)
	s.check(err)
	r = s.state(r.ID)
	s.want(j.Status == jl.JobStatusPending && j.Attempts == 0 && r.Status == jl.RunStatusRunning && r.FinishedAt == nil, "parent not reopened")
	second := s.claim("a", 1, j.ID)[0]
	s.want(second.Attempt.AttemptNo == 2 && second.Job.FencingToken == 2 && second.Job.Attempts == 1, "reused attempt number")
	s.want(s.complete(second).Status == jl.JobStatusCompleted, "replay did not complete")
	s.statuses(j.ID, jl.AttemptStatusFailed, jl.AttemptStatusCompleted)
	r = s.state(r.ID)
	s.want(r.Status == jl.RunStatusCompleted && r.CompletedItems == 1 && r.FailedItems == 0, "parent counters after replay")
	stats, err := s.Store.QueueStats(s.ctx)
	s.check(err)
	s.want(len(stats) == 1 && stats[0].Dead == 0, "stale DLQ count")
}

func (s *scenario) rescue(n int) {
	s.Helper()
	ids, err := s.Store.RescueExpiredLeases(s.ctx)
	s.check(err)
	if len(ids) != n {
		s.Fatalf("rescued %d jobs, want %d", len(ids), n)
	}
}

func rescue(s *scenario) {
	j := s.enqueue(jl.EnqueueRequest{MaxAttempts: 2, Priority: 1}).Job
	last := s.enqueue(jl.EnqueueRequest{MaxAttempts: 1}).Job
	claims := s.claim("a", 2, j.ID, last.ID)
	// A real authority may read its clock once per row within the claim.
	// Wait for both leases; on a controlled clock both deadlines coincide.
	deadline := *claims[0].Job.LockedUntil
	if claims[1].Job.LockedUntil.After(deadline) {
		deadline = *claims[1].Job.LockedUntil
	}
	if s.AdvanceTo != nil {
		s.at(deadline.Add(-time.Millisecond))
	}
	s.rescue(0)
	s.at(deadline)
	s.rescue(2)
	s.rescue(0)
	j = s.job(j.ID)
	last = s.job(last.ID)
	s.want(j.Status == jl.JobStatusRetryWait && !j.RunAt.Before(deadline) && j.Attempts == 1 && last.Status == jl.JobStatusDead && last.Attempts == 1, "rescue budget")
	if s.AdvanceTo != nil {
		s.want(j.RunAt.Equal(deadline), "rescue instant")
	}
	s.statuses(j.ID, jl.AttemptStatusLost)
	s.statuses(last.ID, jl.AttemptStatusLost)
	stats, err := s.Store.QueueStats(s.ctx)
	s.check(err)
	s.want(len(stats) == 1 && stats[0].Dead == 1, "rescue DLQ count")
}

func (s *scenario) staleWrites(c jl.ClaimedJob) {
	id, a, token := c.Job.ID, c.Attempt.ID, c.Job.FencingToken
	s.code(s.Store.Heartbeat(s.ctx, id, a, token, time.Minute, "ignored"), "fencing_mismatch")
	when := s.now().Add(time.Second)
	for _, retry := range []*time.Time{nil, &when} {
		_, err := s.Store.FailOrRetry(s.ctx, id, a, token, "bad", "bad", retry)
		s.code(err, "fencing_mismatch")
	}
	_, err := s.Store.Complete(s.ctx, id, a, token, nil)
	s.code(err, "fencing_mismatch")
}

func stale(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	a := s.claim("a", 1, id)[0]
	s.at(*a.Job.LockedUntil)
	s.rescue(1)
	b := s.claim("b", 1, id)[0]
	s.staleWrites(a)
	j := s.job(id)
	s.want(j.Status == jl.JobStatusRunning && j.ActiveAttemptID == b.Attempt.ID && j.FencingToken == 2 && j.Attempts == 2 &&
		j.LockedBy == "b" && j.LockedUntil.Equal(*b.Job.LockedUntil), "stale writer changed new owner")
	s.statuses(id, jl.AttemptStatusLost, jl.AttemptStatusRunning)
}

func expired(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	c := s.claim("a", 1, id)[0]
	s.at(*c.Job.LockedUntil)
	s.staleWrites(c)
	j := s.job(id)
	s.want(j.Status == jl.JobStatusRunning && j.ActiveAttemptID == c.Attempt.ID && j.LockedUntil.Equal(*c.Job.LockedUntil) && j.Attempts == 1, "expired lease revived")
	s.statuses(id, jl.AttemptStatusRunning)
	s.want(s.attempts(id)[0].FinishedAt == nil, "expired attempt prematurely closed")
}

func renewRace(s *scenario) {
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	c := s.claim("a", 1, id)[0]
	heartbeat := func(d time.Duration) error {
		return s.Store.Heartbeat(s.ctx, id, c.Attempt.ID, c.Job.FencingToken, d, "")
	}
	s.at(c.Job.LockedUntil.Add(-100 * time.Millisecond))
	s.check(heartbeat(time.Second))
	renewed := *s.job(id).LockedUntil
	s.want(renewed.After(*c.Job.LockedUntil), "lease not extended")
	if s.AdvanceTo != nil {
		s.want(renewed.Equal(c.Job.LockedUntil.Add(900*time.Millisecond)), "renewal instant")
	}
	s.at(*c.Job.LockedUntil)
	var hb, re error
	var ids []string
	rescue := func() { ids, re = s.Peer.RescueExpiredLeases(s.ctx) }
	race(func() { hb = heartbeat(100 * time.Millisecond) }, rescue)
	s.check(hb)
	s.check(re)
	s.want(len(ids) == 0 && s.job(id).LockedUntil.Equal(renewed), "valid lease shortened or rescued")
	s.at(renewed)
	race(func() { hb = heartbeat(time.Second) }, rescue)
	s.code(hb, "fencing_mismatch")
	s.check(re)
	j := s.job(id)
	s.want(len(ids) == 1 && ids[0] == id && j.Status == jl.JobStatusRetryWait && j.ActiveAttemptID == "" && j.Attempts == 1, "rescue race")
	s.statuses(id, jl.AttemptStatusLost)
}
