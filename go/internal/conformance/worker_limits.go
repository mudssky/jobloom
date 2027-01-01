package conformance

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func intPtr(v int) *int                     { return &v }
func durPtr(v time.Duration) *time.Duration { return &v }

// C31: Worker upsert, heartbeat refresh, filtering, TTL expiry projection,
// explicit deregister and sanitized HTTP Ops /api/v1/workers view.
func workerRegistryLifecycle(s *scenario) {
	ws, ok := s.Store.(jl.WorkerStore)
	if !ok {
		s.Fatal("backend does not implement WorkerStore")
	}
	peer, ok := s.Peer.(jl.WorkerStore)
	if !ok {
		s.Fatal("peer does not implement WorkerStore")
	}

	ttl := 300 * time.Millisecond
	half := 150 * time.Millisecond
	past := 350 * time.Millisecond
	if s.AdvanceTo != nil {
		ttl = time.Second
		half = 500 * time.Millisecond
		past = 1100 * time.Millisecond
	}

	t0 := s.now()
	w1, err := ws.UpsertWorker(s.ctx, jl.WorkerRegistration{
		WorkerID:    "worker_py",
		ServiceName: "ingest",
		Queues:      []string{"bulk"},
		JobTypes:    []string{"crawl.a"},
		Concurrency: 2,
		Metadata:    json.RawMessage(`{"lang":"python","secret":"PRIVATE_META"}`),
		Status:      jl.WorkerStatusOnline,
		TTL:         ttl,
	})
	s.check(err)
	s.want(w1.Status == jl.WorkerStatusOnline && w1.ServiceName == "ingest" && w1.Concurrency == 2, "w1 initial upsert")

	w2, err := peer.UpsertWorker(s.ctx, jl.WorkerRegistration{
		WorkerID:    "worker_ts",
		ServiceName: "ingest",
		Queues:      []string{"interactive"},
		JobTypes:    []string{"crawl.b"},
		Concurrency: 1,
		Status:      jl.WorkerStatusOnline,
		TTL:         ttl,
	})
	s.check(err)
	s.want(w2.Status == jl.WorkerStatusOnline, "w2 initial upsert")

	// Re-upserting must preserve started_at.
	w1Again, err := ws.UpsertWorker(s.ctx, jl.WorkerRegistration{
		WorkerID:    "worker_py",
		ServiceName: "ingest",
		Queues:      []string{"bulk"},
		JobTypes:    []string{"crawl.a"},
		Concurrency: 2,
		Metadata:    json.RawMessage(`{"lang":"python"}`),
		Status:      jl.WorkerStatusOnline,
		TTL:         ttl,
	})
	s.check(err)
	s.want(w1Again.StartedAt.Equal(w1.StartedAt), "upsert must preserve started_at")

	// Refresh w1 at half TTL while letting w2 expire.
	s.at(t0.Add(half))
	hb, err := ws.HeartbeatWorker(s.ctx, jl.WorkerRegistration{WorkerID: "worker_py", TTL: ttl})
	s.check(err)
	s.want(hb.Status == jl.WorkerStatusOnline && hb.StartedAt.Equal(w1.StartedAt), "heartbeat preserves started_at and online status")

	// Heartbeat on missing worker must return not_found.
	_, err = ws.HeartbeatWorker(s.ctx, jl.WorkerRegistration{WorkerID: "missing_worker", TTL: ttl})
	s.code(err, jl.ErrNotFound.Code)

	s.at(t0.Add(past))
	online, err := peer.ListWorkers(s.ctx, jl.WorkerFilter{Status: jl.WorkerStatusOnline})
	s.check(err)
	s.want(len(online) == 1 && online[0].WorkerID == "worker_py", "only w1 should remain online")

	offline, err := peer.ListWorkers(s.ctx, jl.WorkerFilter{Status: jl.WorkerStatusOffline})
	s.check(err)
	s.want(len(offline) == 1 && offline[0].WorkerID == "worker_ts" && offline[0].Status == jl.WorkerStatusOffline, "expired w2 must project as offline")

	byType, err := peer.ListWorkers(s.ctx, jl.WorkerFilter{JobType: "crawl.b"})
	s.check(err)
	s.want(len(byType) == 1 && byType[0].WorkerID == "worker_ts", "job_type filter mismatch")

	// Public Ops HTTP endpoint must filter accurately and never leak metadata_json.
	h := jl.ReadOnlyHTTPHandler(s.Peer, func() jl.HealthSnapshot {
		return jl.HealthSnapshot{ServiceName: "ingest", InstanceID: "ops", BackendMode: s.Peer.Mode(), Leadership: jl.LeadershipSingle, SpecVersion: "v1", Timestamp: s.now()}
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/workers?queue=bulk", nil))
	body := rec.Body.String()
	s.want(rec.Code == 200, "GET /api/v1/workers status 200")
	s.want(strings.Contains(body, `"worker_id":"worker_py"`), "queue=bulk should return worker_py")
	s.want(!strings.Contains(body, "metadata_json") && !strings.Contains(body, "python") && !strings.Contains(body, "PRIVATE_META"), "metadata_json leaked on /api/v1/workers")

	// Explicit deregister marks worker_py offline immediately.
	okDereg, err := ws.DeregisterWorker(s.ctx, "worker_py")
	s.check(err)
	s.want(okDereg, "deregister existing worker should return true")
	okMissing, err := ws.DeregisterWorker(s.ctx, "no_such_worker")
	s.check(err)
	s.want(!okMissing, "deregister missing worker should return false")

	onlineAfter, err := peer.ListWorkers(s.ctx, jl.WorkerFilter{Status: jl.WorkerStatusOnline})
	s.check(err)
	s.want(len(onlineAfter) == 0, "no online workers after deregister")

	all, err := peer.ListWorkers(s.ctx, jl.WorkerFilter{})
	s.check(err)
	s.want(len(all) == 2 && all[0].WorkerID == "worker_py" && all[0].Status == jl.WorkerStatusOffline &&
		all[1].WorkerID == "worker_ts" && all[1].Status == jl.WorkerStatusOffline, "all workers ordered ASC and offline")
}

// C32: Shared concurrency_key enforces cross-worker max_concurrency without
// starving unrelated keys and releases on complete, cancel and lease rescue.
func sharedConcurrencyKeyCap(s *scenario) {
	rlStore, ok := s.Store.(jl.ResourceLimitStore)
	if !ok {
		s.Fatal("backend does not implement ResourceLimitStore")
	}
	peerRL, ok := s.Peer.(jl.ResourceLimitStore)
	if !ok {
		s.Fatal("peer does not implement ResourceLimitStore")
	}

	limit, err := rlStore.SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: "site:a", MaxConcurrency: intPtr(1)})
	s.check(err)
	s.want(limit.ResourceKey == "site:a" && limit.MaxConcurrency != nil && *limit.MaxConcurrency == 1, "set resource limit")

	got, err := peerRL.GetResourceLimit(s.ctx, "site:a")
	s.check(err)
	s.want(got != nil && got.MaxConcurrency != nil && *got.MaxConcurrency == 1, "get resource limit")
	absent, err := peerRL.GetResourceLimit(s.ctx, "site:missing")
	s.check(err)
	s.want(absent == nil, "missing resource limit must return nil")

	listed, err := peerRL.ListResourceLimits(s.ctx)
	s.check(err)
	s.want(len(listed) == 1 && listed[0].ResourceKey == "site:a", "list resource limits")

	a1 := s.enqueue(jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:a", Priority: jl.PriorityHigh}).Job
	a2 := s.enqueue(jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:a", Priority: jl.PriorityHigh}).Job
	b1 := s.enqueue(jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:b", Priority: jl.PriorityNormal}).Job
	s.want(a1.ConcurrencyKey == "site:a" && b1.ConcurrencyKey == "site:b", "concurrency_key persisted")

	c1, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w1", Limit: 1})
	s.check(err)
	s.want(len(c1) == 1 && (c1[0].Job.ID == a1.ID || c1[0].Job.ID == a2.ID), "w1 should claim one of the high-priority site:a jobs")
	secondA := a2.ID
	if c1[0].Job.ID == a2.ID {
		secondA = a1.ID
	}

	// site:a is saturated; w2 must skip the remaining site:a job and claim b1 without starvation.
	c2, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w2", Limit: 1})
	s.check(err)
	s.want(len(c2) == 1 && c2[0].Job.ID == b1.ID, "w2 should claim b1 without starvation")

	// No other keys left; site:a still saturated.
	cEmpty, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w2", Limit: 1})
	s.check(err)
	s.want(len(cEmpty) == 0, "saturated site:a must not be claimed")

	// Completing the first site:a job releases capacity for the second.
	_, err = s.Store.Complete(s.ctx, c1[0].Job.ID, c1[0].Attempt.ID, c1[0].Job.FencingToken, nil)
	s.check(err)
	c3, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w2", Limit: 1})
	s.check(err)
	s.want(len(c3) == 1 && c3[0].Job.ID == secondA, "completing first site:a job releases slot for the second")

	// Cancelling the running site:a job releases capacity for a3.
	a3 := s.enqueue(jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:a"}).Job
	cBlocked, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w1", Limit: 1})
	s.check(err)
	s.want(len(cBlocked) == 0, "a3 blocked while second site:a job is running")
	_, err = s.Store.CancelJob(s.ctx, secondA)
	s.check(err)
	lease := 120 * time.Millisecond
	if s.AdvanceTo != nil {
		lease = time.Second
	}
	tBefore := s.now()
	c4, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w1", Limit: 1, LeaseDuration: lease})
	s.check(err)
	s.want(len(c4) == 1 && c4[0].Job.ID == a3.ID, "cancelling a2 releases site:a for a3")

	// Lease expiry rescue releases capacity so a3 can be re-claimed.
	s.at(tBefore.Add(lease + 50*time.Millisecond))
	rescued, err := s.Store.RescueExpiredLeases(s.ctx)
	s.check(err)
	s.want(len(rescued) >= 1, "expected a3 lease rescue")
	c5, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w2", Limit: 1})
	s.check(err)
	s.want(len(c5) == 1 && c5[0].Job.ID == a3.ID, "rescued job released site:a slot")
	_, err = s.Peer.Complete(s.ctx, c5[0].Job.ID, c5[0].Attempt.ID, c5[0].Job.FencingToken, nil)
	s.check(err)
	_, err = s.Peer.Complete(s.ctx, c2[0].Job.ID, c2[0].Attempt.ID, c2[0].Job.FencingToken, nil)
	s.check(err)

	// SubmitRun, CloneRun and RerunFailed must preserve ConcurrencyKey.
	run, err := s.Store.SubmitRun(s.ctx, jl.SubmitRunRequest{
		TaskType: "fetch", Queue: "runs_q", RunConcurrency: 2,
		Items: []jl.SubmitRunItem{{ConcurrencyKey: "site:a", ItemKey: "k1"}},
	})
	s.check(err)
	runJobs, err := s.Store.ListJobs(s.ctx, jl.JobFilter{RunID: run.ID})
	s.check(err)
	s.want(len(runJobs) == 1 && runJobs[0].ConcurrencyKey == "site:a", "SubmitRun preserves ConcurrencyKey")
	cr, err := s.Store.Claim(s.ctx, jl.ClaimRequest{Queue: "runs_q", WorkerID: "w1", Limit: 1})
	s.check(err)
	_, err = s.Store.FailOrRetry(s.ctx, cr[0].Job.ID, cr[0].Attempt.ID, cr[0].Job.FencingToken, "fatal", "err", nil)
	s.check(err)
	cloned, err := s.Store.CloneRun(s.ctx, run.ID, "clone")
	s.check(err)
	clonedJobs, err := s.Store.ListJobs(s.ctx, jl.JobFilter{RunID: cloned.ID})
	s.check(err)
	s.want(len(clonedJobs) == 1 && clonedJobs[0].ConcurrencyKey == "site:a", "CloneRun preserves ConcurrencyKey")
	rerun, err := s.Store.RerunFailed(s.ctx, run.ID, "rerun")
	s.check(err)
	rerunJobs, err := s.Store.ListJobs(s.ctx, jl.JobFilter{RunID: rerun.ID})
	s.check(err)
	s.want(len(rerunJobs) == 1 && rerunJobs[0].ConcurrencyKey == "site:a", "RerunFailed preserves ConcurrencyKey")

	// DeleteResourceLimit removes the rule.
	deleted, err := rlStore.DeleteResourceLimit(s.ctx, "site:a")
	s.check(err)
	s.want(deleted, "delete existing resource limit returns true")
	deletedAgain, err := rlStore.DeleteResourceLimit(s.ctx, "site:a")
	s.check(err)
	s.want(!deletedAgain, "delete missing resource limit returns false")
}

// C33: Shared concurrency_key enforces min_interval_ms across claims against the store clock.
func sharedConcurrencyMinInterval(s *scenario) {
	rlStore, ok := s.Store.(jl.ResourceLimitStore)
	if !ok {
		s.Fatal("backend does not implement ResourceLimitStore")
	}
	interval := 300 * time.Millisecond
	mid := 80 * time.Millisecond
	if s.AdvanceTo != nil {
		interval = 5 * time.Second
		mid = time.Second
	}

	_, err := rlStore.SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: "site:paced", MinInterval: durPtr(interval)})
	s.check(err)
	p1 := s.enqueue(jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:paced"}).Job
	p2 := s.enqueue(jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:paced"}).Job

	tClaim := s.now()
	c1, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w1", Limit: 2})
	s.check(err)
	s.want(len(c1) == 1 && (c1[0].Job.ID == p1.ID || c1[0].Job.ID == p2.ID), "first paced claim must take only one job even when limit=2")
	secondP := p2.ID
	if c1[0].Job.ID == p2.ID {
		secondP = p1.ID
	}

	_, err = s.Store.Complete(s.ctx, c1[0].Job.ID, c1[0].Attempt.ID, c1[0].Job.FencingToken, nil)
	s.check(err)

	// Re-upserting the limit must preserve next_allowed_at.
	updated, err := rlStore.SetResourceLimit(s.ctx, jl.ResourceLimit{ResourceKey: "site:paced", MinInterval: durPtr(interval), MaxConcurrency: intPtr(2)})
	s.check(err)
	s.want(updated.NextAllowedAt != nil, "upsert must preserve next_allowed_at")

	s.at(tClaim.Add(mid))
	early, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w2", Limit: 1})
	s.check(err)
	s.want(len(early) == 0, "second paced job must stay throttled before min_interval elapses")

	s.at(updated.NextAllowedAt.Add(10 * time.Millisecond))
	c2, err := s.Peer.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w2", Limit: 1})
	s.check(err)
	s.want(len(c2) == 1 && c2[0].Job.ID == secondP, "second paced job must be claimable once min_interval elapses")
}

// C34: Fenced phase updates persist on live attempts and permanent failure with
// a custom error_code dead-letters without retrying.
func handlerPhaseAndCustomErrorCode(s *scenario) {
	j := s.enqueue(jl.EnqueueRequest{JobType: "fetch", MaxAttempts: 3}).Job
	claims, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "w1", Limit: 1})
	s.check(err)
	s.want(len(claims) == 1 && claims[0].Job.ID == j.ID, "claim job")
	att := claims[0].Attempt

	s.check(s.Store.Heartbeat(s.ctx, j.ID, att.ID, att.FencingToken, time.Second, "page_3_of_10"))
	settled, err := s.Store.FailOrRetry(s.ctx, j.ID, att.ID, att.FencingToken, "auth_required", "credentials expired", nil)
	s.check(err)
	s.want(settled.Status == jl.JobStatusDead && settled.Attempts == 1 &&
		settled.Phase == "page_3_of_10" && settled.LastErrorCode == "auth_required",
		"settled job must keep phase and custom error_code without retrying")

	attempts := s.attempts(j.ID)
	s.want(len(attempts) == 1 && attempts[0].Status == jl.AttemptStatusFailed &&
		attempts[0].Phase == "page_3_of_10" && attempts[0].ErrorCode == "auth_required",
		"attempt must persist phase and custom error_code")
}

// C39 exercises the handler, not the lower-level storage heartbeat.
func handlerPhaseBoundaries(s *scenario) {
	// go test runs in go/ or go/backend/<driver>/, even with -trimpath.
	root := ".."
	if _, err := os.Stat("go.mod"); os.IsNotExist(err) {
		root = "../../.."
	}
	raw, err := os.ReadFile(filepath.Join(root, "spec/v1/conformance/phase-labels.json"))
	s.check(err)
	var labels struct{ Valid, Invalid []string }
	s.check(json.Unmarshal(raw, &labels))
	s.want(len(labels.Valid) > 0 && len(labels.Invalid) > 0, "empty phase corpus")
	app := jl.New(jl.WithBackend(s.Store))
	s.check(app.RegisterJob("phase_probe", func(ctx context.Context, _ *jl.Job) error {
		for _, label := range labels.Valid {
			if err := jl.SetPhase(ctx, label); err != nil {
				return err
			}
		}
		for _, label := range labels.Invalid {
			if !jl.IsCode(jl.SetPhase(ctx, label), "invalid_argument") {
				return jl.ErrInvalidTransition
			}
		}
		return nil
	}))
	id := s.enqueue(jl.EnqueueRequest{JobType: "phase_probe"}).Job.ID
	n, err := app.RunOnce(s.ctx, "default", 1)
	s.check(err)
	job, err := s.Peer.GetJob(s.ctx, id)
	s.check(err)
	attempts := s.attempts(id)
	want := labels.Valid[len(labels.Valid)-1]
	s.want(n == 1 && job.Status == jl.JobStatusCompleted && job.Attempts == 1 && job.Phase == want &&
		len(attempts) == 1 && attempts[0].Phase == want, "phase validation or round trip failed")
}
