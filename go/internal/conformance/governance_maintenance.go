package conformance

import (
	"encoding/json"
	"slices"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func workerRetention(s *scenario) {
	a, b := s.Store.(jl.MaintenanceStore), s.Peer.(jl.MaintenanceStore)
	workers := s.Store.(jl.WorkerStore)
	peer := s.Peer.(jl.WorkerStore)
	scheduler, err := a.TryAcquire(s.ctx, "scheduler", "scheduler", time.Minute)
	s.check(err)
	s.want(scheduler != nil, "missing scheduler term")
	defer a.Release(s.ctx, *scheduler)
	old, err := a.TryAcquire(s.ctx, jl.MaintenanceLock, "a", 400*time.Millisecond)
	s.check(err)
	s.want(old != nil, "missing independent maintenance term")
	for _, id := range []string{"graceful", "vanished", "replaced"} {
		_, err := workers.UpsertWorker(s.ctx, jl.WorkerRegistration{WorkerID: id, TTL: 45 * time.Millisecond})
		s.check(err)
	}
	ok, err := workers.DeregisterWorker(s.ctx, "graceful")
	s.check(err)
	s.want(ok, "worker did not deregister")
	s.at(s.now().Add(60 * time.Millisecond))
	for _, p := range []jl.RetentionPolicy{{}, {Workers: time.Second}} {
		report, err := a.CleanupGuarded(s.ctx, p, *old)
		s.check(err)
		s.want(report.Workers == 0, "default or live retention window deleted records")
	}
	p := jl.RetentionPolicy{Workers: 20 * time.Millisecond, Limit: 1}
	_, err = b.Cleanup(s.ctx, p)
	s.code(err, "fencing_mismatch")
	s.at(old.ExpiresAt.Add(120 * time.Millisecond))
	current, err := b.TryAcquire(s.ctx, jl.MaintenanceLock, "b", time.Minute)
	s.check(err)
	s.want(current != nil && current.Generation > old.Generation, "maintenance takeover failed")
	defer b.Release(s.ctx, *current)
	reg := jl.WorkerRegistration{WorkerID: "replaced", Queues: []string{"bulk"}, JobTypes: []string{"fetch"}, Concurrency: 2,
		TTL: time.Minute, Metadata: json.RawMessage(`{"lang":"en"}`)}
	_, err = peer.UpsertWorker(s.ctx, reg)
	s.check(err)
	for _, proof := range []jl.LeaderGuard{*old, *scheduler} {
		_, err := a.CleanupGuarded(s.ctx, p, proof)
		s.code(err, "fencing_mismatch")
	}
	for _, n := range []int{1, 1, 0} {
		report, err := b.CleanupGuarded(s.ctx, p, *current)
		s.check(err)
		s.want(report == (jl.CleanupReport{Workers: n}), "worker retention did not respect limit or re-registration")
	}
	_, err = workers.HeartbeatWorker(s.ctx, jl.WorkerRegistration{WorkerID: "vanished"})
	s.code(err, "not_found")
	hb, err := workers.HeartbeatWorker(s.ctx, jl.WorkerRegistration{WorkerID: "replaced", TTL: time.Minute})
	s.check(err)
	var meta map[string]string
	s.check(json.Unmarshal(hb.Metadata, &meta))
	s.want(slices.Equal(hb.Queues, reg.Queues) && slices.Equal(hb.JobTypes, reg.JobTypes) && hb.Concurrency == 2 && meta["lang"] == "en", "heartbeat replaced omitted fields")
	hb, err = workers.HeartbeatWorker(s.ctx, jl.WorkerRegistration{WorkerID: "replaced", Queues: []string{}, JobTypes: []string{}, Metadata: json.RawMessage("null"), TTL: time.Minute})
	s.check(err)
	s.want(len(hb.Metadata) == 0 && hb.Queues != nil && len(hb.Queues) == 0 && hb.JobTypes != nil && len(hb.JobTypes) == 0 && hb.Concurrency == 2, "explicit heartbeat clear lost")
	raceReg := jl.WorkerRegistration{WorkerID: "race", TTL: time.Millisecond}
	w, err := workers.UpsertWorker(s.ctx, raceReg)
	s.check(err)
	s.at(w.ExpiresAt.Add(p.Workers))
	raceReg.TTL = time.Minute
	var cleanupErr, registerErr error
	race(func() { _, cleanupErr = b.CleanupGuarded(s.ctx, p, *current) }, func() { _, registerErr = workers.UpsertWorker(s.ctx, raceReg) })
	s.check(cleanupErr)
	s.check(registerErr)
	all, err := peer.ListWorkers(s.ctx, jl.WorkerFilter{})
	s.check(err)
	s.want(len(all) == 2 && all[0].WorkerID == "race" && all[1].WorkerID == "replaced" && all[0].Status == jl.WorkerStatusOnline &&
		all[1].Status == jl.WorkerStatusOnline && len(all[1].Metadata) == 0, "worker deletion raced a fresh registration or left stale indexes")
	still, err := a.Renew(s.ctx, *scheduler, time.Minute)
	s.check(err)
	s.want(still != nil && still.Generation == scheduler.Generation, "maintenance changed scheduler generation")
}
