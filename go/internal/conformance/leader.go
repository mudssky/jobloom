package conformance

import (
	"context"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// RunLeaderDisconnect checks C24 with a real partition or session loss on A.
// The caller supplies two independent backends and disconnects only A's
// leadership link. The peer and test control connection must stay live.
func RunLeaderDisconnect(t *testing.T, f Fixture, disconnect func(jl.LeaderGuard), reconnect func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	s := &scenario{t, f, ctx}
	a, b := s.Store.(jl.LeaderLock), s.Peer.(jl.LeaderLock)
	def := jl.Every("stale", 10*time.Second)
	def.Mode = jl.ScheduleModeLeader
	start := s.now()
	due := start.Add(2 * time.Second)
	st, err := s.Store.UpsertSchedule(ctx, def, &due)
	s.check(err)
	old, err := a.TryAcquire(ctx, "scheduler", "a", time.Second)
	s.check(err)
	s.want(old != nil, "initial leader was not acquired")
	disconnect(*old)
	// Drivers can detect a broken connection by a watcher or by the
	// next renewal. Neither path may treat a dropped session as healthy.
	select {
	case <-old.Lost():
	case <-time.After(300 * time.Millisecond):
		renewed, _ := a.Renew(ctx, *old, time.Second)
		s.want(renewed == nil, "disconnected guard renewed")
	}
	select {
	case <-old.Lost():
	case <-time.After(3 * time.Second):
		s.Fatal("no Lost signal after disconnect")
	}
	for {
		now, err := s.Peer.Now(ctx)
		s.check(err)
		if !now.Before(old.ExpiresAt.Add(50 * time.Millisecond)) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	current, err := b.TryAcquire(ctx, "scheduler", "b", 6*time.Second)
	s.check(err)
	s.want(current != nil && current.Generation > old.Generation, "peer did not advance the generation")
	reconnect()
	stale, err := a.Renew(ctx, *old, 5*time.Second)
	s.want(stale == nil && (err == nil || jl.IsCode(err, "fencing_mismatch")), "obsolete leader renewed after reconnect")
	released, err := a.Release(ctx, *old)
	s.want(!released && (err == nil || jl.IsCode(err, "fencing_mismatch")), "obsolete leader released the current term")
	s.at(due)
	next := due.Add(10 * time.Second)
	req := jl.ScheduleClaim{ScheduleID: st.ID, InstanceID: "a", TriggerSource: jl.TriggerSchedule, ExpectedRevision: st.Revision, ScheduledFor: &due, NextRunAt: &next, Leader: old}
	_, err = s.Store.ClaimScheduleRun(ctx, req)
	s.code(err, "fencing_mismatch")
	req.InstanceID, req.Leader = "b", current
	live, err := s.Peer.ClaimScheduleRun(ctx, req)
	s.check(err)
	rows := s.history(def.ID)
	s.want(len(rows) == 1 && rows[0].ID == live.ID && rows[0].InstanceID == "b" && rows[0].ScheduledFor.Equal(due), "stale leader consumed an occurrence")
	released, err = b.Release(ctx, *current)
	s.check(err)
	s.want(released, "successor could not release")
}
