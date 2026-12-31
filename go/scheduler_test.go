package jobloom

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestPortableCronCalendar(t *testing.T) {
	for _, tc := range []struct{ zone, expr, after, next string }{
		{"UTC", "0 0 29 2 *", "2096-03-01T00:00:00Z", "2104-02-29T00:00:00Z"},
		{"UTC", "0 0 1 * 1", "2026-01-02T00:00:00Z", "2026-01-05T00:00:00Z"},
		{"America/New_York", "30 1 * * *", "2026-11-01T06:10:00Z", "2026-11-02T06:30:00Z"},
		{"Australia/Lord_Howe", "45 1 * * *", "2026-04-04T13:00:00Z", "2026-04-04T14:45:00Z"},
		{"Australia/Lord_Howe", "45 1 * * *", "2026-04-04T14:45:00Z", "2026-04-05T15:15:00Z"},
		{"UTC", "0 */2 * * * *", "2026-01-01T03:04:00Z", "2026-01-01T03:06:00Z"},
	} {
		def := Cron("calendar", tc.expr)
		def.Timezone = tc.zone
		at, err := time.Parse(time.RFC3339, tc.after)
		checked(t, err)
		next, err := def.NextAfter(at, at)
		checked(t, err)
		if next.Format(time.RFC3339) != tc.next {
			t.Fatalf("%s %s got %s, want %s", tc.zone, tc.expr, next, tc.next)
		}
	}
	for _, expr := range []string{"0 28 * * *", "0 0 * * 7", "* * *", "1,,2 * * * *", "@daily", "0 0 * * MON", "0 */0 * * *", "0 0 1 2 * * *"} {
		if _, err := Cron("bad", expr).Normalize(); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid cron %q", expr)
		}
	}
	anchor := time.UnixMilli(0)
	now := time.UnixMilli(50_000_000_033_500)
	next, err := Every("interval", 10*time.Second).NextAfter(anchor, now)
	checked(t, err)
	if next.UnixMilli() != 50_000_000_040_000 {
		t.Fatal("millisecond interval calculation saturated")
	}
	if _, err := Every("overflow", time.Second).NextAfter(anchor, time.UnixMilli(99_999_999_999_999)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("overflow deadline")
	}
	if _, err := Cron("impossible", "0 0 31 2 *").NextAfter(anchor, now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("nonexistent calendar")
	}
}

func TestLeaderRuntimeFailover(t *testing.T) {
	ctx := t.Context()
	store, advance := controlledStore()
	var calls atomic.Int32
	nodes := make([]*Loom, 2)
	stops := make([]context.CancelFunc, 2)
	done := make([]<-chan error, 2)
	for i := range nodes {
		nodes[i] = New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true, SchedulerInterval: 10 * time.Millisecond, LeaderTTL: time.Second}))
		def := Every("sync", 10*time.Second)
		def.Mode = ScheduleModeLeader
		_, err := nodes[i].RegisterSchedule(ctx, def, func(context.Context) (string, error) { calls.Add(1); return "", nil })
		checked(t, err)
	}
	advance(33500 * time.Millisecond)
	for i, l := range nodes {
		stops[i], done[i] = startTest(t, l)
	}
	eventually(t, func() bool {
		roles := map[LeadershipState]bool{}
		for _, l := range nodes {
			roles[l.Health().Leadership] = true
		}
		return roles[LeadershipLeader] && roles[LeadershipStandby] && calls.Load() == 1
	})
	leader := 0
	if nodes[1].Health().Leadership == LeadershipLeader {
		leader = 1
	}
	standby := 1 - leader
	stops[leader]()
	checked(t, receive(t, done[leader]))
	eventually(t, func() bool { return nodes[standby].Health().Leadership == LeadershipLeader })
	advance(6500 * time.Millisecond)
	// Moving past the guard TTL also forces a fresh generation before claim.
	eventually(t, func() bool { return calls.Load() >= 2 })
	stops[standby]()
	checked(t, receive(t, done[standby]))
	rows, err := store.ListScheduleRuns(ctx, "sync", Page{})
	checked(t, err)
	if len(rows) != 2 || calls.Load() != 2 || rows[0].InstanceID == rows[1].InstanceID {
		t.Fatalf("lost or repeated occurrence: %#v", rows)
	}
	if nodes[0].Health().Leadership != LeadershipSingle || nodes[1].Health().Leadership != LeadershipSingle {
		t.Fatal("leadership retained after shutdown")
	}
	g, err := store.TryAcquire(ctx, "scheduler", "replacement", time.Second)
	checked(t, err)
	if g == nil {
		t.Fatal("leader not released")
	}
}

type interruptedLeader struct {
	*MemoryBackend
	lost   chan struct{}
	claims atomic.Int32
}

func (m *interruptedLeader) TryAcquire(ctx context.Context, name, id string, ttl time.Duration) (*LeaderGuard, error) {
	g, err := m.MemoryBackend.TryAcquire(ctx, name, id, ttl)
	if g != nil {
		g.LostSignal = m.lost
	}
	return g, err
}
func (m *interruptedLeader) ClaimScheduleRun(ctx context.Context, r ScheduleClaim) (ScheduleRun, error) {
	m.claims.Add(1)
	return m.MemoryBackend.ClaimScheduleRun(ctx, r)
}

func TestLostLeaderSignalPreventsDispatch(t *testing.T) {
	m, advance := controlledStore()
	store := &interruptedLeader{MemoryBackend: m, lost: make(chan struct{})}
	l := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerInterval: 50 * time.Millisecond}))
	def := Every("guarded", time.Second)
	def.Mode = ScheduleModeLeader
	_, err := l.RegisterSchedule(t.Context(), def, func(context.Context) (string, error) { return "", nil })
	checked(t, err)
	stop, done := startTest(t, l)
	eventually(t, func() bool { return l.Health().Leadership == LeadershipLeader })
	close(store.lost)
	eventually(t, func() bool { return l.Health().Leadership != LeadershipLeader })
	advance(time.Second)
	eventually(t, func() bool { return l.Health().Leadership == LeadershipStandby })
	stop()
	checked(t, receive(t, done))
	if store.claims.Load() != 0 {
		t.Fatal("dispatched with locally lost proof")
	}
}

// While local jobs drain, a successful probe can restore the original
// authority even though the service must keep advertising degraded health.
type drainingStore struct {
	*MemoryBackend
	reachable atomic.Bool
}

func (m *drainingStore) Mode() BackendMode       { return BackendModeRedisMemoryFallback }
func (m *drainingStore) ScheduleAvailable() bool { return m.reachable.Load() }

func TestRecoveryDuringLocalDrain(t *testing.T) {
	m, advance := controlledStore()
	ds := &drainingStore{MemoryBackend: m}
	l := New(WithBackend(ds), WithRuntime(RuntimeOptions{SchedulerInterval: 10 * time.Millisecond, RescueInterval: 10 * time.Millisecond}))
	ctx := t.Context()
	def := Every("remote", time.Second)
	def.Mode = ScheduleModeLeader
	var calls atomic.Int32
	_, err := l.RegisterSchedule(ctx, def, func(context.Context) (string, error) { calls.Add(1); return "", nil })
	checked(t, err)
	_, err = m.ClaimScheduleRun(ctx, ScheduleClaim{ScheduleID: "remote", TriggerSource: TriggerManual, InstanceID: "prior", LeaseDuration: time.Second})
	checked(t, err)
	advance(2 * time.Second)
	if _, err = l.TriggerScheduleNow(ctx, "remote"); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatal("offline manual dispatch accepted")
	}
	stop, done := startTest(t, l)
	eventually(t, func() bool { return l.Health().Leadership == LeadershipUnavailable })
	state, err := m.GetSchedule(ctx, "remote")
	checked(t, err)
	if calls.Load() != 0 || state.RunningRunID == "" {
		t.Fatal("local delegate took over scheduling or recovery")
	}
	ds.reachable.Store(true)
	eventually(t, func() bool {
		state, err := m.GetSchedule(ctx, "remote")
		return err == nil && calls.Load() == 1 && state.RunningRunID == ""
	})
	if !l.Health().Degraded || l.Health().Leadership != LeadershipLeader {
		t.Fatal("degraded health cannot mask live leadership")
	}
	_, err = l.TriggerScheduleNow(ctx, "remote")
	checked(t, err)
	stop()
	checked(t, receive(t, done))
	if calls.Load() != 2 {
		t.Fatal("manual claim did not use original authority")
	}
	if New(WithBackend(NewRedisMemoryFallback(""))).scheduleAvailable() {
		t.Fatal("raw fallback must not dispatch")
	}
}

func TestHTTPManualLeaseAndShutdown(t *testing.T) {
	store, advance := controlledStore()
	l := New(WithBackend(store), WithRuntime(RuntimeOptions{LeaseDuration: 150 * time.Millisecond, ShutdownTimeout: 2 * time.Second}))
	started, release := make(chan struct{}), make(chan struct{})
	_, err := l.RegisterSchedule(t.Context(), Every("long", time.Minute), func(ctx context.Context) (string, error) {
		close(started)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-release:
			return "PRIVATE", nil
		}
	})
	checked(t, err)
	stop, done := startTest(t, l)
	h := l.HTTPHandler(WithOpsWrites(), grant(OpsControl))
	reqCtx, cancel := context.WithCancel(t.Context())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/api/v1/schedules/long/run", nil))
	cancel()
	if w.Code != 202 {
		t.Fatal("not accepted", w.Code)
	}
	receive(t, started)
	original, err := store.ListScheduleRuns(t.Context(), "long", Page{})
	checked(t, err)
	advance(100 * time.Millisecond)
	stop()
	eventually(t, func() bool {
		rows, err := store.ListScheduleRuns(t.Context(), "long", Page{})
		return err == nil && len(rows) == 1 && rows[0].LockedUntil != nil && rows[0].LockedUntil.After(*original[0].LockedUntil)
	})
	if _, err = l.AcceptScheduleNow(t.Context(), "long"); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatal("new manual work accepted while stopping")
	}
	close(release)
	checked(t, receive(t, done))
	if ev := receive(t, l.Observe()); ev.Kind != ObservedSchedule || ev.ScheduleStatus != ScheduleRunCompleted {
		t.Fatal("manual callback was not drained", ev)
	}
}

type losingSchedule struct {
	*MemoryBackend
	loseOnHeartbeat bool
	finishes        atomic.Int32
}

func (m *losingSchedule) HeartbeatScheduleRun(context.Context, ScheduleOwner, time.Duration) error {
	if m.loseOnHeartbeat {
		return ErrFencingMismatch
	}
	return nil
}
func (m *losingSchedule) FinishScheduleRun(context.Context, ScheduleOwner, ScheduleRunStatus, string, string) (ScheduleRun, error) {
	m.finishes.Add(1)
	return ScheduleRun{}, fmt.Errorf("PRIVATE: %w", ErrOutcomeUnknown)
}

func TestAsyncScheduleLeaseLossAndFinalizationError(t *testing.T) {
	for _, lose := range []bool{true, false} {
		m := &losingSchedule{MemoryBackend: NewMemoryBackend(), loseOnHeartbeat: lose}
		l := New(WithBackend(m), WithLeaseDuration(90*time.Millisecond))
		cancelled := make(chan error, 1)
		_, err := l.RegisterSchedule(t.Context(), Every("watch", time.Minute), func(ctx context.Context) (string, error) {
			if lose {
				<-ctx.Done()
				cancelled <- context.Cause(ctx)
			}
			return "", nil
		})
		checked(t, err)
		_, err = l.AcceptScheduleNow(t.Context(), "watch")
		checked(t, err)
		ev := receive(t, l.Observe())
		if ev.Kind != ObservedError {
			t.Fatal("missing diagnostic event", ev)
		}
		if lose {
			if !errors.Is(receive(t, cancelled), ErrFencingMismatch) || ev.Code != "fencing_mismatch" || m.finishes.Load() != 0 {
				t.Fatal("stale owner finalized", ev)
			}
		} else if ev.Code != "outcome_unknown" || m.finishes.Load() != 1 {
			t.Fatal("asynchronous outcome lost or replayed", ev)
		}
	}
}
