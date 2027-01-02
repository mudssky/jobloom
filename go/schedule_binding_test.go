package jobloom

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type bindingProbe struct {
	*MemoryBackend
	read          func(context.Context, string) (ScheduleState, error)
	registrations atomic.Int32
}

func (p *bindingProbe) GetSchedule(ctx context.Context, id string) (ScheduleState, error) {
	if p.read != nil {
		return p.read(ctx, id)
	}
	return p.MemoryBackend.GetSchedule(ctx, id)
}

func (p *bindingProbe) UpsertWorker(ctx context.Context, r WorkerRegistration) (Worker, error) {
	p.registrations.Add(1)
	return p.MemoryBackend.UpsertWorker(ctx, r)
}

func noOpCallback(context.Context) (string, error) { return "", nil }

func TestScheduleBindingPreflight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p := &bindingProbe{MemoryBackend: NewMemoryBackend()}
	app := New(WithBackend(p))
	peer := New(WithBackend(p.MemoryBackend))
	def := Every("daily", 24*time.Hour)
	_, err := app.RegisterSchedule(ctx, def, noOpCallback)
	checked(t, err)
	def = Every("daily", 12*time.Hour)
	next, err := peer.RegisterSchedule(ctx, def, noOpCallback)
	checked(t, err)
	_, err = p.PauseSchedule(ctx, def.ID)
	checked(t, err)
	assertConflict := func(stage string, err error) {
		t.Helper()
		if !errors.Is(err, ErrInvalidTransition) || !IsCode(err, "invalid_state_transition") {
			t.Fatalf("%s: %v", stage, err)
		}
		if problem := publicProblem(err); problem.status != 409 || problem.body != *ErrInvalidTransition {
			t.Fatal("Ops must not expose local callback diagnostics")
		}
		for _, hint := range []string{stage, def.ID, "revision 1", "revision 2"} {
			if !strings.Contains(err.Error(), hint) {
				t.Fatalf("missing %q in %v", hint, err)
			}
		}
	}
	_, err = app.RegisterScheduleAtRevision(ctx, def, noOpCallback, 1)
	assertConflict("register", err)
	rejected := make(chan struct{})
	assertConflict("start", app.StartWithReady(ctx, rejected))
	assertNotStarted(t, rejected)
	_, err = app.TriggerScheduleNow(ctx, def.ID)
	assertConflict("manual", err)
	state, err := p.GetSchedule(ctx, def.ID)
	checked(t, err)
	history, err := p.ListScheduleRuns(ctx, def.ID, Page{})
	checked(t, err)
	if p.registrations.Load() != 0 || len(history) != 0 || !state.Paused || !state.NextRunAt.Equal(*next.NextRunAt) {
		t.Fatal("failed preflight changed state")
	}
	_, err = app.RegisterScheduleAtRevision(ctx, def, noOpCallback, next.Revision)
	checked(t, err)
	_, err = peer.RegisterSchedule(ctx, Every("unbound", time.Hour), noOpCallback)
	checked(t, err)
	stop, done := startTest(t, app)
	assertNotStarted(t, rejected)
	if p.registrations.Load() == 0 {
		t.Fatal("signalled before initial registration attempt")
	}
	stop()
	checked(t, receive(t, done))
}

func TestScheduleBindingReadAndReplacement(t *testing.T) {
	p := &bindingProbe{MemoryBackend: NewMemoryBackend()}
	app := New(WithBackend(p))
	ctx := t.Context()
	_, err := app.RegisterSchedule(ctx, Every("scan", time.Hour), noOpCallback)
	checked(t, err)
	for _, failure := range []error{ErrBackendUnavailable, ErrNotFound} {
		p.read = func(context.Context, string) (ScheduleState, error) { return ScheduleState{}, failure }
		want := failure
		if failure == ErrNotFound {
			want = ErrInvalidTransition
		}
		started := make(chan struct{})
		if err = app.StartWithReady(ctx, started); !errors.Is(err, want) {
			t.Fatalf("read %v: %v", failure, err)
		}
		assertNotStarted(t, started)
	}
	active, cancel := context.WithCancel(ctx)
	defer cancel()
	p.read = func(ctx context.Context, _ string) (ScheduleState, error) {
		cancel()
		<-ctx.Done()
		return ScheduleState{}, ctx.Err()
	}
	started := make(chan struct{})
	checked(t, app.StartWithReady(active, started))
	assertNotStarted(t, started)
	if p.registrations.Load() != 0 {
		t.Fatal("published presence before validating callbacks")
	}
	// Swap the binding while the old snapshot is returning a conflict.
	var reads atomic.Int32
	p.read = func(ctx context.Context, id string) (ScheduleState, error) {
		if reads.Add(1) == 1 {
			_, err := app.RegisterSchedule(ctx, Every(id, 2*time.Hour), noOpCallback)
			if err != nil {
				return ScheduleState{}, err
			}
			return ScheduleState{}, ErrNotFound
		}
		return p.MemoryBackend.GetSchedule(ctx, id)
	}
	stop, done := startTest(t, app)
	if reads.Load() != 2 {
		t.Fatal("replacement was not checked")
	}
	stop()
	checked(t, receive(t, done))
}

func TestScheduleBindingRuntimeContinues(t *testing.T) {
	db, advance := controlledStore()
	app := New(WithBackend(db), WithRuntime(RuntimeOptions{SchedulerOnly: true, SchedulerInterval: 10 * time.Millisecond}))
	var stale, healthy atomic.Int32
	_, err := app.RegisterSchedule(t.Context(), Every("a", time.Second), func(context.Context) (string, error) { stale.Add(1); return "", nil })
	checked(t, err)
	_, err = app.RegisterSchedule(t.Context(), Every("b", time.Second), func(context.Context) (string, error) { healthy.Add(1); return "", nil })
	checked(t, err)
	stop, done := startTest(t, app)
	peer := New(WithBackend(db))
	replacement := Every("a", 2*time.Second)
	replacement.Mode = ScheduleModeLeader
	next, err := peer.RegisterSchedule(t.Context(), replacement, noOpCallback)
	checked(t, err)
	advance(2 * time.Second)
	eventually(t, func() bool { return healthy.Load() == 1 })
	monitorMetrics(t, app.Monitor(), "jobloom_scheduler_consecutive_failures 0")
	stop()
	checked(t, receive(t, done))
	state, err := db.GetSchedule(t.Context(), "a")
	checked(t, err)
	if stale.Load() != 0 || !state.NextRunAt.Equal(*next.NextRunAt) {
		t.Fatal("stale callback spent the occurrence")
	}
	for len(app.Observe()) > 0 {
		event := <-app.Observe()
		if event.Kind == ObservedError && event.Code == ErrInvalidTransition.Code {
			return
		}
	}
	t.Fatal("no stale binding observation")
}

func TestRegisterScheduleRequiresDuePaging(t *testing.T) {
	app := New(WithBackend(struct{ Backend }{NewMemoryBackend()}))
	_, err := app.RegisterSchedule(t.Context(), Every("scan", time.Hour), noOpCallback)
	if !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "DueScheduleStore") {
		t.Fatalf("missing capability: %v", err)
	}
}
