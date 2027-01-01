package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDispatchPolicyIsolationAndRetention(t *testing.T) {
	ctx := t.Context()
	for _, cap := range []int{-1, 1001} {
		if _, err := NewMemoryBackendWithHistoryLimit(cap); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("invalid history cap accepted")
		}
	}
	b, err := NewMemoryBackendWithHistoryLimit(1)
	checked(t, err)
	var observed []DispatchAuthorization
	app := New(WithBackend(b), WithDispatchPolicy("trusted", func(ctx context.Context, a DispatchAuthorization) error {
		// Re-entry is safe; mutation must not alter the persisted target.
		if _, err := b.ListScheduleDefinitions(ctx, ""); err != nil {
			return err
		}
		observed = append(observed, a)
		a.Target.Payload[0] = '!'
		return nil
	}))
	req := ScheduleDeclaration{Definition: Every("s", time.Minute), Target: DispatchTarget{Queue: "q", JobType: "fetch", DedupKey: "private"}}
	v, err := app.DeclareSchedule(ctx, req)
	checked(t, err)
	req.ExpectedRevision = v.Revision
	v, err = app.DeclareSchedule(ctx, req)
	checked(t, err)
	if len(observed) != 3 || observed[1].Current || !observed[2].Current || observed[2].Revision != 1 || observed[2].Namespace != "trusted" {
		t.Fatal("replacement did not authorize current and proposed inputs")
	}
	first, err := app.DispatchScheduleNow(ctx, "s", v.Revision, strings.Repeat("a", 32))
	checked(t, err)
	other, err := app.DispatchScheduleNow(ctx, "s", v.Revision, strings.Repeat("b", 32))
	checked(t, err)
	rows, err := app.ListScheduleDeliveries(ctx, "s", Page{})
	checked(t, err)
	if len(rows) != 1 || rows[0].ID != other.ID || first.JobID != other.JobID || other.Outcome != DispatchDeduplicated {
		t.Fatal("finished history cap or deduplicated binding")
	}
	job, err := b.GetJob(ctx, first.JobID)
	checked(t, err)
	if string(job.Payload) != "{}" {
		t.Fatal("policy mutated the stored payload")
	}
	raw, err := json.Marshal(v)
	checked(t, err)
	if bytes.Contains(raw, []byte("private")) || bytes.Contains(raw, []byte("target_kind")) {
		t.Fatal("private dispatch fields escaped")
	}
}

type slowDispatch struct {
	*MemoryBackend
	renewals atomic.Int64
}

func (b *slowDispatch) Renew(ctx context.Context, g LeaderGuard, ttl time.Duration) (*LeaderGuard, error) {
	v, err := b.MemoryBackend.Renew(ctx, g, ttl)
	if v != nil {
		b.renewals.Add(1)
	}
	return v, err
}

func TestSlowPolicyCannotDelayRenewalOrOutliveAdmission(t *testing.T) {
	m, advance := controlledStore()
	b := &slowDispatch{MemoryBackend: m}
	entered := make(chan struct{})
	app := New(WithBackend(b), WithDispatchLeadership(), WithRuntime(RuntimeOptions{SchedulerOnly: true, SchedulerInterval: 10 * time.Millisecond, LeaderTTL: time.Second}),
		WithDispatchPolicy("app", func(ctx context.Context, a DispatchAuthorization) error {
			if a.Action == DispatchAutomatic {
				close(entered)
				<-ctx.Done()
			}
			return nil
		}))
	def := Every("s", time.Second)
	def.Mode = ScheduleModeLeader
	_, err := app.DeclareSchedule(t.Context(), ScheduleDeclaration{Definition: def, Target: DispatchTarget{Queue: "out", JobType: "push"}})
	checked(t, err)
	advance(time.Second)
	stop, done := startTest(t, app)
	receive(t, entered)
	eventually(t, func() bool { return b.renewals.Load() >= 2 })
	stop()
	checked(t, receive(t, done))
	rows, err := app.ListScheduleDeliveries(t.Context(), "s", Page{})
	checked(t, err)
	if len(rows) != 0 {
		t.Fatal("late policy approval dispatched after cancellation")
	}
}

type corruptDispatch struct{ *MemoryBackend }

func (b corruptDispatch) DispatchSchedule(ctx context.Context, r ScheduleDispatch) (ScheduleDelivery, error) {
	v, err := b.MemoryBackend.DispatchSchedule(ctx, r)
	v.ScheduleID = "other"
	return v, err
}
func (b corruptDispatch) ListRunFinishes(ctx context.Context, id string) (RunFinishHistory, error) {
	return RunFinishHistory{Finishes: []RunFinish{{RunID: "other", TerminalGeneration: 1, TotalItems: 1, CompletedItems: 1, Status: RunStatusCompleted, FinishedAt: time.UnixMilli(1), Outcome: DispatchSkipped}}}, nil
}
func (b corruptDispatch) ListScheduleDefinitions(ctx context.Context, id string) ([]ScheduleDefinition, error) {
	return []ScheduleDefinition{{ID: "other", Revision: 1, Kind: ScheduleCallback, Deleted: true}}, nil
}
func (b corruptDispatch) ListScheduleDeliveries(ctx context.Context, id string, p Page) ([]ScheduleDelivery, error) {
	return []ScheduleDelivery{{ID: "srun_" + strings.Repeat("b", 32), ScheduleID: "other", Revision: 1, TriggerSource: TriggerManual, StartedAt: time.UnixMilli(1), Outcome: DispatchEnqueued, JobID: "j"}}, nil
}
func TestInvalidAdapterProjectionsFailClosed(t *testing.T) {
	b := corruptDispatch{NewMemoryBackend()}
	ctx := t.Context()
	app := New(WithBackend(b), WithDispatchPolicy("t", func(context.Context, DispatchAuthorization) error { return nil }))
	_, err := app.DeclareSchedule(ctx, ScheduleDeclaration{Definition: Every("s", time.Hour), Target: DispatchTarget{Queue: "q", JobType: "fetch"}})
	checked(t, err)
	if _, err = app.DispatchScheduleNow(ctx, "s", 1, strings.Repeat("b", 32)); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal("confirmed a receipt for another parent")
	}
	for _, path := range []string{"schedules/s/deliveries", "schedules/definitions?id=s", "runs/r/finishes"} {
		w := httptest.NewRecorder()
		app.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/"+path, nil))
		if w.Code != 500 || strings.Contains(w.Body.String(), "other") {
			t.Fatal("unbound projection returned")
		}
	}
}

func TestLastLeaderCallbackRetirementReleasesElection(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryBackend()
	app := New(WithBackend(store), WithRuntime(RuntimeOptions{SchedulerOnly: true, SchedulerInterval: time.Minute, LeaderTTL: 3 * time.Minute}))
	for _, id := range []string{"first", "last"} {
		def := Every(id, time.Hour)
		def.Mode = ScheduleModeLeader
		_, err := app.RegisterSchedule(ctx, def, func(context.Context) (string, error) { return "", nil })
		checked(t, err)
	}
	stop, done := startTest(t, app)
	eventually(t, func() bool { return app.Health().Leadership == LeadershipLeader })
	_, err := app.UnregisterSchedule(ctx, "first", 1)
	checked(t, err)
	if next, err := store.TryAcquire(ctx, "scheduler", "other", time.Minute); err != nil || next != nil {
		t.Fatal("released while another leader callback was registered")
	}
	_, err = app.UnregisterSchedule(ctx, "last", 1)
	checked(t, err)
	eventually(t, func() bool { return app.Health().Leadership == LeadershipSingle })
	if next, err := store.TryAcquire(ctx, "scheduler", "other", time.Minute); err != nil || next == nil {
		t.Fatal("retired lease blocked another contender")
	}
	stop()
	checked(t, receive(t, done))
}

type cancelDuringClock struct {
	*MemoryBackend
	stop   context.CancelFunc
	armed  atomic.Bool
	writes atomic.Int32
}

func (b *cancelDuringClock) ListDueSchedules(ctx context.Context, f DueScheduleFilter) ([]ScheduleState, error) {
	rows, err := b.MemoryBackend.ListDueSchedules(ctx, f)
	if len(rows) > 0 {
		b.armed.Store(true)
	}
	return rows, err
}
func (b *cancelDuringClock) Now(ctx context.Context) (time.Time, error) {
	now, err := b.MemoryBackend.Now(ctx)
	if b.armed.Swap(false) {
		b.stop()
	}
	return now, err
}
func (b *cancelDuringClock) DispatchSchedule(ctx context.Context, r ScheduleDispatch) (ScheduleDelivery, error) {
	b.writes.Add(1)
	return b.MemoryBackend.DispatchSchedule(ctx, r)
}

func TestDispatchCancellationAfterClockStopsBeforeWrite(t *testing.T) {
	m, advance := controlledStore()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	b := &cancelDuringClock{MemoryBackend: m, stop: cancel}
	app := New(WithBackend(b), WithDispatchPolicy("t", func(context.Context, DispatchAuthorization) error { return nil }))
	_, err := app.DeclareSchedule(ctx, ScheduleDeclaration{Definition: Every("s", time.Second), Target: DispatchTarget{Queue: "q", JobType: "fetch"}})
	checked(t, err)
	advance(time.Second)
	checked(t, app.Start(ctx))
	if ctx.Err() != context.Canceled || b.writes.Load() != 0 {
		t.Fatal("cancelled page attempted another write")
	}
}

type readOnlyDispatch struct{ *MemoryBackend }

func (readOnlyDispatch) ReadOnly() bool { return true }

func TestDispatchCannotGrantPhysicalReadOnlyMount(t *testing.T) {
	app := New(WithBackend(readOnlyDispatch{NewMemoryBackend()}), WithDispatchPolicy("t", func(context.Context, DispatchAuthorization) error { return nil }))
	h := app.HTTPHandler(WithOpsWrites(), WithOpsAuthorizer(func(*http.Request, Permission) error { return nil }))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/schedules/declare", strings.NewReader("malformed")))
	if w.Code != 403 {
		t.Fatal("read-only listener parsed a write")
	}
}

func TestFallbackRejectsPrivateAdmissions(t *testing.T) {
	b := NewRedisMemoryFallback("")
	target := DispatchTarget{Queue: "q", JobType: "fetch"}
	_, err := b.SubmitRun(t.Context(), SubmitRunRequest{TaskType: "item", Items: []SubmitRunItem{{}}, OnFinish: &RunFinishPolicy{Target: target}})
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatal("fallback accepted configured Run")
	}
	_, err = b.DeclareSchedule(t.Context(), ScheduleDeclaration{Definition: Every("s", time.Minute), Target: target}, time.UnixMilli(1900000000000))
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatal("fallback accepted schedule")
	}
}
