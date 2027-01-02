package jobloom_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	jobloom "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
)

func TestMemoryConformance(t *testing.T) {
	factory := func(t *testing.T) conformance.Fixture {
		var ms atomic.Int64
		ms.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli())
		clock := func() time.Time { return time.UnixMilli(ms.Load()).UTC() }
		m := jobloom.NewMemoryBackendWithClock(clock)
		return conformance.Fixture{
			Store: m, DispatchSeed: conformance.DispatchSeed{
				SetTimezone: m.SeedTestTimezone, SetCron: m.SeedTestCron,
				SetSchedule: m.SeedTestSchedule, SetGeneration: m.SeedTestGeneration,
			},
			SeedToken: m.SeedTestToken, StepCount: m.TestStepCount, AdvanceTo: func(v time.Time) { ms.Store(v.UnixMilli()) },
		}
	}
	conformance.RunBackendConformance(t, factory)
	conformance.RunStorageChecks(t, factory)
	conformance.RunRuntimeConformance(t, factory)
}

func TestConformance_BatchRunRerunFailedAndHTTPAPI(t *testing.T) {
	ctx := context.Background()
	loom := jobloom.New(jobloom.WithServiceName("example"), jobloom.WithMemory())

	run, err := loom.SubmitRun(ctx, jobloom.SubmitRunRequest{
		TaskType:    "sync.items",
		Queue:       "sync",
		MaxAttempts: 1,
		Items: []jobloom.SubmitRunItem{
			{ItemKey: "ok", Payload: json.RawMessage(`{"ok":true}`)},
			{ItemKey: "bad", Payload: json.RawMessage(`{"ok":false}`)},
		},
	})
	if err != nil {
		t.Fatalf("submit run failed: %v", err)
	}

	loom.RegisterJob("sync.items", func(_ context.Context, j *jobloom.Job) error {
		var p struct{ OK bool }
		_ = json.Unmarshal(j.Payload, &p)
		if !p.OK {
			return errors.New("boom")
		}
		return nil
	})

	n, err := loom.RunOnce(ctx, "sync", 5)
	if err != nil || n != 2 {
		t.Fatalf("expected 2 processed, got %d err=%v", n, err)
	}

	after, _ := loom.Backend().GetRun(ctx, run.ID)
	if after.Status != jobloom.RunStatusPartialFailed || after.CompletedItems != 1 || after.FailedItems != 1 {
		t.Fatalf("unexpected run state: %+v", after)
	}

	_, err = loom.RegisterSchedule(ctx, jobloom.Every("daily.check", time.Hour), func(_ context.Context) (string, error) {
		return "checked 42 records", nil
	})
	if err != nil {
		t.Fatalf("register schedule failed: %v", err)
	}

	// Verify HTTP Ops API
	srv := httptest.NewServer(loom.HTTPHandler(
		jobloom.WithOpsWrites(),
		jobloom.WithOpsAuthorizer(func(*http.Request, jobloom.Permission) error { return nil }),
	))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/v1/health")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("health failed: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	runResp, err := http.Post(srv.URL+"/api/v1/schedules/daily.check/run", "application/json", nil)
	if err != nil || runResp.StatusCode != http.StatusAccepted {
		t.Fatalf("manual schedule trigger failed: resp=%v err=%v", runResp, err)
	}
	_ = runResp.Body.Close()

	rerunResp, err := http.Post(srv.URL+"/api/v1/runs/"+run.ID+"/rerun-failed", "application/json", nil)
	if err != nil || rerunResp.StatusCode != http.StatusCreated {
		t.Fatalf("rerun-failed failed: resp=%v err=%v", rerunResp, err)
	}
	var child jobloom.Run
	_ = json.NewDecoder(rerunResp.Body).Decode(&child)
	_ = rerunResp.Body.Close()
	if child.TotalItems != 1 || child.ParentRunID != run.ID {
		t.Fatalf("expected 1 failed item in child run, got %+v", child)
	}
}

func TestHTTPConformance(t *testing.T) {
	conformance.RunHTTPConformance(t, func(*testing.T) conformance.Fixture {
		return conformance.Fixture{Store: jobloom.NewMemoryBackend()}
	})
}

func TestRunOnceClaimsOneSlotAndSurfacesLostOwnership(t *testing.T) {
	ctx := t.Context()
	l := jobloom.New()
	_, err := l.SubmitRun(ctx, jobloom.SubmitRunRequest{
		TaskType: "t", RunConcurrency: 2, Items: []jobloom.SubmitRunItem{{}, {}},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = l.RegisterJob("t", func(ctx context.Context, j *jobloom.Job) error {
		stats, err := l.Backend().QueueStats(ctx)
		if err != nil || len(stats) != 1 || stats[0].Running != 1 || stats[0].Pending != 1 {
			t.Fatal("single slot preclaimed queued work")
		}
		_, err = l.Backend().CancelJob(ctx, j.ID)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := l.RunOnce(ctx, "default", 2)
	if !errors.Is(err, jobloom.ErrFencingMismatch) || n != 0 {
		t.Fatal("lost finalization was treated as success", n, err)
	}
}
