package jobloom_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	jobloom "github.com/mudssky/jobloom/go"
)

func TestConformance_QueueDedupPriorityBump(t *testing.T) {
	ctx := context.Background()
	loom := jobloom.New(jobloom.WithServiceName("xdl"), jobloom.WithMemory())

	low, err := loom.Enqueue(ctx, "download.video", map[string]any{"id": 1},
		jobloom.WithDedupKey("bv:1"), jobloom.WithPriority(jobloom.PriorityLow))
	if err != nil || low.Deduplicated {
		t.Fatalf("unexpected enqueue result: %+v, err=%v", low, err)
	}

	_, err = loom.Enqueue(ctx, "download.video", map[string]any{"id": 2},
		jobloom.WithDedupKey("bv:2"), jobloom.WithPriority(jobloom.PriorityNormal))
	if err != nil {
		t.Fatalf("enqueue #2 failed: %v", err)
	}

	bumped, err := loom.Enqueue(ctx, "download.video", map[string]any{"id": 1},
		jobloom.WithDedupKey("bv:1"), jobloom.WithPriority(jobloom.PriorityUrgent))
	if err != nil || !bumped.Deduplicated || !bumped.PriorityBumped || bumped.Job.ID != low.Job.ID {
		t.Fatalf("expected in-place priority bump, got %+v, err=%v", bumped, err)
	}

	claimed, err := loom.Backend().Claim(ctx, jobloom.ClaimRequest{
		Queue: "default", WorkerID: "w1", Limit: 10, LeaseDuration: 5 * time.Second, Now: time.Now().UTC(),
	})
	if err != nil || len(claimed) != 2 || claimed[0].Job.ID != low.Job.ID {
		t.Fatalf("expected bumped job claimed first, got %+v, err=%v", claimed, err)
	}
}

func TestConformance_LeaseRescueAndFencingToken(t *testing.T) {
	ctx := context.Background()
	loom := jobloom.New(jobloom.WithMemory())
	t0 := time.Now().UTC()

	out, _ := loom.Enqueue(ctx, "crawl.page", map[string]any{"url": "https://example.com"}, jobloom.WithRunAt(t0))
	claimedA, _ := loom.Backend().Claim(ctx, jobloom.ClaimRequest{
		Queue: "default", WorkerID: "worker-a", Limit: 1, LeaseDuration: 5 * time.Second, Now: t0,
	})
	if len(claimedA) != 1 {
		t.Fatalf("expected 1 claimed job")
	}

	t1 := t0.Add(10 * time.Second)
	rescued, err := loom.Backend().RescueExpiredLeases(ctx, t1)
	if err != nil || len(rescued) != 1 || rescued[0] != out.Job.ID {
		t.Fatalf("expected lease rescue, got %v, err=%v", rescued, err)
	}

	claimedB, _ := loom.Backend().Claim(ctx, jobloom.ClaimRequest{
		Queue: "default", WorkerID: "worker-b", Limit: 1, LeaseDuration: 5 * time.Second, Now: t1,
	})
	if len(claimedB) != 1 || claimedB[0].Job.FencingToken <= claimedA[0].Job.FencingToken {
		t.Fatalf("expected higher fencing token on worker-b")
	}

	_, staleErr := loom.Backend().Complete(ctx, out.Job.ID, claimedA[0].Attempt.ID, claimedA[0].Job.FencingToken, nil, t1)
	if !jobloom.IsCode(staleErr, "fencing_mismatch") {
		t.Fatalf("expected fencing_mismatch, got %v", staleErr)
	}
}

func TestConformance_BatchRunRerunFailedAndHTTPAPI(t *testing.T) {
	ctx := context.Background()
	loom := jobloom.New(jobloom.WithServiceName("lifeops"), jobloom.WithMemory())

	run, err := loom.Backend().SubmitRun(ctx, jobloom.SubmitRunRequest{
		TaskType:    "sync.items",
		Queue:       "sync",
		MaxAttempts: 1,
		Items: []jobloom.SubmitRunItem{
			{ItemKey: "ok", Payload: json.RawMessage(`{"ok":true}`)},
			{ItemKey: "bad", Payload: json.RawMessage(`{"ok":false}`)},
		},
	}, time.Now().UTC())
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
	srv := httptest.NewServer(loom.HTTPHandler())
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
