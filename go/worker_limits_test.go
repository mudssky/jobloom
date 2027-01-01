package jobloom

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWorkerRegistrationNormalization(t *testing.T) {
	r := WorkerRegistration{WorkerID: "worker", JobTypes: []string{}, Metadata: json.RawMessage(`{"n":1}`)}
	upsert, err := r.NormalizeUpsert()
	checked(t, err)
	beat, err := r.NormalizeHeartbeat()
	checked(t, err)
	if upsert.Queues == nil || beat.Queues != nil || beat.JobTypes == nil || upsert.Concurrency != 1 || beat.Concurrency != 0 {
		t.Fatal("only upsert may default omitted fields; explicit empty lists must survive")
	}
	r.Metadata[5] = '2'
	for _, got := range []WorkerRegistration{upsert, beat} {
		if string(got.Metadata) != `{"n":1}` || got.TTL != DefaultLease {
			t.Fatal("expected a metadata snapshot and a default lease")
		}
	}
	for _, invalid := range []WorkerRegistration{
		{WorkerID: "worker", TTL: -1}, {WorkerID: "worker", Metadata: json.RawMessage("{")},
	} {
		_, upsertErr := invalid.NormalizeUpsert()
		_, beatErr := invalid.NormalizeHeartbeat()
		if !errors.Is(upsertErr, ErrInvalidArgument) || !errors.Is(beatErr, ErrInvalidArgument) {
			t.Fatal("both registration paths must reject invalid metadata and TTL")
		}
	}
}

func TestWorkersHTTPAPI(t *testing.T) {
	ctx := t.Context()
	store, advance := controlledStore()
	_, err := store.UpsertWorker(ctx, WorkerRegistration{
		WorkerID:    "w_alpha",
		ServiceName: "ingest",
		Queues:      []string{"bulk", "default"},
		JobTypes:    []string{"crawl.a"},
		Concurrency: 4,
		Metadata:    json.RawMessage(`{"region":"PRIVATE_REGION","host":"PRIVATE_HOST"}`),
		Status:      WorkerStatusOnline,
		TTL:         time.Second,
	})
	checked(t, err)
	_, err = store.UpsertWorker(ctx, WorkerRegistration{
		WorkerID:    "w_beta",
		ServiceName: "ingest",
		Queues:      []string{"interactive"},
		JobTypes:    []string{"crawl.b"},
		Concurrency: 2,
		Metadata:    json.RawMessage(`{"secret":"PRIVATE_BETA"}`),
		Status:      WorkerStatusDraining,
		TTL:         time.Second,
	})
	checked(t, err)

	// Host SDK read retains metadata_json.
	l := New(WithServiceName("ingest"), WithBackend(store))
	sdkWorkers, err := l.ListWorkers(ctx, WorkerFilter{})
	checked(t, err)
	if len(sdkWorkers) != 2 || !strings.Contains(string(sdkWorkers[0].Metadata), "PRIVATE_REGION") {
		t.Fatalf("SDK ListWorkers did not preserve host metadata: %+v", sdkWorkers)
	}

	// ReadOnlyHTTPHandler without registered business handlers must serve /api/v1/workers.
	ro := ReadOnlyHTTPHandler(store, l.Health)
	raw := opsRequest(t, ro, "GET", "workers", "", 200)
	if strings.Contains(string(raw), "metadata_json") {
		t.Fatalf("public /api/v1/workers exposed metadata_json: %s", raw)
	}
	var resp struct {
		Workers []workerView `json:"workers"`
	}
	checked(t, json.Unmarshal(raw, &resp))
	if len(resp.Workers) != 2 || resp.Workers[0].WorkerID != "w_alpha" || resp.Workers[1].WorkerID != "w_beta" {
		t.Fatalf("unexpected workers response: %+v", resp.Workers)
	}

	// Exact conjunctive filtering.
	rawFiltered := opsRequest(t, ro, "GET", "workers?status=online&queue=bulk&job_type=crawl.a", "", 200)
	resp.Workers = nil
	checked(t, json.Unmarshal(rawFiltered, &resp))
	if len(resp.Workers) != 1 || resp.Workers[0].WorkerID != "w_alpha" {
		t.Fatalf("unexpected filtered workers: %+v", resp.Workers)
	}

	// Advance past TTL: both online and draining workers must project as offline.
	advance(time.Second)
	rawOnline := opsRequest(t, ro, "GET", "workers?status=online", "", 200)
	if strings.TrimSpace(string(rawOnline)) != `{"workers":[]}` {
		t.Fatalf("expected empty online list after TTL expiry, got %s", rawOnline)
	}
	rawOffline := opsRequest(t, ro, "GET", "workers?status=offline", "", 200)
	resp.Workers = nil
	checked(t, json.Unmarshal(rawOffline, &resp))
	if len(resp.Workers) != 2 || resp.Workers[0].Status != WorkerStatusOffline || resp.Workers[1].Status != WorkerStatusOffline {
		t.Fatalf("expected both expired workers projected offline: %+v", resp.Workers)
	}

	// Enforce ops:read authorization before query validation.
	authDeny := l.HTTPHandler(WithOpsAuthorizer(func(_ *http.Request, p Permission) error {
		if p == OpsRead {
			return ErrForbidden
		}
		return nil
	}))
	opsRequest(t, authDeny, "GET", "workers?invalid=1", "", 403)

	authMissing := l.HTTPHandler(WithOpsAuthorizer(func(_ *http.Request, _ Permission) error {
		return ErrUnauthorized
	}))
	w := httptest.NewRecorder()
	authMissing.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/workers?invalid=1", nil))
	if w.Code != 401 || w.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("expected 401 with Bearer challenge, got %d (%q)", w.Code, w.Header().Get("WWW-Authenticate"))
	}

	// Strict query validation: unknown, duplicate, empty, malformed or bare separators must 400.
	for _, bad := range []string{
		"workers?limit=5",
		"workers?cursor=abc",
		"workers?extra=1",
		"workers?status=online&status=offline",
		"workers?queue=a&queue=b",
		"workers?job_type=a&job_type=b",
		"workers?status=unknown",
		"workers?status=",
		"workers?queue=",
		"workers?job_type=",
		"workers?&",
		"workers?status=online&",
		"workers?&status=online",
	} {
		body := opsRequest(t, ro, "GET", bad, "", 400)
		var ce CodedError
		checked(t, json.Unmarshal(body, &ce))
		if ce.Code != ErrInvalidArgument.Code {
			t.Fatalf("%s: got code %q, want invalid_argument", bad, ce.Code)
		}
	}
}

func TestLoomWorkerAutoRegistrationLifecycle(t *testing.T) {
	ctx := t.Context()

	t.Run("registers heartbeats and deregisters", func(t *testing.T) {
		store, advance := controlledStore()
		app := New(
			WithServiceName("crawler"),
			WithBackend(store),
			WithFairQueues("q_fast", "q_bulk"),
			WithWorkerMetadata(json.RawMessage(`{"version":"1.0"}`)),
			WithRuntime(RuntimeOptions{
				Concurrency:     3,
				LeaseDuration:   90 * time.Millisecond,
				PollInterval:    20 * time.Millisecond,
				ShutdownTimeout: time.Second,
			}),
		)
		checked(t, app.RegisterJob("crawl.b", func(context.Context, *Job) error { return nil }))
		checked(t, app.RegisterJob("crawl.a", func(context.Context, *Job) error { return nil }))

		stop, done := startTest(t, app)

		// Verify initial registration fields.
		var first Worker
		eventually(t, func() bool {
			workers, err := app.ListWorkers(ctx, WorkerFilter{Status: WorkerStatusOnline})
			if err != nil || len(workers) != 1 {
				return false
			}
			first = workers[0]
			return true
		})
		if first.ServiceName != "crawler" || first.Concurrency != 3 ||
			!slices.Equal(first.Queues, []string{"q_fast", "q_bulk"}) ||
			!slices.Equal(first.JobTypes, []string{"crawl.a", "crawl.b"}) ||
			string(first.Metadata) != `{"version":"1.0"}` {
			t.Fatalf("unexpected auto-registered worker: %+v", first)
		}

		// Advance clock and wait for automatic heartbeat at LeaseDuration/3 to extend ExpiresAt.
		advance(50 * time.Millisecond)
		eventually(t, func() bool {
			workers, err := app.ListWorkers(ctx, WorkerFilter{})
			return err == nil && len(workers) == 1 && workers[0].ExpiresAt.After(first.ExpiresAt)
		})

		// Graceful shutdown must deregister the worker to offline.
		stop()
		checked(t, receive(t, done))
		workers, err := app.ListWorkers(ctx, WorkerFilter{})
		checked(t, err)
		if len(workers) != 1 || workers[0].Status != WorkerStatusOffline {
			t.Fatalf("expected worker offline after shutdown, got %+v", workers)
		}
	})

	t.Run("scheduler only does not register worker", func(t *testing.T) {
		store, _ := controlledStore()
		app := New(WithBackend(store), WithRuntime(RuntimeOptions{
			SchedulerOnly:   true,
			LeaseDuration:   90 * time.Millisecond,
			ShutdownTimeout: time.Second,
		}))
		stop, done := startTest(t, app)
		workers, err := app.ListWorkers(ctx, WorkerFilter{})
		checked(t, err)
		if len(workers) != 0 {
			t.Fatalf("SchedulerOnly instance must not register worker: %+v", workers)
		}
		stop()
		checked(t, receive(t, done))
	})

	t.Run("invalid worker metadata fails Start", func(t *testing.T) {
		app := New(WithWorkerMetadata(json.RawMessage(`{invalid`)))
		if err := app.Start(ctx); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for malformed metadata, got %v", err)
		}
	})
}

func TestHandlerSetPhaseAndPermanentWithCode(t *testing.T) {
	ctx := t.Context()

	// Calling SetPhase outside a JobHandler fails with ErrInvalidTransition; invalid labels fail with ErrInvalidArgument.
	if err := SetPhase(ctx, ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty phase: got %v", err)
	}
	if err := SetPhase(ctx, strings.Repeat("a", 65)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("overlong phase: got %v", err)
	}
	if err := SetPhase(ctx, "bad\nphase"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("control char phase: got %v", err)
	}
	if err := SetPhase(ctx, "\xff"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid UTF-8 phase: got %v", err)
	}
	if err := SetPhase(ctx, "valid_phase"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("outside handler phase: got %v", err)
	}

	t.Run("SetPhase and valid PermanentWithCode", func(t *testing.T) {
		store := NewMemoryBackend()
		app := New(WithBackend(store))
		checked(t, app.RegisterJob("crawl", func(hctx context.Context, j *Job) error {
			if err := SetPhase(hctx, "fetch_page_1"); err != nil {
				return err
			}
			if err := SetPhase(hctx, "page_3_of_10"); err != nil {
				return err
			}
			return PermanentWithCode("auth_required", errors.New("credentials expired"))
		}))
		enq, err := app.Enqueue(ctx, "crawl", nil, WithMaxAttempts(3))
		checked(t, err)
		n, err := app.RunOnce(ctx, "default", 1)
		checked(t, err)
		if n != 1 {
			t.Fatalf("expected 1 settled job, got %d", n)
		}
		job, err := store.GetJob(ctx, enq.Job.ID)
		checked(t, err)
		if job.Status != JobStatusDead || job.Attempts != 1 || job.Phase != "page_3_of_10" || job.LastErrorCode != "auth_required" {
			t.Fatalf("unexpected settled job: %+v", job)
		}
		attempts, err := store.ListAttempts(ctx, enq.Job.ID, Page{Limit: 10})
		checked(t, err)
		if len(attempts) != 1 || attempts[0].Status != AttemptStatusFailed ||
			attempts[0].Phase != "page_3_of_10" || attempts[0].ErrorCode != "auth_required" {
			t.Fatalf("unexpected attempt: %+v", attempts)
		}
	})

	t.Run("invalid PermanentWithCode falls back safely to handler_error without retrying", func(t *testing.T) {
		for _, badCode := range []string{"", "UPPER_CASE", "has space", "1starts_with_digit", strings.Repeat("a", 65), "bad/slash"} {
			store := NewMemoryBackend()
			app := New(WithBackend(store))
			code := badCode
			checked(t, app.RegisterJob("task", func(context.Context, *Job) error {
				return PermanentWithCode(code, errors.New("boom"))
			}))
			enq, err := app.Enqueue(ctx, "task", nil, WithMaxAttempts(3))
			checked(t, err)
			_, err = app.RunOnce(ctx, "default", 1)
			checked(t, err)
			job, err := store.GetJob(ctx, enq.Job.ID)
			checked(t, err)
			if job.Status != JobStatusDead || job.Attempts != 1 || job.LastErrorCode != "handler_error" {
				t.Fatalf("code=%q: expected dead with handler_error fallback, got status=%s attempts=%d code=%q",
					code, job.Status, job.Attempts, job.LastErrorCode)
			}
		}
	})

	t.Run("SetPhase propagates fencing mismatch when lease is revoked", func(t *testing.T) {
		store := NewMemoryBackend()
		app := New(WithBackend(store))
		var setErr error
		checked(t, app.RegisterJob("fenced", func(hctx context.Context, j *Job) error {
			if _, err := store.CancelJob(ctx, j.ID); err != nil {
				return err
			}
			setErr = SetPhase(hctx, "too_late")
			return nil
		}))
		_, err := app.Enqueue(ctx, "fenced", nil)
		checked(t, err)
		_, runErr := app.RunOnce(ctx, "default", 1)
		if !errors.Is(setErr, ErrFencingMismatch) {
			t.Fatalf("expected ErrFencingMismatch from SetPhase after cancel, got %v", setErr)
		}
		if !errors.Is(runErr, ErrFencingMismatch) {
			t.Fatalf("expected ErrFencingMismatch from RunOnce completion, got %v", runErr)
		}
	})
}

func TestLoomResourceLimitFacadeAndValidation(t *testing.T) {
	ctx := t.Context()
	app := New()

	// Validation rejections.
	zero := 0
	neg := -time.Millisecond
	subMs := 500 * time.Microsecond
	pos := 2
	for _, bad := range []ResourceLimit{
		{ResourceKey: "", MaxConcurrency: &pos},
		{ResourceKey: "site:a"},
		{ResourceKey: "site:a", MaxConcurrency: &zero},
		{ResourceKey: "site:a", MinInterval: &neg},
		{ResourceKey: "site:a", MinInterval: &subMs},
	} {
		if _, err := app.SetResourceLimit(ctx, bad); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for %+v, got %v", bad, err)
		}
	}

	// Zero MinInterval is a valid explicit value (distinct from nil).
	zeroDur := time.Duration(0)
	rl, err := app.SetResourceLimit(ctx, ResourceLimit{ResourceKey: "site:zero", MinInterval: &zeroDur})
	checked(t, err)
	if rl.MinInterval == nil || *rl.MinInterval != 0 || rl.MaxConcurrency != nil {
		t.Fatalf("unexpected zero-interval limit: %+v", rl)
	}

	// Facade CRUD + WithConcurrencyKey enqueue option.
	cap1 := 1
	_, err = app.SetResourceLimit(ctx, ResourceLimit{ResourceKey: "site:a", MaxConcurrency: &cap1})
	checked(t, err)
	got, err := app.GetResourceLimit(ctx, "site:a")
	checked(t, err)
	if got == nil || got.MaxConcurrency == nil || *got.MaxConcurrency != 1 {
		t.Fatalf("unexpected GetResourceLimit result: %+v", got)
	}
	all, err := app.ListResourceLimits(ctx)
	checked(t, err)
	if len(all) != 2 || all[0].ResourceKey != "site:a" || all[1].ResourceKey != "site:zero" {
		t.Fatalf("unexpected ListResourceLimits result: %+v", all)
	}
	enq, err := app.Enqueue(ctx, "fetch", map[string]int{"x": 1}, WithConcurrencyKey("site:a"))
	checked(t, err)
	if enq.Job.ConcurrencyKey != "site:a" {
		t.Fatalf("WithConcurrencyKey did not persist: %+v", enq.Job)
	}
	ok, err := app.DeleteResourceLimit(ctx, "site:a")
	checked(t, err)
	if !ok {
		t.Fatal("expected DeleteResourceLimit to return true")
	}
}
