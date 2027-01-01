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

func TestC35DynamicConfigLayeredMerge(t *testing.T) {
	ctx := t.Context()
	l := New(WithServiceName("ingest"))

	e1, err := l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeGlobal,
		ScopeID:   ConfigGlobalScopeID,
		Namespace: "crawler",
		Config:    json.RawMessage(`{"max_pages":5,"timeout_ms":3000,"nested":{"a":1,"b":2}}`),
		UpdatedBy: "ops",
	})
	checked(t, err)
	if e1.Revision != 1 || e1.UpdatedBy != "ops" {
		t.Fatalf("unexpected entry: %+v", e1)
	}

	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeService,
		ScopeID:   "ingest",
		Namespace: "crawler",
		Config:    json.RawMessage(`{"max_pages":10,"nested":{"b":3}}`),
	})
	checked(t, err)

	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeWorker,
		ScopeID:   "w1",
		Namespace: "crawler",
		Config:    json.RawMessage(`{"timeout_ms":null}`),
	})
	checked(t, err)

	// Stale expected_revision must fail with ErrInvalidTransition.
	wrongRev := int64(99)
	if _, err := l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType:        ConfigScopeGlobal,
		ScopeID:          ConfigGlobalScopeID,
		Namespace:        "crawler",
		Config:           json.RawMessage(`{"max_pages":6}`),
		ExpectedRevision: &wrongRev,
	}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition on stale expected_revision, got %v", err)
	}

	// Matching expected_revision succeeds and increments revision.
	rev1 := int64(1)
	e2, err := l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType:        ConfigScopeGlobal,
		ScopeID:          ConfigGlobalScopeID,
		Namespace:        "crawler",
		Config:           json.RawMessage(`{"max_pages":6,"timeout_ms":3000,"nested":{"a":1,"b":2}}`),
		ExpectedRevision: &rev1,
	})
	checked(t, err)
	if e2.Revision != 2 {
		t.Fatalf("expected revision 2, got %d", e2.Revision)
	}

	eff, err := l.GetEffectiveConfig(ctx, "crawler", "ingest", "default", "w1")
	checked(t, err)
	var got map[string]any
	checked(t, json.Unmarshal(eff.Config, &got))
	if got["max_pages"] != float64(10) {
		t.Fatalf("expected service override max_pages=10, got %v", got["max_pages"])
	}
	if _, exists := got["timeout_ms"]; exists {
		t.Fatalf("expected worker null patch to delete timeout_ms, got %v", got)
	}
	nested, _ := got["nested"].(map[string]any)
	if nested["a"] != float64(1) || nested["b"] != float64(3) {
		t.Fatalf("expected RFC 7396 recursive merge {a:1,b:3}, got %v", nested)
	}

	deleted, err := l.DeleteConfig(ctx, ConfigScopeWorker, "w1", "crawler")
	checked(t, err)
	if !deleted {
		t.Fatal("expected DeleteConfig to return true")
	}
}

func TestC36DynamicConfigSchemaAndSecretGuard(t *testing.T) {
	ctx := t.Context()
	l := New()

	// Built-in runtime schema cannot be overwritten.
	if _, err := l.RegisterConfigSchema(ctx, ConfigNamespaceRuntime, json.RawMessage(`{"type":"object"}`), ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument when overwriting runtime schema, got %v", err)
	}

	// Register custom schema.
	_, err := l.RegisterConfigSchema(ctx, "crawler", json.RawMessage(`{
		"type":"object",
		"additionalProperties":false,
		"required":["max_pages"],
		"properties":{
			"max_pages":{"type":"integer","minimum":1,"maximum":100},
			"mode":{"type":"string","enum":["fast","polite"]}
		}
	}`), "Crawler defaults")
	checked(t, err)

	// Invalid range, unknown field, missing required on global, invalid runtime field.
	badWrites := []UpsertConfigRequest{
		{ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: "crawler", Config: json.RawMessage(`{"max_pages":200}`)},
		{ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: "crawler", Config: json.RawMessage(`{"max_pages":10,"extra":true}`)},
		{ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: "crawler", Config: json.RawMessage(`{"mode":"fast"}`)},
		{ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: "crawler", Config: json.RawMessage(`{"max_pages":10,"mode":"invalid"}`)},
		{ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: ConfigNamespaceRuntime, Config: json.RawMessage(`{"local_limit":0}`)},
		{ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: ConfigNamespaceRuntime, Config: json.RawMessage(`{"unknown":1}`)},
	}
	for i, req := range badWrites {
		if _, err := l.UpsertConfig(ctx, req); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("case %d: expected ErrInvalidArgument, got %v", i, err)
		}
	}

	// Mandatory secret-key and credential-value guard across all namespaces.
	secretPayloads := []string{
		`{"api_key":"abc"}`,
		`{"nested":{"password":"123"}}`,
		`{"cookie":"sid=xyz"}`,
		`{"accessToken":"tok"}`,
		`{"header":"Bearer secretvalue"}`,
		`{"endpoint":"https://example:***@example.invalid/hook"}`,
	}
	for _, raw := range secretPayloads {
		if _, err := l.UpsertConfig(ctx, UpsertConfigRequest{
			ScopeType: ConfigScopeGlobal,
			ScopeID:   "default",
			Namespace: "custom",
			Config:    json.RawMessage(raw),
		}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("expected secret guard rejection for %s, got %v", raw, err)
		}
	}

	// Valid global + sparse worker override (omitting required max_pages) must succeed.
	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: "crawler",
		Config: json.RawMessage(`{"max_pages":20,"mode":"polite"}`),
	})
	checked(t, err)
	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeWorker, ScopeID: "w1", Namespace: "crawler",
		Config: json.RawMessage(`{"mode":"fast"}`),
	})
	checked(t, err)

	schemas, err := l.ListConfigSchemas(ctx)
	checked(t, err)
	if len(schemas) != 2 || schemas[0].Namespace != "crawler" || schemas[1].Namespace != ConfigNamespaceRuntime {
		t.Fatalf("unexpected schemas list: %+v", schemas)
	}
}

func TestC37RuntimeGlobalAndLocalLimitHotReload(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryBackend()
	l := New(
		WithBackend(store),
		WithServiceName("svc"),
		WithRuntime(RuntimeOptions{
			Concurrency:   2,
			PollInterval:  15 * time.Millisecond,
			LeaseDuration: 300 * time.Millisecond,
		}),
	)

	// 1. Atomic global_limit enforced at store Claim boundary across workers.
	_, err := l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeQueue, ScopeID: "default", Namespace: ConfigNamespaceRuntime,
		Config: json.RawMessage(`{"global_limit":1}`),
	})
	checked(t, err)
	_, err = l.Enqueue(ctx, "work", map[string]any{})
	checked(t, err)
	_, err = l.Enqueue(ctx, "work", map[string]any{})
	checked(t, err)
	c1, err := store.Claim(ctx, ClaimRequest{WorkerID: "w1", Queue: "default", Limit: 2})
	checked(t, err)
	if len(c1) != 1 {
		t.Fatalf("expected global_limit=1 to clamp claim to 1, got %d", len(c1))
	}
	c2, err := store.Claim(ctx, ClaimRequest{WorkerID: "w2", Queue: "default", Limit: 1})
	checked(t, err)
	if len(c2) != 0 {
		t.Fatalf("expected second worker blocked by global_limit=1, got %d", len(c2))
	}
	_, err = store.Complete(ctx, c1[0].Job.ID, c1[0].Attempt.ID, c1[0].Job.FencingToken, nil)
	checked(t, err)
	c3, err := store.Claim(ctx, ClaimRequest{WorkerID: "w2", Queue: "default", Limit: 1})
	checked(t, err)
	if len(c3) != 1 {
		t.Fatalf("expected second job claimable after first completes, got %d", len(c3))
	}
	_, err = store.Complete(ctx, c3[0].Job.ID, c3[0].Attempt.ID, c3[0].Job.FencingToken, nil)
	checked(t, err)

	// 2. Live draining hot reload + OnConfigChange callback.
	var reloaded atomic.Bool
	checked(t, l.OnConfigChange("crawler", func(_ context.Context, cfg EffectiveConfig) {
		reloaded.Store(string(cfg.Config) == `{"max_pages":15}`)
	}))
	var processed atomic.Int32
	checked(t, l.RegisterJob("work", func(_ context.Context, _ *Job) error {
		processed.Add(1)
		return nil
	}))
	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeService, ScopeID: "svc", Namespace: ConfigNamespaceRuntime,
		Config: json.RawMessage(`{"draining":true,"local_limit":1}`),
	})
	checked(t, err)

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- l.Start(runCtx) }()

	// Enqueue while draining: worker must not claim.
	_, err = l.Enqueue(ctx, "work", map[string]any{})
	checked(t, err)
	time.Sleep(120 * time.Millisecond)
	if processed.Load() != 0 {
		t.Fatalf("expected draining worker to pause claiming, processed=%d", processed.Load())
	}

	// Update custom namespace config and lift draining.
	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeGlobal, ScopeID: "default", Namespace: "crawler",
		Config: json.RawMessage(`{"max_pages":15}`),
	})
	checked(t, err)
	_, err = l.UpsertConfig(ctx, UpsertConfigRequest{
		ScopeType: ConfigScopeService, ScopeID: "svc", Namespace: ConfigNamespaceRuntime,
		Config: json.RawMessage(`{"draining":false,"local_limit":2}`),
	})
	checked(t, err)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (processed.Load() < 1 || !reloaded.Load()) {
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	checked(t, <-done)
	if processed.Load() != 1 {
		t.Fatalf("expected job processed after draining=false, got %d", processed.Load())
	}
	if !reloaded.Load() {
		t.Fatal("expected OnConfigChange to deliver the updated crawler defaults")
	}
}

type modeStubBackend struct {
	*MemoryBackend
	stubMode BackendMode
	wakeups  chan struct{}
}

func (m *modeStubBackend) Mode() BackendMode        { return m.stubMode }
func (m *modeStubBackend) Wakeups() <-chan struct{} { return m.wakeups }

func TestC38BackendAwareRuntimeDefaults(t *testing.T) {
	mem := New()
	if opts := mem.RuntimeOptions(); opts.PollInterval != 250*time.Millisecond || opts.SchedulerInterval != time.Second {
		t.Fatalf("memory defaults mismatch: %+v", opts)
	}

	sqliteStub := &modeStubBackend{MemoryBackend: NewMemoryBackend(), stubMode: BackendModeSQLite, wakeups: make(chan struct{}, 1)}
	if opts := New(WithBackend(sqliteStub)).RuntimeOptions(); opts.PollInterval != 750*time.Millisecond || opts.SchedulerInterval != 2*time.Second {
		t.Fatalf("sqlite defaults mismatch: %+v", opts)
	}

	pgNotify := &modeStubBackend{MemoryBackend: NewMemoryBackend(), stubMode: BackendModePostgres, wakeups: make(chan struct{}, 1)}
	if opts := New(WithBackend(pgNotify)).RuntimeOptions(); opts.PollInterval != 2*time.Second || opts.SchedulerInterval != 2*time.Second {
		t.Fatalf("postgres notify defaults mismatch: %+v", opts)
	}

	pgPoll := &modeStubBackend{MemoryBackend: NewMemoryBackend(), stubMode: BackendModePostgres, wakeups: nil}
	if opts := New(WithBackend(pgPoll)).RuntimeOptions(); opts.PollInterval != time.Second || opts.SchedulerInterval != 2*time.Second {
		t.Fatalf("postgres poll defaults mismatch: %+v", opts)
	}

	redisStub := &modeStubBackend{MemoryBackend: NewMemoryBackend(), stubMode: BackendModeRedis}
	if opts := New(WithBackend(redisStub)).RuntimeOptions(); opts.PollInterval != 500*time.Millisecond || opts.SchedulerInterval != 2*time.Second {
		t.Fatalf("redis defaults mismatch: %+v", opts)
	}

	// Resolve the backend default before checking the caller's TTL.
	shortTTL := RuntimeOptions{LeaderTTL: 3 * time.Second}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := New(WithBackend(sqliteStub), WithRuntime(shortTTL)).Start(ctx)
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "LeaderTTL") || !strings.Contains(err.Error(), "6s") {
		t.Fatalf("expected an actionable leader TTL error before startup, got %v", err)
	}
	shortTTL.SchedulerInterval = time.Second
	checked(t, shortTTL.defaultsFor(sqliteStub).validate())
	checked(t, RuntimeOptions{LeaderTTL: 6 * time.Second}.defaultsFor(sqliteStub).validate())

	// Explicit overrides always win.
	explicit := New(WithBackend(pgNotify), WithRuntime(RuntimeOptions{
		PollInterval:      123 * time.Millisecond,
		SchedulerInterval: 456 * time.Millisecond,
	})).RuntimeOptions()
	if explicit.PollInterval != 123*time.Millisecond || explicit.SchedulerInterval != 456*time.Millisecond {
		t.Fatalf("explicit override lost: %+v", explicit)
	}
}

func TestOpsConfigHTTPAPI(t *testing.T) {
	l := New()
	readOnly := l.HTTPHandler()

	// Default mount is read-only: POST /api/v1/configs must return 403.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/configs", bytes.NewBufferString(`{"scope_type":"global","scope_id":"default","config":{"global_limit":3}}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	readOnly.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on read-only mount, got %d (%s)", rec.Code, rec.Body.String())
	}

	// GET /api/v1/config-schemas exposes built-in runtime schema and rejects query params.
	rec = httptest.NewRecorder()
	readOnly.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/config-schemas", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on config-schemas, got %d", rec.Code)
	}
	var schemaResp struct {
		Schemas []struct {
			Namespace string `json:"namespace"`
		} `json:"schemas"`
	}
	checked(t, json.Unmarshal(rec.Body.Bytes(), &schemaResp))
	if len(schemaResp.Schemas) != 1 || schemaResp.Schemas[0].Namespace != ConfigNamespaceRuntime {
		t.Fatalf("unexpected schemas response: %+v", schemaResp)
	}

	rec = httptest.NewRecorder()
	readOnly.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/config-schemas?extra=1", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on unexpected query param, got %d", rec.Code)
	}

	// Authorized write mount allows upsert, enforces secret guard, and supports delete.
	rw := l.HTTPHandler(WithOpsWrites(), WithOpsAuthorizer(func(*http.Request, Permission) error { return nil }))

	req = httptest.NewRequest(http.MethodPost, "/api/v1/configs", bytes.NewBufferString(`{"scope_type":"queue","scope_id":"default","namespace":"runtime","config":{"global_limit":4},"updated_by":"admin"}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	rw.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on authorized config upsert, got %d (%s)", rec.Code, rec.Body.String())
	}

	// Secret key rejected with 400.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/configs", bytes.NewBufferString(`{"scope_type":"global","scope_id":"default","namespace":"app","config":{"password":"bad"}}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	rw.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for sensitive config key, got %d", rec.Code)
	}

	// List configs with filter.
	rec = httptest.NewRecorder()
	rw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/configs?namespace=runtime&scope_type=queue", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on list configs, got %d", rec.Code)
	}
	var listResp struct {
		Configs []struct {
			Revision int64 `json:"revision"`
		} `json:"configs"`
	}
	checked(t, json.Unmarshal(rec.Body.Bytes(), &listResp))
	if len(listResp.Configs) != 1 || listResp.Configs[0].Revision != 1 {
		t.Fatalf("unexpected configs list: %s", rec.Body.String())
	}

	// Delete config.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/configs/delete", bytes.NewBufferString(`{"scope_type":"queue","scope_id":"default","namespace":"runtime"}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	rw.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on delete config, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestConfigReloadReplacedLayer(t *testing.T) {
	l := New(WithRuntime(RuntimeOptions{Concurrency: 2, LeaseDuration: 450 * time.Millisecond, PollInterval: time.Minute}))
	ctx, stop := context.WithCancel(t.Context())
	seen := make(chan EffectiveConfig, 4)
	checked(t, l.OnConfigChange("runtime", func(_ context.Context, cfg EffectiveConfig) {
		seen <- cfg
	}))
	release := make(chan struct{})
	entered := make(chan struct{}, 2)
	checked(t, l.RegisterJob("held", func(context.Context, *Job) error {
		entered <- struct{}{}
		<-release
		return nil
	}))
	req := UpsertConfigRequest{ScopeType: ConfigScopeGlobal, Config: json.RawMessage(`{"draining":true}`)}
	_, err := l.UpsertConfig(ctx, req)
	checked(t, err)
	for range 2 {
		_, err := l.Enqueue(ctx, "held", nil)
		checked(t, err)
	}
	done := make(chan error, 1)
	go func() { done <- l.Start(ctx) }()
	defer func() {
		close(release)
		stop()
		checked(t, <-done)
	}()
	select {
	case initial := <-seen:
		if initial.Revision != 1 {
			t.Fatal("missing initial config")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing initial callback")
	}
	_, err = l.DeleteConfig(ctx, ConfigScopeGlobal, "default", "runtime")
	checked(t, err)
	req.Config = json.RawMessage(`{"draining":false}`)
	_, err = l.UpsertConfig(ctx, req)
	checked(t, err)
	for range 2 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("a worker remained asleep after replacing the layer")
		}
	}
}

func TestNestedConfigValidation(t *testing.T) {
	ctx := t.Context()
	l := New()
	for _, bad := range []string{
		`{"properties":{"page":{"type":"integer","minimum":"1"}}}`,
		`{"required":[1]}`,
		`{"properties":{"network":{"properties":{"cookie":{"type":"string"}}}}}`,
		`{"properties":{"proxy":{"type":"string","default":"redis://:***@example.invalid"}}}`,
		`{"properties":{"mode":{"enum":[]}}}`,
	} {
		if _, err := l.RegisterConfigSchema(ctx, "app", json.RawMessage(bad), ""); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("malformed or sensitive schema accepted: %v", err)
		}
	}
	_, err := l.RegisterConfigSchema(ctx, "app", json.RawMessage(`{
		"properties":{"nested":{"type":"object","required":["count"],"properties":{"count":{"type":"integer"}}}}
	}`), "")
	checked(t, err)
	req := UpsertConfigRequest{Namespace: "app", ScopeType: ConfigScopeGlobal, Config: json.RawMessage(`{"nested":{}}`)}
	if _, err := l.UpsertConfig(ctx, req); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("global nested required field not enforced")
	}
	req.ScopeType, req.ScopeID = ConfigScopeQueue, "fast"
	_, err = l.UpsertConfig(ctx, req)
	checked(t, err)
	for _, data := range []string{`{"global_limit":1.0}`, `{"local_limit":1e0}`} {
		_, err = l.UpsertConfig(ctx, UpsertConfigRequest{ScopeType: ConfigScopeGlobal, Config: json.RawMessage(data)})
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("accepted a number that the runtime cannot decode as int")
		}
	}
}

func TestConfigActionsRejectAmbiguousTargetsBeforeWrite(t *testing.T) {
	l := New()
	h := l.HTTPHandler(WithOpsWrites(), WithOpsAuthorizer(func(*http.Request, Permission) error { return nil }))
	for _, body := range []string{
		`{"scope_type":"global","config":{}}`,
		`{"scope_type":"global","scope_id":"","config":{}}`,
		`{"scope_type":"global","scope_id":"default","config":{},"namespace":""}`,
		`{"scope_type":"global","scope_id":"default","config":{},"expected_revision":null}`,
		`{"scope_type":"global","scope_id":"default","config":{},"expected_revision":1,"expected_revision":0}`,
		`{"SCOPE_TYPE":"global","scope_id":"default","config":{}}`,
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/api/v1/configs", bytes.NewBufferString(body)))
		if rec.Code != 400 {
			t.Errorf("ambiguous write returned %d", rec.Code)
		}
	}
	for _, path := range []string{"/api/v1/configs/delete", "/api/v1/configs/delete?unknown=1"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", path, bytes.NewBufferString(`{"scope_type":"global"}`)))
		if rec.Code != 400 {
			t.Errorf("ambiguous delete returned %d", rec.Code)
		}
	}
	entries, err := l.ListConfigs(t.Context(), ConfigFilter{})
	checked(t, err)
	if len(entries) != 0 {
		t.Fatal("invalid action mutated the store")
	}
}
