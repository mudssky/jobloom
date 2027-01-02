package conformance

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func layeredConfig(s *scenario) {
	app := jl.New(jl.WithBackend(s.Store))
	peer := jl.New(jl.WithBackend(s.Peer))
	for _, layer := range []struct {
		scope     jl.ConfigScopeType
		id, patch string
	}{
		{jl.ConfigScopeGlobal, "default", `{"max_pages":5,"timeout_ms":3000,"nested":{"a":1,"b":2}}`},
		{jl.ConfigScopeService, "ingest", `{"max_pages":10,"nested":{"b":3}}`},
		{jl.ConfigScopeWorker, "w1", `{"timeout_ms":null}`},
	} {
		entry, err := app.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
			ScopeType: layer.scope, ScopeID: layer.id, Namespace: "crawler", Config: json.RawMessage(layer.patch),
		})
		s.check(err)
		s.want(entry.Revision == 1, "new layer revision")
	}
	stale := int64(99)
	_, err := peer.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
		ScopeType: jl.ConfigScopeGlobal, Namespace: "crawler", Config: json.RawMessage(`{"max_pages":6}`), ExpectedRevision: &stale,
	})
	s.code(err, jl.ErrInvalidTransition.Code)
	eff, err := peer.GetEffectiveConfig(s.ctx, "crawler", "ingest", "default", "w1")
	s.check(err)
	s.want(string(eff.Config) == `{"max_pages":10,"nested":{"a":1,"b":3}}`, "layered merge or null removal failed")
	deleted, err := peer.DeleteConfig(s.ctx, jl.ConfigScopeWorker, "w1", "crawler")
	s.check(err)
	s.want(deleted, "missing worker override")

	_, err = app.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
		ScopeType: jl.ConfigScopeGlobal, Config: json.RawMessage(`{"draining":true}`),
	})
	s.check(err)
	store := s.Peer.(jl.ConfigStore)
	for _, scope := range []jl.ConfigScopeType{jl.ConfigScopeGlobal, jl.ConfigScopeQueue} {
		for _, id := range []string{"   ", "bad\tid"} {
			_, err := store.GetConfig(s.ctx, scope, id, "")
			s.code(err, jl.ErrInvalidArgument.Code)
			_, err = store.DeleteConfig(s.ctx, scope, id, "")
			s.code(err, jl.ErrInvalidArgument.Code)
		}
	}
	global, err := store.GetConfig(s.ctx, jl.ConfigScopeGlobal, "", "")
	s.check(err)
	s.want(global != nil && global.ScopeID == "default" && global.Namespace == "runtime", "lost SDK defaults")
	for _, tc := range []struct{ patch, want string }{
		{`{}`, `{"draining":true}`},
		{`{"draining":null}`, `{}`},
		{`{"draining":false}`, `{"draining":false}`},
	} {
		_, err := app.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
			ScopeType: jl.ConfigScopeQueue, ScopeID: "bulk", Config: json.RawMessage(tc.patch),
		})
		s.check(err)
		runtimeConfig, err := peer.GetEffectiveConfig(s.ctx, "runtime", "ingest", "bulk", "w1")
		s.check(err)
		s.want(string(runtimeConfig.Config) == tc.want, "draining override "+tc.patch)
	}

	// An absent row must also participate in compare-and-set across connections.
	zero := int64(0)
	req := jl.UpsertConfigRequest{ScopeType: jl.ConfigScopeQueue, ScopeID: "new", ExpectedRevision: &zero}
	var left, right error
	race(func() { _, left = app.UpsertConfig(s.ctx, req) }, func() { _, right = peer.UpsertConfig(s.ctx, req) })
	if left == nil {
		left, right = right, left
	}
	s.check(right)
	s.code(left, jl.ErrInvalidTransition.Code)
}

func configSchema(s *scenario) {
	app := jl.New(jl.WithBackend(s.Store))
	peer := jl.New(jl.WithBackend(s.Peer))
	_, err := app.RegisterConfigSchema(s.ctx, "crawler", json.RawMessage(
		`{"type":"object","additionalProperties":false,"properties":{"max_pages":{"type":"integer","minimum":1,"maximum":100}}}`), "")
	s.check(err)
	for _, tc := range []struct{ ns, config string }{
		{"crawler", `{"max_pages":200}`},
		{"crawler", `{"api_key":"plain"}`},
		{"custom", `{"items":[{"apiKey":"plain"}]}`},
		{"runtime", `{"local_limit":0}`},
	} {
		_, err := peer.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
			ScopeType: jl.ConfigScopeGlobal, Namespace: tc.ns, Config: json.RawMessage(tc.config),
		})
		s.code(err, jl.ErrInvalidArgument.Code)
	}
	row, err := peer.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
		ScopeType: jl.ConfigScopeGlobal, Namespace: "crawler", Config: json.RawMessage(`{"max_pages":20}`),
	})
	s.check(err)
	s.want(row.Revision == 1, "invalid writes must not advance revisions")
	// A backend is also a public write boundary, even without the facade.
	raw := s.Store.(jl.ConfigStore)
	_, err = raw.UpsertConfigSchema(s.ctx, "runtime", json.RawMessage(`{}`), "")
	s.code(err, jl.ErrInvalidArgument.Code)
	for _, ns := range []string{"runtime", "crawler"} {
		_, err = raw.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
			ScopeType: jl.ConfigScopeGlobal, Namespace: ns, Config: json.RawMessage(`{"max_pages":101}`),
		})
		s.code(err, jl.ErrInvalidArgument.Code)
	}
	schemas, err := peer.ListConfigSchemas(s.ctx)
	s.check(err)
	s.want(len(schemas) == 2 && schemas[0].Namespace == "crawler" && schemas[1].Namespace == "runtime", "schema inventory")
	_, source, _, _ := runtime.Caller(0)
	expected, err := os.ReadFile(filepath.Join(filepath.Dir(source), "../../../spec/v1/conformance/runtime-schema.json"))
	s.check(err)
	var got, want map[string]any
	s.check(json.Unmarshal(schemas[1].Schema, &got))
	s.check(json.Unmarshal(expected, &want))
	s.want(reflect.DeepEqual(got, want), "built-in runtime schema differs from C36")
}

func runtimeLimit(s *scenario) {
	app := jl.New(jl.WithBackend(s.Store))
	_, err := app.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
		ScopeType: jl.ConfigScopeQueue, ScopeID: "default", Config: json.RawMessage(`{"global_limit":1}`),
	})
	s.check(err)
	first := s.enqueue(jl.EnqueueRequest{Priority: 1}).Job
	second := s.enqueue(jl.EnqueueRequest{}).Job
	c := s.claim("a", 2, first.ID)[0]
	s.claim("b", 1)
	s.complete(c)
	s.claim("b", 1, second.ID)
	_, err = app.UpsertConfig(s.ctx, jl.UpsertConfigRequest{
		ScopeType: jl.ConfigScopeGlobal, Config: json.RawMessage(`{"global_limit":1}`),
	})
	s.check(err)
	s.enqueue(jl.EnqueueRequest{Queue: "other"})
	blocked, err := s.Store.Claim(s.ctx, jl.ClaimRequest{Queue: "other", WorkerID: "a"})
	s.check(err)
	s.want(len(blocked) == 0, "global limit must include running jobs on other queues")
}

func runtimeDefaults(s *scenario) {
	opts := jl.New(jl.WithBackend(s.Store)).RuntimeOptions()
	poll := map[jl.BackendMode]int{jl.BackendModeMemory: 250, jl.BackendModeSQLite: 750, jl.BackendModePostgres: 1000, jl.BackendModeRedis: 500}
	tick := 2 * time.Second
	if s.Store.Mode() == jl.BackendModeMemory {
		tick = time.Second
	}
	s.want(opts.PollInterval == time.Duration(poll[s.Store.Mode()])*time.Millisecond && opts.SchedulerInterval == tick, "backend defaults")
	opts = jl.New(jl.WithBackend(s.Store), jl.WithRuntime(jl.RuntimeOptions{PollInterval: 123 * time.Millisecond, SchedulerInterval: 456 * time.Millisecond})).RuntimeOptions()
	s.want(opts.PollInterval == 123*time.Millisecond && opts.SchedulerInterval == 456*time.Millisecond, "explicit intervals")
}
