package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	rdb "github.com/redis/go-redis/v9"
)

func TestConfigSafety(t *testing.T) {
	cfg := Config{URL: "endpoint-sentinel", Fallback: jl.FallbackMemory}
	serialized, err := json.Marshal(cfg)
	check(t, err)
	if strings.Contains(fmt.Sprintf("%v %#v %s", cfg, cfg, serialized), cfg.URL) {
		t.Fatal("public configuration output exposed the Redis endpoint")
	}
	for _, invalid := range []string{
		cfg.URL,
		"redis://example.invalid/-1",
		"redis://example.invalid?pool_size=2147483648",
		"redis://example.invalid?max_idle_conns=-1",
		"rediss://example.invalid?skip_verify=true",
	} {
		_, err := clientOptions(invalid)
		code(t, err, jl.ErrInvalidArgument)
		if strings.Contains(err.Error(), invalid) {
			t.Fatal("public validation error exposed the Redis endpoint")
		}
	}
	for _, invalid := range []Config{
		{KeyPrefix: "bad/key"}, {KeyPrefix: strings.Repeat("x", 129)}, {HistoryLimit: -1},
		{HistoryLimit: 1001}, {Fallback: "implicit"}, {ReadOnly: true, Fallback: jl.FallbackMemory},
	} {
		invalid.URL = "redis://example.invalid"
		_, err := Open(t.Context(), invalid)
		code(t, err, jl.ErrInvalidArgument)
	}
}

func TestReaderUsesOnlyReadOnlyScripts(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	cfg.ReadOnly = true
	reader := open(t, cfg)
	if reader.ScheduleAvailable() {
		t.Fatal("read-only instance advertised itself as an active scheduler")
	}
	hook := &recordCommands{}
	reader.client.AddHook(hook)
	rows, err := reader.ListJobs(ctx, jl.JobFilter{})
	check(t, err)
	if len(rows) != 0 {
		t.Fatal("expected a fresh namespace")
	}
	_, err = reader.Enqueue(ctx, jl.EnqueueRequest{JobType: "blocked"})
	code(t, err, jl.ErrForbidden)
	_, err = reader.Claim(ctx, jl.ClaimRequest{WorkerID: "blocked"})
	code(t, err, jl.ErrForbidden)
	_, err = reader.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "blocked", Items: []jl.SubmitRunItem{{}}})
	code(t, err, jl.ErrForbidden)
	_, err = reader.UpsertSchedule(ctx, jl.Every("blocked", time.Second), nil)
	code(t, err, jl.ErrForbidden)
	_, err = reader.TryAcquire(ctx, "scheduler", "blocked", time.Second)
	code(t, err, jl.ErrForbidden)
	code(t, reader.CacheSet(ctx, "blocked", json.RawMessage("null"), nil), jl.ErrForbidden)
	_, err = reader.RescueExpiredLeases(ctx)
	code(t, err, jl.ErrForbidden)
	_, err = reader.RescueScheduleLeases(ctx)
	code(t, err, jl.ErrForbidden)
	_, err = reader.Cleanup(ctx, jl.RetentionPolicy{Jobs: time.Millisecond})
	code(t, err, jl.ErrForbidden)

	cfg.ReadOnly = false
	writer := open(t, cfg)
	if n, err := writer.client.Exists(ctx, cfg.KeyPrefix+":v1/version").Result(); err != nil || n != 0 {
		t.Fatal("read-only operations initialized a namespace")
	}
	j := disposable(t, writer, jl.PriorityNormal, time.Time{})
	_, err = reader.CancelJob(ctx, j.ID)
	code(t, err, jl.ErrForbidden)
	found, err := reader.GetJob(ctx, j.ID)
	check(t, err)
	if found.Status != jl.JobStatusPending || found.ID != j.ID {
		t.Fatal("viewer modified or failed to read the writer's job")
	}
	check(t, writer.CacheSet(ctx, "cached", json.RawMessage("null"), nil))
	value, err := reader.CacheGet(ctx, "cached")
	check(t, err)
	if string(value) != "null" {
		t.Fatal("JSON null treated as a miss")
	}
	value, err = reader.CacheGet(ctx, "absent")
	check(t, err)
	if value != nil {
		t.Fatal("missing cache value treated as JSON null")
	}
	if len(hook.names) != 4 {
		t.Fatal("unexpected client commands issued by read-only viewer")
	}
	for _, name := range hook.names {
		if name != "eval_ro" {
			t.Fatal("read-only viewer sent a non-EVAL_RO command")
		}
	}
}

func TestCancellationAtTokenCeiling(t *testing.T) {
	cfg := config(t)
	b := open(t, cfg)
	conformance.RunTokenBoundary(t, b, seedToken(t, b))
}

func seedToken(t *testing.T, b *Backend) func(string, int64) {
	return func(id string, token int64) {
		key := b.prefix + ":v1/jobs"
		raw, err := b.client.HGet(t.Context(), key, id).Bytes()
		if err != nil {
			t.Fatal("cannot read fixture")
		}
		var row map[string]json.RawMessage
		check(t, json.Unmarshal(raw, &row))
		row["fencing_token"] = json.RawMessage(fmt.Sprintf(`"%d"`, token))
		raw, err = json.Marshal(row)
		check(t, err)
		if err = b.client.HSet(t.Context(), key, id, raw).Err(); err != nil {
			t.Fatal("cannot seed fixture")
		}
	}
}

// Record command names only; arguments could contain credentials or payloads.
type recordCommands struct{ names []string }

func (*recordCommands) DialHook(next rdb.DialHook) rdb.DialHook { return next }
func (*recordCommands) ProcessPipelineHook(next rdb.ProcessPipelineHook) rdb.ProcessPipelineHook {
	return next
}
func (h *recordCommands) ProcessHook(next rdb.ProcessHook) rdb.ProcessHook {
	return func(ctx context.Context, cmd rdb.Cmder) error {
		h.names = append(h.names, cmd.Name())
		return next(ctx, cmd)
	}
}

func TestUnknownLayoutRefusesFallback(t *testing.T) {
	cfg := config(t)
	// Set only this test's marker, with a short expiry. Never change the
	// deployed script, server ACLs, replication, or global keyspace.
	writer := open(t, cfg)
	ok, err := writer.client.SetNX(t.Context(), cfg.KeyPrefix+":v1/version", "future", 30*time.Second).Result()
	if err != nil || !ok {
		t.Fatal("unable to set test namespace marker")
	}
	cfg.Fallback = jl.FallbackMemory
	b, err := Open(t.Context(), cfg)
	if b != nil {
		_ = b.Close()
		t.Fatal("unknown layout was accepted")
	}
	code(t, err, jl.ErrInvalidTransition)
}

func TestExactBusinessJSONAndWideTokens(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	b := open(t, cfg)
	const payload = `{"created_at":"自定义","value":9007199254740993,"empty":[],"result_json":null}`
	const wide = 9007199254740993
	out, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Payload: json.RawMessage(payload)})
	check(t, err)
	// Advance only this test's pending record to the IEEE-754 precision
	// boundary. No index or live attempt depends on its current token.
	key := cfg.KeyPrefix + ":v1/jobs"
	raw, err := b.client.HGet(ctx, key, out.Job.ID).Bytes()
	if err != nil {
		t.Fatal("unable to read test row")
	}
	var row map[string]json.RawMessage
	check(t, json.Unmarshal(raw, &row))
	row["fencing_token"] = json.RawMessage(`"9007199254740992"`)
	raw, err = json.Marshal(row)
	check(t, err)
	if err := b.client.HSet(ctx, key, out.Job.ID, raw).Err(); err != nil {
		t.Fatal("unable to initialize test token")
	}
	c := claim(t, b)
	if c.Job.FencingToken != wide || c.Attempt.FencingToken != wide || c.Attempt.AttemptNo != wide || string(c.Job.Payload) != payload {
		t.Fatal("lost precision or rewrote embedded JSON")
	}
	_, err = b.Complete(ctx, c.Job.ID, c.Attempt.ID, wide-1, nil)
	code(t, err, jl.ErrFencingMismatch)
	completed, err := b.Complete(ctx, c.Job.ID, c.Attempt.ID, wide, json.RawMessage(payload))
	check(t, err)
	if string(completed.Result) != payload {
		t.Fatal("completion changed the business result")
	}
	h := jl.New(jl.WithBackend(b)).HTTPHandler()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+c.Job.ID+"/attempts", nil))
	var view struct {
		Attempts []struct {
			Token string `json:"fencing_token"`
			No    string `json:"attempt_no"`
		} `json:"attempts"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &view))
	if w.Code != http.StatusOK || len(view.Attempts) != 1 || view.Attempts[0].Token != "9007199254740993" ||
		view.Attempts[0].No != "9007199254740993" {
		t.Fatal("HTTP view did not retain decimal-string attempt identifiers")
	}
}

func TestHistoryLimitKeepsLiveRuns(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	cfg.HistoryLimit = 1
	b := open(t, cfg)
	def := jl.Every("daily", time.Hour)
	def.AllowConcurrent = true
	_, err := b.UpsertSchedule(ctx, def, nil)
	check(t, err)
	manual := func() jl.ScheduleRun {
		run, err := b.ClaimScheduleRun(ctx, jl.ScheduleClaim{ScheduleID: def.ID, InstanceID: "a", TriggerSource: jl.TriggerManual})
		check(t, err)
		return run
	}
	finish := func(run jl.ScheduleRun) {
		_, err := b.FinishScheduleRun(ctx, run.Owner(), jl.ScheduleRunCompleted, "", "")
		check(t, err)
	}
	live := manual()
	for range 3 {
		finish(manual())
	}
	rows, err := b.ListScheduleRuns(ctx, def.ID, jl.Page{})
	check(t, err)
	if len(rows) != 2 || rows[0].ID != live.ID && rows[1].ID != live.ID {
		t.Fatal("history retention trimmed a live schedule lease")
	}
	check(t, b.HeartbeatScheduleRun(ctx, live.Owner(), time.Minute))
	finish(live)
	rows, err = b.ListScheduleRuns(ctx, def.ID, jl.Page{})
	check(t, err)
	if len(rows) != 1 || rows[0].Status != jl.ScheduleRunCompleted {
		t.Fatal("terminal history cap not enforced")
	}
}

func TestBoundedPromotionPreservesPriority(t *testing.T) {
	ctx := t.Context()
	b := open(t, config(t))
	now, err := b.Now(ctx)
	check(t, err)
	due := now.Add(500 * time.Millisecond)
	requests := make([]jl.EnqueueRequest, 513)
	for i := range requests {
		requests[i] = jl.EnqueueRequest{JobType: "fetch", RunAt: due}
	}
	last := &requests[len(requests)-1]
	last.RunAt = due.Add(time.Millisecond)
	last.Priority = jl.PriorityUrgent
	jobs, err := b.EnqueueBatch(ctx, requests)
	check(t, err)
	eventually(t, "server did not advance", func() bool {
		now, err := b.Now(ctx)
		check(t, err)
		return !now.Before(last.RunAt)
	})
	first := claim(t, b)
	if len(jobs) != 513 || first.Job.ID != jobs[512].ID || first.Job.Priority != jl.PriorityUrgent {
		t.Fatal("claim skipped urgent work behind the bounded promotion page")
	}
	stats, err := b.QueueStats(ctx)
	check(t, err)
	if len(stats) != 1 || stats[0].Pending != 512 || stats[0].Running != 1 {
		t.Fatal("housekeeping replayed or dropped an actual claim")
	}
}

func TestLocalRetryCacheAndRescueRemainLocal(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	link, proxy := proxied(t, cfg, false)
	proxy.Fallback = jl.FallbackMemory
	a, b := open(t, proxy), open(t, cfg)
	app := jl.New(jl.WithBackend(a))
	check(t, app.RegisterJob("fetch", func(_ context.Context, j *jl.Job) error {
		if j.Attempts == 1 {
			return jl.RetryAfter(0, nil)
		}
		return jl.Permanent(nil)
	}, jl.WithCache(jl.CachePolicy{TTL: time.Minute})))
	enqueue := func() jl.Job {
		out, err := app.Enqueue(ctx, "fetch", nil, jl.WithDisposable(), jl.WithDedupKey("one"), jl.WithCacheKey("v1:item"))
		check(t, err)
		return out.Job
	}
	j := enqueue()
	if enqueue().ID != j.ID || a.LocalBacklog() != 1 {
		t.Fatal("duplicate submission changed local backlog")
	}
	n, err := app.RunOnce(ctx, "default", 2)
	check(t, err)
	dead, err := a.GetJob(ctx, j.ID)
	check(t, err)
	if n != 2 || dead.Status != jl.JobStatusDead || a.LocalBacklog() != 0 {
		t.Fatal("offline runtime could not settle its own retries")
	}
	link.setOnline(true)
	connected(t, a, true)
	_, err = a.RetryDeadJob(ctx, j.ID)
	check(t, err)
	if a.Mode() != jl.BackendModeRedisMemoryFallback || a.LocalBacklog() != 1 {
		t.Fatal("local DLQ replay changed authority")
	}
	claims, err := a.Claim(ctx, jl.ClaimRequest{WorkerID: "b", LeaseDuration: 15 * time.Millisecond})
	check(t, err)
	if len(claims) != 1 || claims[0].Job.ID != j.ID {
		t.Fatal("local replay was stranded")
	}
	eventually(t, "local lease rescue", func() bool {
		ids, err := a.RescueExpiredLeases(ctx)
		check(t, err)
		return len(ids) == 1 && ids[0] == j.ID
	})
	_, err = a.CancelJob(ctx, j.ID)
	check(t, err)
	if a.LocalBacklog() != 0 || a.Mode() != jl.BackendModeRedis {
		t.Fatal("cancellation left a phantom local lease")
	}
	rows, err := b.ListJobs(ctx, jl.JobFilter{})
	check(t, err)
	value, err := b.CacheGet(ctx, "v1:item")
	check(t, err)
	if len(rows) != 0 || value != nil {
		t.Fatal("local job or cache leaked into Redis after cutback")
	}
}
