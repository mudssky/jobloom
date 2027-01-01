package redis

import (
	"encoding/json"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	rdb "github.com/redis/go-redis/v9"
)

func TestC55RedisGovernanceDisconnect(t *testing.T) {
	cfg := config(t)
	ctx := t.Context()
	link, proxiedCfg := proxied(t, cfg, true)
	a, b := open(t, proxiedCfg), open(t, cfg)
	capacity := 1
	_, err := b.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: "A", MaxConcurrency: &capacity})
	check(t, err)
	job, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "A"})
	check(t, err)
	now, err := b.Now(ctx)
	check(t, err)
	link.cooldownAfter.Store(now.Add(4 * time.Second).UnixMilli())
	_, err = a.CooldownResource(ctx, "A", 5*time.Second)
	code(t, err, jl.ErrOutcomeUnknown)
	link.setOnline(false)
	connected(t, a, false)
	_, err = a.PauseQueue(ctx, "default")
	code(t, err, jl.ErrBackendUnavailable)
	_, err = a.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Disposable: true})
	code(t, err, jl.ErrBackendUnavailable)
	if a.LocalBacklog() != 0 || a.Mode() != jl.BackendModeRedis {
		t.Fatal("governance escaped to local memory")
	}
	rows, err := b.Claim(ctx, jl.ClaimRequest{WorkerID: "b"})
	check(t, err)
	persisted, err := b.GetResourceLimit(ctx, "A")
	check(t, err)
	if len(rows) != 0 || persisted.CooldownUntil == nil || persisted.CooldownUntil.UnixMilli() != link.appliedCooldown.Load() || link.cooldowns.Load() != 1 {
		t.Fatal("lost receipt was not one confirmed authority write")
	}
	link.cooldownAfter.Store(0)
	link.setOnline(true)
	connected(t, a, true)
	again, err := a.GetResourceLimit(ctx, "A")
	check(t, err)
	if again.CooldownUntil == nil || !again.CooldownUntil.Equal(*persisted.CooldownUntil) || link.cooldowns.Load() != 1 {
		t.Fatal("reconnection repeated the cooldown")
	}
	eventually(t, "cooldown did not elapse", func() bool {
		now, err := b.Now(ctx)
		return err == nil && !now.Before(*persisted.CooldownUntil)
	})
	c := claim(t, b)
	if c.Job.ID != job.Job.ID || c.Job.Attempts != 1 {
		t.Fatal("wrong work after reconnect")
	}
	complete(t, b, c)
}

func TestDisposableNamespaceRejectsGovernance(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	cfg.Fallback = jl.FallbackMemory
	b := open(t, cfg)
	_, err := b.ListQueuePauses(ctx, jl.QueuePauseFilter{})
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.PreviewDeadJobs(ctx, jl.DeadJobFilter{})
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.PauseQueue(ctx, "default")
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.CooldownResource(ctx, "A", time.Minute)
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.TryAcquire(ctx, jl.MaintenanceLock, "a", time.Minute)
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.ExpireJobs(ctx, 1)
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.ReplayDeadJobs(ctx, jl.ReplayRequest{Targets: []jl.ReplayTarget{{ID: "known"}}})
	code(t, err, jl.ErrInvalidTransition)
	timeout := time.Second
	_, err = b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", ExecutionTimeout: &timeout, Disposable: true})
	code(t, err, jl.ErrInvalidTransition)
	_, err = b.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{ExecutionTimeout: &timeout}}})
	code(t, err, jl.ErrInvalidTransition)
	if b.LocalBacklog() != 0 {
		t.Fatal("governed work entered local fallback")
	}
}

// Construct the previous pending layout directly in a fresh prefix.
// No consumer, old script copy or downgrade of a 0002 namespace is needed.
func TestC56RedisGovernanceCutover(t *testing.T) {
	cfg := config(t)
	ctx := t.Context()
	opts, err := clientOptions(cfg.URL)
	check(t, err)
	raw := rdb.NewClient(opts)
	defer raw.Close()
	prefix := cfg.KeyPrefix + ":v1/"
	queue := prefix + "q:7:default"
	member := "00000000001000j"
	legacy := `{"id":"j","queue":"default","job_type":"fetch","submission_id":"kept","priority":0,"status":"pending","payload_json":"{}","attempts":0,"max_attempts":3,"fencing_token":"9007199254740993","run_at":1000,"created_at":1000,"updated_at":1000}`
	if raw.SetNX(ctx, prefix+"version", "0001", 0).Val() != true {
		t.Fatal("not an isolated namespace")
	}
	pipe := raw.TxPipeline()
	pipe.HSet(ctx, prefix+"jobs", "j", legacy)
	pipe.HSet(ctx, queue+":counts", "pending", 1)
	pipe.HSet(ctx, queue+":receipts", "kept", "j")
	pipe.ZAdd(ctx, prefix+"queues", rdb.Z{Member: "default"})
	for _, k := range []string{queue + ":ready:-", queue + ":ready:5:fetch"} {
		pipe.ZAdd(ctx, k, rdb.Z{Member: member})
	}
	for _, q := range []string{"-", "7:default"} {
		for _, kind := range []string{"-", "5:fetch"} {
			for _, status := range []string{"-", "7:pending"} {
				pipe.ZAdd(ctx, prefix+"list:"+q+kind+status, rdb.Z{Member: member})
			}
		}
	}
	pipe.HSet(ctx, prefix+"resource_limits", "A", `{"resource_key":"A","max_concurrency":1,"updated_at":1000,"next_allowed_at":99999999999999}`)
	pipe.ZAdd(ctx, prefix+"resource_limits:keys", rdb.Z{Member: "A"})
	if _, err = pipe.Exec(ctx); err != nil {
		t.Fatal("cannot seed prior Redis layout")
	}
	// Reconnect on every probe, exactly as a fresh 0001 dispatcher
	// must check the marker before inspecting or mutating any record.
	legacyGuard := func() error {
		old := rdb.NewClient(opts)
		defer old.Close()
		marker, err := old.Get(ctx, prefix+"version").Result()
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		if marker != "0001" {
			return jl.ErrInvalidTransition
		}
		return nil
	}
	check(t, legacyGuard())
	reader := cfg
	reader.ReadOnly = true
	if r, err := Open(ctx, reader); r != nil || !jl.IsCode(err, "invalid_state_transition") {
		t.Fatal("reader admitted or migrated previous layout")
	}
	_, err = UpgradeStorage(ctx, reader, 1)
	code(t, err, jl.ErrForbidden)
	check(t, legacyGuard())
	var done, via0002 bool
	for range 16 {
		progress, err := UpgradeStorage(ctx, cfg, 1)
		check(t, err)
		if progress.Inspected > 1 {
			t.Fatal("upgrade exceeded page size")
		}
		if !progress.Done && progress.Version == "0002" {
			via0002 = true
		}
		if progress.Done {
			done = via0002 && progress.Version == "0004"
			break
		}
		if b, err := Open(ctx, cfg); b != nil || !jl.IsCode(err, "invalid_state_transition") {
			t.Fatal("opened during partial upgrade")
		}
	}
	if !done || raw.Exists(ctx, prefix+"upgrade").Val() != 0 {
		t.Fatal("upgrade did not commit marker last")
	}
	b := open(t, cfg)
	_, err = b.PauseQueue(ctx, "default")
	check(t, err)
	code(t, legacyGuard(), jl.ErrInvalidTransition)
	rows, err := b.Claim(ctx, jl.ClaimRequest{WorkerID: "new"})
	check(t, err)
	if len(rows) != 0 {
		t.Fatal("governed claim bypassed pause")
	}
	_, err = b.ResumeQueue(ctx, "default")
	check(t, err)
	out, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", SubmissionID: "kept"})
	check(t, err)
	if !out.Deduplicated || out.Job.ID != "j" || out.Job.FencingToken != 9007199254740993 || !json.Valid(out.Job.Payload) {
		t.Fatal("legacy receipt changed")
	}
	limit, err := b.GetResourceLimit(ctx, "A")
	check(t, err)
	if limit == nil || limit.NextAllowedAt != nil {
		t.Fatal("stale pacing survived upgrade")
	}
	c := claim(t, b)
	if c.Job.ID != "j" || c.Job.FencingToken != 9007199254740994 || c.Job.Attempts != 1 || c.Job.ExpiresAt != nil ||
		c.Job.ExecutionTimeout != nil || c.Attempt.ExecutionDeadline != nil {
		t.Fatal("cutover lost token or invented time bounds")
	}
	complete(t, b, c)
	timeline, err := b.ListJobSteps(ctx, c.Job.ID)
	check(t, err)
	if !timeline.Present || len(timeline.Steps) != 0 {
		t.Fatal("governance upgrade invented steps")
	}
}

func TestGovernanceReadOnlyRedis(t *testing.T) {
	cfg := config(t)
	ctx := t.Context()
	writer := open(t, cfg)
	_, err := writer.PauseQueue(ctx, "bulk")
	check(t, err)
	_, err = writer.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", DedupKey: "active"})
	check(t, err)
	cfg.ReadOnly = true
	reader := open(t, cfg)
	hook := &recordCommands{}
	reader.client.AddHook(hook)
	pauses, err := reader.ListQueuePauses(ctx, jl.QueuePauseFilter{})
	check(t, err)
	jobs, err := reader.PreviewDeadJobs(ctx, jl.DeadJobFilter{})
	check(t, err)
	binding, err := reader.GetJobByDedupKey(ctx, "default", "active")
	check(t, err)
	if len(pauses) != 1 || len(jobs) != 0 || binding == nil {
		t.Fatal("missing read-only governance projection")
	}
	_, err = reader.ResumeQueue(ctx, "bulk")
	code(t, err, jl.ErrForbidden)
	_, err = reader.ExpireJobs(ctx, 1)
	code(t, err, jl.ErrForbidden)
	_, err = reader.ReplayDeadJobs(ctx, jl.ReplayRequest{Targets: []jl.ReplayTarget{{ID: "j"}}})
	code(t, err, jl.ErrForbidden)
	code(t, jl.New(jl.WithBackend(reader), jl.WithMaintenance(time.Minute, jl.RetentionPolicy{Workers: time.Hour})).Start(ctx), jl.ErrForbidden)
	if len(hook.names) != 3 {
		t.Fatal("unexpected operations on a read-only viewer")
	}
	for _, op := range hook.names {
		if op != "eval_ro" {
			t.Fatal("non-read script on a read-only viewer")
		}
	}
}
