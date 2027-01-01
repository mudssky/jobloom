package redis

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	rdb "github.com/redis/go-redis/v9"
)

type dispatchCommands struct {
	recordCommands
	submissions atomic.Int32
}

func (h *dispatchCommands) ProcessHook(next rdb.ProcessHook) rdb.ProcessHook {
	return func(ctx context.Context, cmd rdb.Cmder) error {
		args := cmd.Args()
		if len(args) > 4 && (cmd.Name() == "evalsha" || cmd.Name() == "eval") && (args[4] == "dispatch_schedule" || args[4] == "complete" || args[4] == "commit_step") {
			h.submissions.Add(1)
		}
		return next(ctx, cmd)
	}
}

func TestC75RedisDispatchLostReply(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	peer := open(t, cfg)
	source := open(t, cfg)
	link, proxy := proxied(t, cfg, true)
	writer := open(t, proxy)
	calls := &dispatchCommands{}
	writer.client.AddHook(calls)
	conformance.RunDispatchFaults(t, conformance.Fixture{Store: source, Peer: peer, DispatchSeed: dispatchSeed(t, source)}, conformance.DispatchFaults{
		Writer: writer,
		Arm: func(op string) {
			if op == "dispatch" {
				link.dropDispatch.Store(true)
			} else {
				link.dropSettlement.Store(true)
			}
		},
		Reconnect: func() { connected(t, writer, true) },
		Verify: func() {
			if calls.submissions.Load() != 2 || link.dispatches.Load() != 1 || link.settlements.Load() != 1 || writer.LocalBacklog() != 0 {
				t.Fatal("unacknowledged command replayed or sent to fallback")
			}
			t.Log("Redis submissions=2; post-commit replies dropped=2")
		},
	})
	proxy.Fallback = jl.FallbackMemory
	local := open(t, proxy)
	link.setOnline(false)
	connected(t, local, false)
	d := jl.ScheduleDeclaration{Definition: jl.Every("offline", time.Minute), Target: jl.DispatchTarget{Queue: "out", JobType: "send"}}
	_, err := local.DeclareSchedule(ctx, d, time.Now().Add(time.Hour))
	code(t, err, jl.ErrInvalidTransition)
	_, err = local.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{}}, OnFinish: &jl.RunFinishPolicy{Target: d.Target}})
	code(t, err, jl.ErrInvalidTransition)
	_, err = local.DispatchSchedule(ctx, jl.ScheduleDispatch{ScheduleID: "s", TriggerSource: jl.TriggerManual, ExpectedRevision: 1, RequestID: "11111111111111111111111111111111", InstanceID: "offline"})
	code(t, err, jl.ErrInvalidTransition)
	if local.LocalBacklog() != 0 {
		t.Fatal("disconnected authority switched to local dispatch")
	}
	link.setOnline(true)
	connected(t, local, true)
	_, err = peer.GetSchedule(ctx, "offline")
	code(t, err, jl.ErrNotFound)
}

func TestC75RedisDispatchPreflight(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	b, peer := open(t, cfg), open(t, cfg)
	stamp, err := b.Now(ctx)
	check(t, err)
	d := jl.ScheduleDeclaration{Definition: jl.Every("s", time.Minute), Target: jl.DispatchTarget{Queue: "out", JobType: "send"}}
	_, err = b.DeclareSchedule(ctx, d, stamp.Add(time.Minute))
	check(t, err)
	dispatchSeed(t, b).SetSchedule("s", stamp, 1, false)
	before, err := b.GetSchedule(ctx, "s")
	check(t, err)
	collision, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Queue: "other"})
	check(t, err)
	_, err = one[jl.ScheduleDelivery](ctx, b, "dispatch_schedule", args{"schedule_id": "s", "instance_id": "writer", "expected_revision": 1,
		"job_id": collision.Job.ID, "run_id": "test_run", "trigger_source": "schedule", "scheduled_for": stamp.UnixMilli(), "next_run_at": stamp.Add(time.Minute).UnixMilli()})
	code(t, err, jl.ErrAlreadyExists)
	v, err := peer.GetSchedule(ctx, "s")
	check(t, err)
	if !v.NextRunAt.Equal(*before.NextRunAt) || v.LastRunAt != nil {
		t.Fatal("collision spent occurrence")
	}
	deliveries, err := peer.ListScheduleDeliveries(ctx, "s", jl.Page{})
	check(t, err)
	if len(deliveries) != 0 {
		t.Fatal("orphan receipt")
	}

	// The last prospective finish ID is already taken. Redis cannot roll
	// back a script: neither earlier parent may have changed before this check.
	expiry := stamp.Add(300 * time.Millisecond)
	var runs []jl.Run
	for i := range 3 {
		until := expiry.Add(time.Duration(i) * time.Millisecond)
		r, err := b.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{ExpiresAt: &until}}, OnFinish: &jl.RunFinishPolicy{Target: d.Target}})
		check(t, err)
		runs = append(runs, r)
	}
	future := "fin_" + runs[2].ID + "_1"
	p := cfg.KeyPrefix + ":v1/"
	if !b.client.HSetNX(ctx, p+"jobs", future, "{}").Val() {
		t.Fatal("fixture conflict")
	}
	eventually(t, "expiry time", func() bool { now, err := b.Now(ctx); check(t, err); return now.After(expiry.Add(2 * time.Millisecond)) })
	_, err = b.ExpireJobs(ctx, 3)
	code(t, err, jl.ErrAlreadyExists)
	for _, r := range runs {
		v, err := peer.GetRun(ctx, r.ID)
		check(t, err)
		h, err := peer.ListRunFinishes(ctx, r.ID)
		check(t, err)
		j, err := peer.ListJobs(ctx, jl.JobFilter{RunID: r.ID})
		check(t, err)
		if v.Status != jl.RunStatusPending || v.TerminalGeneration != 0 || len(h.Finishes) != 0 || len(j) != 1 || j[0].Status != jl.JobStatusPending {
			t.Fatal("partial mutation before final conflict")
		}
	}
	if b.client.ZCard(ctx, p+"expiry").Val() != 3 || b.client.HLen(ctx, p+"jobs").Val() != 5 {
		t.Fatal("orphan admission or damaged expiry index")
	}
	check(t, b.client.HDel(ctx, p+"jobs", future).Err())
	n, err := b.ExpireJobs(ctx, 3)
	check(t, err)
	if n != 3 {
		t.Fatal("preflight did not preserve pending settlements")
	}
}
