package redis

import (
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	rdb "github.com/redis/go-redis/v9"
)

func TestC87RedisStepLostReply(t *testing.T) {
	cfg := config(t)
	f := conformance.Fixture{Store: open(t, cfg), Peer: open(t, cfg)}
	link, proxy := proxied(t, cfg, true)
	writer := open(t, proxy)
	calls := &dispatchCommands{}
	writer.client.AddHook(calls)
	conformance.RunLostStepReply(t, f, writer, func() { link.dropStep.Store(true) })
	if link.dropStep.Load() || calls.submissions.Load() != 1 {
		t.Fatal("missing or repeated commit after lost acknowledgement")
	}
}

func TestC88RedisStepCutover(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	opts, err := clientOptions(cfg.URL)
	check(t, err)
	raw := rdb.NewClient(opts)
	defer raw.Close()
	p := cfg.KeyPrefix + ":v1/"
	if !raw.SetNX(ctx, p+"version", "0003", 0).Val() {
		t.Fatal("expected fresh prefix")
	}
	check(t, raw.Set(ctx, p+"initialized", "1", 0).Err())
	check(t, raw.HSet(ctx, p+"jobs", "x", `{"id":"x","job_type":"fetch","queue":"default","status":"completed","priority":0,"payload_json":"{}","fencing_token":"1","attempts":1,"max_attempts":3,"created_at":1000,"started_at":1000,"finished_at":1000,"updated_at":1000,"run_at":1000}`).Err())
	legacy := func(_ string) error {
		old := rdb.NewClient(opts)
		defer old.Close()
		version, err := old.Get(ctx, p+"version").Result()
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		if version != "0003" {
			return jl.ErrInvalidTransition
		}
		return nil
	}
	conformance.RunStepCutover(t, legacy, func(ro bool) (jl.Backend, error) {
		if !ro {
			progress, err := UpgradeStorage(ctx, cfg, 1)
			check(t, err)
			if !progress.Done || progress.Version != "0004" || progress.Inspected != 0 {
				t.Fatal("wrong step migration page")
			}
		}
		fresh := cfg
		fresh.ReadOnly = ro
		b, err := Open(ctx, fresh)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = b.Close() })
		return b, nil
	})
}

func TestStepsRejectFallbackEvenOnline(t *testing.T) {
	cfg := config(t)
	cfg.Fallback = jl.FallbackMemory
	b := open(t, cfg)
	ctx := t.Context()
	_, err := b.LoadStep(ctx, jl.StepProof{}, "x@v1")
	code(t, err, jl.ErrBackendUnavailable)
	code(t, b.CommitStep(ctx, jl.StepProof{}, "x@v1", []byte("0"), ""), jl.ErrBackendUnavailable)
	_, err = b.ListJobSteps(ctx, "x")
	code(t, err, jl.ErrBackendUnavailable)
}
