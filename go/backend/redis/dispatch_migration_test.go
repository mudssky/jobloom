package redis

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	rdb "github.com/redis/go-redis/v9"
)

func TestC76RedisDispatchCutover(t *testing.T) {
	cfg := config(t)
	script := os.Getenv("JOBLOOM_TEST_REDIS_0002_SCRIPT")
	alias := os.Getenv("JOBLOOM_TEST_REDIS_0002")
	if script != "" && alias != "" && script != alias {
		t.Fatal("conflicting JOBLOOM_TEST_REDIS_0002_SCRIPT and JOBLOOM_TEST_REDIS_0002; unset the legacy alias")
	}
	// The historical dispatcher is optional and test-only. Never execute
	// an unverified file or copy it into a client package.
	var previous []byte
	if file := cmp.Or(script, alias); file != "" {
		var err error
		previous, err = os.ReadFile(file)
		if err != nil || os.Getenv("JOBLOOM_TEST_EPHEMERAL") != "1" || fmt.Sprintf("%x", sha256.Sum256(previous)) != "b413335d033e8948cd88b8757ad0751c598c053c8e3a174160c35bef40f029d3" {
			t.Fatal("unverified test-only 0002 source")
		}
		t.Log("C76: verified historical Redis 0002 dispatcher")
	} else {
		t.Log("C76: layout and version marker only")
	}
	ctx := t.Context()
	opts, err := clientOptions(cfg.URL)
	check(t, err)
	raw := rdb.NewClient(opts)
	defer raw.Close()
	p := cfg.KeyPrefix + ":v1/"
	if !raw.SetNX(ctx, p+"version", "0002", 0).Val() {
		t.Fatal("not an isolated prior layout")
	}
	pipe := raw.TxPipeline()
	pipe.Set(ctx, p+"initialized", "1", 0)
	for _, id := range []string{"cb", "a", "z"} {
		row, err := json.Marshal(args{"id": id, "name": "callback", "interval_seconds": 60, "mode": "cas", "timezone": "UTC", "enabled": true, "allow_concurrent": false,
			"revision": 7, "paused": id == "cb", "next_run_at": 60000, "updated_at": 1000, "consecutive_failures": 0})
		check(t, err)
		pipe.HSet(ctx, p+"schedules", id, row)
		pipe.ZAdd(ctx, p+"schedule_ids", rdb.Z{Member: id})
	}
	for i := range 2 {
		id := fmt.Sprint("old", i)
		at := 1000 + i
		row, err := json.Marshal(args{"id": id, "schedule_id": "cb", "instance_id": "legacy", "trigger_source": "manual", "status": "completed", "started_at": at, "finished_at": at, "duration_ms": 0})
		check(t, err)
		pipe.HSet(ctx, p+"schedule_runs", id, row)
		for _, k := range []string{"schedule:history:cb", "schedule:finished:cb"} {
			pipe.ZAdd(ctx, p+k, rdb.Z{Member: fmt.Sprintf("%014d%s", at, id)})
		}
	}
	pipe.HSet(ctx, p+"runs", "r", `{"id":"r","task_type":"fetch","queue":"default","status":"completed","control_status":"active","run_concurrency":1,"total_items":1,"completed_items":1,"failed_items":0,"cancelled_items":0,"running_items":0,"created_at":1000,"started_at":1000,"finished_at":1000,"updated_at":1000}`)
	pipe.HSet(ctx, p+"jobs", "x", `{"id":"x","run_id":"r","item_key":"x","job_type":"fetch","queue":"default","status":"completed","priority":0,"payload_json":"{}","fencing_token":"1","attempts":1,"max_attempts":3,"created_at":1000,"started_at":1000,"finished_at":1000,"updated_at":1000,"run_at":1000}`)
	for _, name := range []string{"runs:all", "runs:completed"} {
		pipe.ZAdd(ctx, p+name, rdb.Z{Member: "00000000001000r"})
	}
	pipe.ZAdd(ctx, p+"run:jobs:r", rdb.Z{Member: "00000000001000x"})
	_, err = pipe.Exec(ctx)
	check(t, err)
	// A fresh 0002 dispatcher checks its marker before reading or mutating.
	legacy := func(operation string) error {
		c := rdb.NewClient(opts)
		defer c.Close()
		if len(previous) > 0 {
			result, err := c.Eval(ctx, string(previous), []string{cfg.KeyPrefix}, operation, "{}").Text()
			var reply struct {
				Error string `json:"error"`
			}
			if err != nil || json.Unmarshal([]byte(result), &reply) != nil {
				return jl.ErrBackendUnavailable
			}
			if reply.Error != "" {
				return domainError(reply.Error)
			}
			return nil
		}
		version, err := c.Get(ctx, p+"version").Result()
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		if version != "0002" {
			return jl.ErrInvalidTransition
		}
		return nil
	}
	conformance.RunDispatchCutover(t, legacy, func(ro bool) (jl.Backend, error) {
		if !ro {
			pages := 0
			for {
				pages++
				progress, err := UpgradeStorage(ctx, cfg, 1)
				check(t, err)
				if progress.Inspected > 1 || pages > 3 {
					t.Fatal("upgrade exceeded cursor bounds")
				}
				if progress.Done {
					if progress.Version != "0004" || pages != 3 || raw.Exists(ctx, p+"upgrade").Val() != 0 {
						t.Fatal("upgrade committed prematurely")
					}
					break
				}
				if progress.Version != "0002" || raw.Get(ctx, p+"version").Val() != progress.Version {
					t.Fatal("published marker before last page")
				}
				for _, reader := range []bool{false, true} {
					fresh := cfg
					fresh.ReadOnly = reader
					if b, err := Open(ctx, fresh); b != nil || !jl.IsCode(err, "invalid_state_transition") {
						t.Fatal("incomplete upgrade accepted")
					}
				}
			}
			again, err := UpgradeStorage(ctx, cfg, 1)
			check(t, err)
			if !again.Done || again.Inspected != 0 || raw.ZCard(ctx, p+"schedules:due").Val() != 2 {
				t.Fatal("unsafe resumed upgrade or paused row indexed")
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
