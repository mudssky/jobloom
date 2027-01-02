package redis

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	rdb "github.com/redis/go-redis/v9"
)

func dispatchSeed(t *testing.T, b *Backend) conformance.DispatchSeed {
	ctx := t.Context()
	p := b.prefix + ":v1/"
	entry := func(ms int64, id string) string { return fmt.Sprintf("%014d%s", ms, id) }
	edit := func(kind, id string, fn func(map[string]json.RawMessage)) {
		raw, err := b.client.HGet(ctx, p+kind, id).Bytes()
		check(t, err)
		var row map[string]json.RawMessage
		check(t, json.Unmarshal(raw, &row))
		fn(row)
		raw, err = json.Marshal(row)
		check(t, err)
		check(t, b.client.HSet(ctx, p+kind, id, raw).Err())
	}
	return conformance.DispatchSeed{
		SetTimezone: func(id, zone string) {
			edit("schedules", id, func(row map[string]json.RawMessage) {
				raw, err := json.Marshal(zone)
				check(t, err)
				row["timezone"] = raw
			})
		},
		SetCron: func(id, expr string) {
			edit("schedules", id, func(row map[string]json.RawMessage) {
				raw, err := json.Marshal(expr)
				check(t, err)
				row["cron_expr"] = raw
				delete(row, "interval_seconds")
			})
		},
		SetSchedule: func(id string, due time.Time, revision int64, paused bool) {
			edit("schedules", id, func(row map[string]json.RawMessage) {
				var old int64
				check(t, json.Unmarshal(row["next_run_at"], &old))
				check(t, b.client.ZRem(ctx, p+"schedules:due", entry(old, id)).Err())
				row["next_run_at"] = json.RawMessage(strconv.FormatInt(due.UnixMilli(), 10))
				row["revision"] = json.RawMessage(strconv.FormatInt(revision, 10))
				row["paused"] = json.RawMessage(strconv.FormatBool(paused))
				if !paused {
					check(t, b.client.ZAdd(ctx, p+"schedules:due", rdb.Z{Member: entry(due.UnixMilli(), id)}).Err())
				}
			})
		},
		SetGeneration: func(id string, generation int64, history []jl.RunFinish) {
			edit("runs", id, func(row map[string]json.RawMessage) {
				row["terminal_generation"] = json.RawMessage(fmt.Sprintf(`"%d"`, generation))
			})
			key := p + "run:finishes:" + id
			check(t, b.client.Del(ctx, key).Err())
			for _, f := range history {
				raw, err := json.Marshal(args{"run_id": id, "terminal_generation": strconv.FormatInt(f.TerminalGeneration, 10), "status": "failed", "total_items": 1, "completed_items": 0,
					"failed_items": 1, "cancelled_items": 0, "finished_at": f.FinishedAt.UnixMilli(), "job_id": f.JobID, "outcome": "enqueued"})
				check(t, err)
				check(t, b.client.LPush(ctx, key, raw).Err())
			}
		},
		AddFuture: func(due time.Time) {
			pipe := b.client.Pipeline()
			for i := range 4096 {
				id := fmt.Sprintf("future%d", i)
				ms := due.UnixMilli()
				raw, err := json.Marshal(args{"id": id, "name": "future", "mode": "cas", "target_kind": "callback", "interval_seconds": 10, "timezone": "UTC", "enabled": true,
					"paused": false, "deleted": false, "retired_once": false, "revision": 1, "next_run_at": ms, "updated_at": ms, "allow_concurrent": false, "consecutive_failures": 0})
				check(t, err)
				pipe.HSet(ctx, p+"schedules", id, raw)
				pipe.ZAdd(ctx, p+"schedule_ids", rdb.Z{Member: id})
				pipe.ZAdd(ctx, p+"schedule_ids:active", rdb.Z{Member: id})
				pipe.ZAdd(ctx, p+"schedules:due", rdb.Z{Member: entry(ms, id)})
			}
			_, err := pipe.Exec(ctx)
			check(t, err)
		},
		ObserveDue: observeLookup(t, b, true),
	}
}
