package redis

import (
	"context"
	"encoding/json"
	"errors"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
	rdb "github.com/redis/go-redis/v9"
)

var dispatcher = rdb.NewScript(contracts.Redis)

type args map[string]any

func readOperation(op string) bool {
	switch op {
	case "time", "get_job", "list_jobs", "list_attempts", "list_job_steps", "queue_stats", "get_run", "list_runs",
		"get_schedule", "list_schedules", "list_schedule_runs", "cache_get",
		"list_schedule_definitions", "list_schedule_deliveries", "list_run_finishes", "list_due_schedules",
		"list_workers", "get_resource_limit", "list_resource_limits",
		"list_configs", "get_config", "get_config_schema", "list_config_schemas",
		"get_job_by_dedup_key", "list_queue_pauses", "preview_dead_jobs":
		return true
	}
	return false
}

func domainError(code string) error {
	switch code {
	case "not_found":
		return jl.ErrNotFound
	case "already_exists":
		return jl.ErrAlreadyExists
	case "fencing_mismatch":
		return jl.ErrFencingMismatch
	case "schedule_already_running":
		return jl.ErrScheduleAlreadyRunning
	case "invalid_state_transition":
		return jl.ErrInvalidTransition
	case "invalid_argument":
		return jl.ErrInvalidArgument
	case "outcome_unknown":
		return jl.ErrOutcomeUnknown
	}
	return jl.ErrInternal
}

func malformed(read bool) error {
	if read {
		return jl.ErrInternal
	}
	// A malformed result does not prove a mutating script was rolled back.
	return jl.ErrOutcomeUnknown
}

func (b *Backend) command(ctx context.Context, op string, payload []byte) (string, error) {
	keys := []string{b.prefix}
	if b.readOnly {
		// Deliberately use EVAL_RO, not EVAL, SCRIPT LOAD or an application
		// flag inside a read-write script. The server enforces the boundary.
		return b.client.EvalRO(ctx, contracts.Redis, keys, op, payload).Text()
	}
	// Run falls back to EVAL only for NOSCRIPT, which proves EVALSHA did
	// not execute. Network-level automatic retries are disabled at Open.
	return dispatcher.Run(ctx, b.client, keys, op, payload).Text()
}

func (b *Backend) call(ctx context.Context, op string, input args, dst any, probe bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	read := readOperation(op)
	if b.readOnly && !read {
		return jl.ErrForbidden
	}
	state, epoch := b.snapshot()
	if state == closed || (state != online && !probe && !b.readOnly) {
		return jl.ErrBackendUnavailable
	}
	payload, err := json.Marshal(input)
	if err != nil || len(payload) > 8<<20 {
		return jl.ErrInvalidArgument
	}
	for range 64 {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, err := b.command(ctx, op, payload)
		if err != nil {
			// Cancellation or pool contention is not a Redis outage.
			if errors.Is(err, rdb.ErrPoolTimeout) || errors.Is(err, rdb.ErrPoolExhausted) || errors.Is(err, rdb.ErrClosed) {
				return jl.ErrBackendUnavailable
			}
			if ctx.Err() == nil {
				next := refused
				if isTransport(err) {
					next = unreachable
				}
				b.transition(epoch, next)
			}
			if read || errors.Is(err, errDial) || errors.Is(err, errSetup) {
				return jl.ErrBackendUnavailable
			}
			return jl.ErrOutcomeUnknown
		}
		var reply struct {
			Error string          `json:"error"`
			Data  json.RawMessage `json:"data"`
			Again bool            `json:"again"`
		}
		if err := json.Unmarshal([]byte(raw), &reply); err != nil {
			return malformed(read)
		}
		if reply.Error != "" {
			if probe {
				b.transition(epoch, refused)
			}
			return domainError(reply.Error)
		}
		if reply.Again {
			// Only an explicitly confirmed, housekeeping-only round can
			// continue; a partial claim must never be repeated.
			if op != "claim" || string(reply.Data) != "[]" {
				return malformed(read)
			}
			continue
		}
		if err := json.Unmarshal(reply.Data, dst); err != nil {
			if probe {
				b.transition(epoch, refused)
			}
			return malformed(read)
		}
		if probe || b.readOnly {
			b.transition(epoch, online)
		}
		return nil
	}
	return jl.ErrRateLimited
}

func (b *Backend) dispatch(ctx context.Context, op string, input args, dst any) error {
	return b.call(ctx, op, input, dst, false)
}

// An affirmative acknowledgement, not an arbitrary decodable JSON value.
func (b *Backend) acknowledge(ctx context.Context, op string, input args) error {
	var accepted bool
	if err := b.dispatch(ctx, op, input, &accepted); err != nil {
		return err
	}
	if !accepted {
		return jl.ErrOutcomeUnknown
	}
	return nil
}
