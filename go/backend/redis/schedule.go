package redis

import (
	"context"
	"strconv"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/dispatchwire"
)

// UpsertSchedule updates the definition and preserves the automatic cursor
// when registration is idempotent.
func (b *Backend) UpsertSchedule(ctx context.Context, def jl.ScheduleDef, initialNext *time.Time) (jl.ScheduleState, error) {
	return b.writeSchedule(ctx, def, initialNext, nil, nil)
}

// UpsertScheduleAtRevision conditionally publishes the callback definition.
func (b *Backend) UpsertScheduleAtRevision(ctx context.Context, def jl.ScheduleDef, next *time.Time, revision int64) (jl.ScheduleState, error) {
	return b.writeSchedule(ctx, def, next, &revision, nil)
}

func (b *Backend) writeSchedule(ctx context.Context, def jl.ScheduleDef, initialNext *time.Time, revision *int64, target *jl.DispatchTarget) (jl.ScheduleState, error) {
	def, err := def.Normalize()
	if err != nil {
		return jl.ScheduleState{}, err
	}
	p := args{"id": def.ID, "name": def.Name, "description": def.Description, "mode": def.Mode,
		"allow_concurrent": def.AllowConcurrent, "timezone": def.Timezone}
	if def.CronExpr != "" {
		p["cron_expr"] = def.CronExpr
	} else {
		p["interval_seconds"] = def.IntervalSeconds
	}
	if err := p.putTime("initial_next_run_at", initialNext); err != nil {
		return jl.ScheduleState{}, err
	}
	if revision != nil {
		p["expected_revision"] = *revision
	}
	op := "upsert_schedule"
	if target != nil {
		op = "declare_schedule"
		p["target"] = dispatchwire.Encode(*target, nil)
	}
	return one[jl.ScheduleState](ctx, b, op, p)
}

// PauseSchedule suppresses automatic dispatch.
func (b *Backend) PauseSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	return one[jl.ScheduleState](ctx, b, "pause_schedule", args{"schedule_id": id})
}

// ResumeSchedule enables automatic cursor evaluation again.
func (b *Backend) ResumeSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	return one[jl.ScheduleState](ctx, b, "resume_schedule", args{"schedule_id": id})
}

// ClaimScheduleRun atomically validates the occurrence, any required
// leader generation, and the reentry guard on Redis itself.
func (b *Backend) ClaimScheduleRun(ctx context.Context, req jl.ScheduleClaim) (jl.ScheduleRun, error) {
	lease, err := jl.NormalizeLease(req.LeaseDuration)
	if err != nil {
		return jl.ScheduleRun{}, err
	}
	p := args{"schedule_id": req.ScheduleID, "run_id": newID("srun"), "instance_id": req.InstanceID,
		"trigger_source": req.TriggerSource, "lease_duration_ms": lease.Milliseconds()}
	switch req.TriggerSource {
	case jl.TriggerSchedule:
		if req.ExpectedRevision <= 0 || req.ScheduledFor == nil || req.NextRunAt == nil ||
			!jl.ValidInstant(*req.ScheduledFor) || !jl.ValidInstant(*req.NextRunAt) {
			return jl.ScheduleRun{}, jl.ErrInvalidArgument
		}
		p["expected_revision"] = req.ExpectedRevision
		p["scheduled_for"], p["next_run_at"] = req.ScheduledFor.UnixMilli(), req.NextRunAt.UnixMilli()
		// No acquisition can have generation zero. It is ignored by CAS
		// schedules and rejected by leader-only schedules at the authority.
		p["generation"] = "0"
		if g := req.Leader; g != nil {
			if g.HolderID != req.InstanceID || g.LockName != "scheduler" || g.Generation <= 0 {
				return jl.ScheduleRun{}, jl.ErrFencingMismatch
			}
			select {
			case <-g.Lost():
				return jl.ScheduleRun{}, jl.ErrFencingMismatch
			default:
			}
			p["generation"] = strconv.FormatInt(g.Generation, 10)
		}
	case jl.TriggerManual, jl.TriggerEvent:
		if req.ExpectedRevision != 0 {
			p["expected_revision"] = req.ExpectedRevision
		}
		if req.ScheduledFor != nil || req.NextRunAt != nil {
			return jl.ScheduleRun{}, jl.ErrInvalidArgument
		}
	default:
		return jl.ScheduleRun{}, jl.ErrInvalidArgument
	}
	return one[jl.ScheduleRun](ctx, b, "claim_schedule_run", p)
}

func execution(owner jl.ScheduleOwner) args {
	return args{"schedule_id": owner.ScheduleID, "run_id": owner.RunID, "instance_id": owner.InstanceID}
}

// HeartbeatScheduleRun extends a currently live execution.
func (b *Backend) HeartbeatScheduleRun(ctx context.Context, owner jl.ScheduleOwner, lease time.Duration) error {
	lease, err := jl.NormalizeLease(lease)
	if err != nil {
		return err
	}
	p := execution(owner)
	p["lease_duration_ms"] = lease.Milliseconds()
	return b.acknowledge(ctx, "heartbeat_schedule_run", p)
}

// FinishScheduleRun applies the summary once and trims only terminal history.
func (b *Backend) FinishScheduleRun(ctx context.Context, owner jl.ScheduleOwner, status jl.ScheduleRunStatus, summary, message string) (jl.ScheduleRun, error) {
	p := execution(owner)
	p["status"], p["summary"], p["error_message"], p["history_limit"] = status, summary, message, b.historyLimit
	return one[jl.ScheduleRun](ctx, b, "finish_schedule_run", p)
}

// RescueScheduleLeases marks expired executions failed and frees their guards.
func (b *Backend) RescueScheduleLeases(ctx context.Context) ([]string, error) {
	return b.rescue(ctx, "rescue_schedule_leases", nil)
}
