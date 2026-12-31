package sqlstore

import (
	"context"
	"errors"
	"math"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func (q session) schedule(id string) (jl.ScheduleState, error) {
	return scanSchedule(q.row("SELECT "+scheduleFields+" FROM "+q.schedules+" WHERE id=$1"+q.lock(false), id))
}

// UpsertSchedule revises a changed definition while preserving controls and ownership.
func (s *Store) UpsertSchedule(ctx context.Context, d jl.ScheduleDef, next *time.Time) (jl.ScheduleState, error) {
	d, err := d.Normalize()
	if err != nil || next != nil && !jl.ValidInstant(*next) {
		return jl.ScheduleState{}, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (jl.ScheduleState, error) {
		var zero jl.ScheduleState
		now, err := q.now()
		if err != nil {
			return zero, err
		}
		var interval any
		if d.IntervalSeconds > 0 {
			interval = d.IntervalSeconds
		}
		args := []any{d.ID, d.Name, optional(d.Description), optional(d.CronExpr), interval, d.Timezone, d.Mode, d.AllowConcurrent, q.optionalStamp(next), q.stamp(now)}
		n, err := q.exec("INSERT INTO "+q.schedules+` (id,name,description,cron_expr,interval_seconds,timezone,
          mode,allow_concurrent,next_run_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
          ON CONFLICT(id) DO NOTHING`, args...)
		if err != nil {
			return zero, err
		}
		state, err := q.schedule(d.ID)
		if err != nil || n == 1 || state.ScheduleDef == d {
			return state, err
		}
		if state.Revision >= math.MaxInt32 {
			return zero, jl.ErrInvalidTransition
		}
		now, err = q.now()
		if err != nil {
			return zero, err
		}
		args[9] = q.stamp(now)
		// Definition changes must not resume, enable or abandon an active run.
		err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.schedules+` SET name=$2,description=$3,cron_expr=$4,
            interval_seconds=$5,timezone=$6,mode=$7,allow_concurrent=$8,next_run_at=$9,updated_at=$10,
            revision=revision+1 WHERE id=$1`, args...)
		if err != nil {
			return zero, err
		}
		return q.schedule(d.ID)
	})
}

// PauseSchedule suspends automatic dispatch without cancelling a running execution.
func (s *Store) PauseSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	return s.pauseSchedule(ctx, id, true)
}

// ResumeSchedule re-enables automatic dispatch from the retained cursor.
func (s *Store) ResumeSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	return s.pauseSchedule(ctx, id, false)
}
func (s *Store) pauseSchedule(ctx context.Context, id string, paused bool) (jl.ScheduleState, error) {
	return atomic(ctx, s, func(q session) (jl.ScheduleState, error) {
		state, err := q.schedule(id)
		if err != nil {
			return jl.ScheduleState{}, err
		}
		state.UpdatedAt, err = q.now()
		if err != nil {
			return jl.ScheduleState{}, err
		}
		state.Paused = paused
		err = q.change(jl.ErrNotFound, "UPDATE "+q.schedules+" SET paused=$1,updated_at=$2 WHERE id=$3", paused, q.stamp(state.UpdatedAt), id)
		return state, err
	})
}

// An automatic request consumes the observed occurrence, never whichever tick
// happens to be current when the transaction eventually gets the row lock.
func (s *Store) ClaimScheduleRun(ctx context.Context, req jl.ScheduleClaim) (jl.ScheduleRun, error) {
	lease, err := jl.NormalizeLease(req.LeaseDuration)
	if err != nil || !validLabel(req.InstanceID) {
		return jl.ScheduleRun{}, jl.ErrInvalidArgument
	}
	automatic := req.TriggerSource == jl.TriggerSchedule
	switch req.TriggerSource {
	case jl.TriggerSchedule:
		if req.ExpectedRevision <= 0 || req.ScheduledFor == nil || req.NextRunAt == nil || !jl.ValidInstant(*req.ScheduledFor) || !jl.ValidInstant(*req.NextRunAt) {
			return jl.ScheduleRun{}, jl.ErrInvalidArgument
		}
	case jl.TriggerManual, jl.TriggerEvent:
		if req.ScheduledFor != nil || req.NextRunAt != nil {
			return jl.ScheduleRun{}, jl.ErrInvalidArgument
		}
	default:
		return jl.ScheduleRun{}, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (jl.ScheduleRun, error) {
		var zero jl.ScheduleRun
		def, err := q.schedule(req.ScheduleID)
		if err != nil {
			return zero, err
		}
		if !def.Enabled {
			return zero, jl.ErrInvalidTransition
		}
		guarded := automatic && def.Mode == jl.ScheduleModeLeader
		if automatic {
			if def.Paused || def.NextRunAt == nil || def.Revision != req.ExpectedRevision || !def.NextRunAt.Equal(instant(*req.ScheduledFor)) {
				return zero, jl.ErrInvalidTransition
			}
			if guarded {
				proof := req.Leader
				if proof == nil || proof.LockName != "scheduler" || proof.HolderID != req.InstanceID {
					return zero, jl.ErrFencingMismatch
				}
				owner, err := q.owned(*proof, true)
				if err != nil {
					return zero, err
				}
				if owner == nil {
					return zero, jl.ErrFencingMismatch
				}
			}
		}
		if !def.AllowConcurrent {
			// Also covers executions admitted before a concurrent definition
			// was changed to exclusive (those have no single-run pointer).
			var active bool
			if err := q.row("SELECT EXISTS (SELECT 1 FROM "+q.executions+" WHERE schedule_id=$1 AND status='running')", def.ID).Scan(&active); err != nil {
				return zero, dbError(err)
			}
			if active {
				return zero, jl.ErrScheduleAlreadyRunning
			}
		}
		now, err := q.now()
		if err != nil {
			return zero, err
		}
		until := now.Add(lease)
		if !jl.ValidInstant(until) {
			return zero, jl.ErrInvalidArgument
		}
		run := jl.ScheduleRun{ID: newID("srun"), ScheduleID: def.ID, InstanceID: req.InstanceID, TriggerSource: req.TriggerSource,
			Status: jl.ScheduleRunRunning, LockedUntil: &until, StartedAt: now}
		if !def.AllowConcurrent {
			def.RunningRunID = run.ID
		}
		args := params{optional(def.RunningRunID), q.stamp(now), def.ID}
		stmt := "UPDATE " + q.schedules + " SET running_run_id=$1,updated_at=$2"
		if automatic {
			tick, next := instant(*req.ScheduledFor), instant(*req.NextRunAt)
			if tick.After(now) || !next.After(now) {
				return zero, jl.ErrInvalidTransition
			}
			run.ScheduledFor = &tick
			args = append(args, q.stamp(next), req.ExpectedRevision, q.stamp(tick))
			stmt += ",next_run_at=$4 WHERE id=$3 AND enabled AND NOT paused AND revision=$5 AND next_run_at=$6 AND $4>" + q.live("$2")
		} else {
			stmt += " WHERE id=$3 AND enabled"
		}
		if err = q.change(jl.ErrInvalidTransition, stmt, args...); err != nil {
			return zero, err
		}
		stmt = "INSERT INTO " + q.executions + ` (id,schedule_id,scheduled_for,locked_until,trigger_source,instance_id,started_at)
            SELECT $1,$2,$3,$4,$5,$6,$7`
		args = params{run.ID, run.ScheduleID, q.optionalStamp(run.ScheduledFor), q.stamp(until), run.TriggerSource, run.InstanceID, q.stamp(now)}
		if guarded {
			if lost(*req.Leader) {
				return zero, jl.ErrFencingMismatch
			}
			args = append(args, req.Leader.Generation)
			stmt += " WHERE EXISTS (SELECT 1 FROM " + q.leaders + " WHERE lock_name='scheduler' AND holder_id=$6 AND generation=$8 AND expires_at>" + q.live("$7") + ")"
		}
		err = q.change(jl.ErrFencingMismatch, stmt, args...)
		if errors.Is(err, jl.ErrAlreadyExists) {
			return zero, jl.ErrInvalidTransition
		}
		if err == nil && guarded && lost(*req.Leader) {
			return zero, jl.ErrFencingMismatch
		}
		return run, err
	})
}
