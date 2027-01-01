package sqlstore

import (
	"context"
	"errors"
	"slices"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func (q session) execution(parent, id string) (jl.ScheduleRun, error) {
	return scanExecution(q.row("SELECT "+executionFields+" FROM "+q.executions+" WHERE schedule_id=$1 AND id=$2"+q.lock(false), parent, id))
}

// Lock the definition and the exact execution before observing backend time.
// A lost concurrent execution never owns another execution's summary.
func (q session) proof(owner jl.ScheduleOwner) (jl.ScheduleRun, time.Time, error) {
	var zero time.Time
	if _, err := q.schedule(owner.ScheduleID); err != nil {
		return jl.ScheduleRun{}, zero, err
	}
	r, err := q.execution(owner.ScheduleID, owner.RunID)
	if errors.Is(err, jl.ErrNotFound) {
		return jl.ScheduleRun{}, zero, jl.ErrFencingMismatch
	}
	if err != nil {
		return jl.ScheduleRun{}, zero, err
	}
	now, err := q.now()
	if err != nil {
		return jl.ScheduleRun{}, zero, err
	}
	if r.Owner() != owner || r.Status != jl.ScheduleRunRunning || r.LockedUntil == nil || !r.LockedUntil.After(now) {
		return jl.ScheduleRun{}, zero, jl.ErrFencingMismatch
	}
	return r, now, nil
}

// HeartbeatScheduleRun extends the matching live execution independently of other runs.
func (s *Store) HeartbeatScheduleRun(ctx context.Context, owner jl.ScheduleOwner, lease time.Duration) error {
	lease, err := jl.NormalizeLease(lease)
	if err != nil {
		return err
	}
	_, err = atomic(ctx, s, func(q session) (struct{}, error) {
		r, now, err := q.proof(owner)
		if err != nil {
			return struct{}{}, err
		}
		until := now.Add(lease)
		if !jl.ValidInstant(until) {
			return struct{}{}, jl.ErrInvalidArgument
		}
		if r.LockedUntil.After(until) {
			until = *r.LockedUntil
		}
		stmt := "UPDATE " + q.executions + ` SET locked_until=$1 WHERE id=$2 AND schedule_id=$3 AND instance_id=$4
            AND status='running' AND locked_until>` + q.live("$5")
		args := params{q.stamp(until), r.ID, r.ScheduleID, r.InstanceID}
		if !q.pg {
			args = append(args, q.stamp(now))
		}
		return struct{}{}, q.change(jl.ErrFencingMismatch, stmt, args...)
	})
	return err
}

// FinishScheduleRun publishes a summary only for the current, unexpired execution.
func (s *Store) FinishScheduleRun(ctx context.Context, owner jl.ScheduleOwner, status jl.ScheduleRunStatus, summary, message string) (jl.ScheduleRun, error) {
	return atomic(ctx, s, func(q session) (jl.ScheduleRun, error) {
		r, now, err := q.proof(owner)
		if err != nil {
			return jl.ScheduleRun{}, err
		}
		if status != jl.ScheduleRunCompleted && status != jl.ScheduleRunFailed && status != jl.ScheduleRunSkipped {
			return jl.ScheduleRun{}, jl.ErrInvalidArgument
		}
		return q.finishExecution(r, now, status, summary, message, false)
	})
}

func (q session) finishExecution(r jl.ScheduleRun, now time.Time, status jl.ScheduleRunStatus, summary, message string, expired bool) (jl.ScheduleRun, error) {
	duration := max(int64(0), now.UnixMilli()-r.StartedAt.UnixMilli())
	sign := ">"
	if expired {
		sign = "<="
	}
	stmt := "UPDATE " + q.executions + ` SET status=$1,summary=$2,error_message=$3,locked_until=NULL,finished_at=$4,duration_ms=$5
        WHERE id=$6 AND schedule_id=$7 AND instance_id=$8 AND status='running' AND locked_until` + sign + q.live("$4")
	err := q.change(jl.ErrFencingMismatch, stmt, status, optional(summary), optional(message), q.stamp(now), duration, r.ID, r.ScheduleID, r.InstanceID)
	if err != nil {
		return jl.ScheduleRun{}, err
	}
	err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.schedules+` SET running_run_id=CASE WHEN running_run_id=$1 THEN NULL ELSE running_run_id END,
        last_run_at=$2,last_status=$3,last_summary=$4,last_error=$5,last_duration_ms=$6,updated_at=$2,
        consecutive_failures=CASE WHEN $3='failed' THEN consecutive_failures+1 WHEN $3='completed' THEN 0 ELSE consecutive_failures END
        WHERE id=$7`, r.ID, q.stamp(now), status, optional(summary), optional(message), duration, r.ScheduleID)
	if err != nil {
		return jl.ScheduleRun{}, err
	}
	r.Status, r.Summary, r.ErrorMessage = status, summary, message
	r.FinishedAt, r.DurationMs, r.LockedUntil = &now, &duration, nil
	return r, q.trimSchedule(r.ScheduleID)
}

// RescueScheduleLeases fails abandoned executions without repeating their scheduled tick.
func (s *Store) RescueScheduleLeases(ctx context.Context) ([]string, error) {
	return atomic(ctx, s, func(q session) ([]string, error) {
		cutoff, err := q.now()
		if err != nil {
			return nil, err
		}
		rows, err := query(q, scanExpired, "SELECT id,schedule_id FROM "+q.executions+
			" WHERE status='running' AND locked_until<=$1 ORDER BY locked_until LIMIT 256", q.stamp(cutoff))
		if err != nil {
			return nil, err
		}
		sortExpired(rows)
		ids := []string{}
		for _, c := range rows {
			if _, err = q.schedule(c.parent); errors.Is(err, jl.ErrNotFound) {
				continue
			} else if err != nil {
				return nil, err
			}
			r, err := q.execution(c.parent, c.id)
			if errors.Is(err, jl.ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if r.Status != jl.ScheduleRunRunning || r.LockedUntil.After(cutoff) {
				continue
			}
			now, err := q.now()
			if err != nil {
				return nil, err
			}
			if r.LockedUntil.After(now) {
				continue
			}
			if _, err = q.finishExecution(r, now, jl.ScheduleRunFailed, "", "lease_expired", true); err != nil {
				return nil, err
			}
			ids = append(ids, r.ID)
		}
		slices.Sort(ids)
		return ids, nil
	})
}
