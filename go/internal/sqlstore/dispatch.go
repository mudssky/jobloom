package sqlstore

import (
	"context"
	"errors"
	"math"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

// The template is TEXT, but its eventual standalone Job uses JSONB. Reject
// unsupported escapes or numbers up front; a future settlement must never
// be permanently blocked by an input that PostgreSQL cannot represent.
func (q session) validateTarget(t *jl.DispatchTarget) error {
	if !q.pg || t == nil {
		return nil
	}
	var ok bool
	if err := q.row("SELECT $1::jsonb IS NOT NULL", string(t.Payload)).Scan(&ok); err != nil {
		return dbError(err)
	}
	if !ok {
		return jl.ErrInvalidArgument
	}
	return nil
}

// SetSchedulePaused conditionally updates an Enqueue pause without moving the cursor.
func (s *Store) SetSchedulePaused(ctx context.Context, id string, expected int64, paused bool) (jl.ScheduleState, error) {
	return s.changeSchedule(ctx, id, expected, &paused)
}

// UnregisterSchedule retains history, target kind and the automatic high-water mark.
func (s *Store) UnregisterSchedule(ctx context.Context, id string, expected int64) (jl.ScheduleState, error) {
	return s.changeSchedule(ctx, id, expected, nil)
}

func (s *Store) changeSchedule(ctx context.Context, id string, expected int64, paused *bool) (jl.ScheduleState, error) {
	if !opswire.ValidID(id) || expected < 1 || expected > math.MaxInt32 {
		return jl.ScheduleState{}, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (jl.ScheduleState, error) {
		var zero jl.ScheduleState
		v, err := q.schedule(id)
		if err != nil {
			return zero, err
		}
		if v.Deleted || v.Revision != expected || paused != nil && v.Kind != jl.ScheduleEnqueue {
			return zero, jl.ErrInvalidTransition
		}
		if paused != nil && *paused == v.Paused {
			return v, nil
		}
		if paused == nil {
			var active bool
			if err := q.row("SELECT EXISTS(SELECT 1 FROM "+q.executions+" WHERE schedule_id=$1 AND status='running')", id).Scan(&active); err != nil {
				return zero, dbError(err)
			}
			if active {
				return zero, jl.ErrScheduleAlreadyRunning
			}
		}
		if v.Revision >= math.MaxInt32 {
			return zero, jl.ErrInvalidTransition
		}
		now, err := q.now()
		if err != nil {
			return zero, err
		}
		args := params{id, q.stamp(now)}
		change := "deleted=TRUE,retired_once=TRUE,enabled=FALSE,paused=FALSE,target_json=NULL,next_run_at=NULL,running_run_id=NULL"
		if paused != nil {
			change = "paused=" + args.bind(*paused)
		}
		if err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.schedules+" SET "+change+",revision=revision+1,updated_at=$2 WHERE id=$1", args...); err != nil {
			return zero, err
		}
		return q.schedule(id)
	})
}

// ListScheduleDefinitions exposes no target input or private keys.
func (s *Store) ListScheduleDefinitions(ctx context.Context, id string) ([]jl.ScheduleDefinition, error) {
	var args params
	where := "NOT deleted"
	if id != "" {
		if !opswire.ValidID(id) {
			return nil, jl.ErrInvalidArgument
		}
		where = "id=" + args.bind(id)
	}
	return query(s.read(ctx), func(row Row) (jl.ScheduleDefinition, error) {
		state, err := scanSchedule(row)
		return state.Definition(), err
	}, "SELECT "+scheduleFields+" FROM "+s.schedules+" WHERE "+where+" ORDER BY id"+s.collation, args...)
}

// ListDueSchedules seeks the indexed ascending tuple, never the Ops inventory.
func (s *Store) ListDueSchedules(ctx context.Context, f jl.DueScheduleFilter) ([]jl.ScheduleState, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	q := s.read(ctx)
	cutoff := f.Cutoff
	if !q.pg && cutoff.After(time.Now()) {
		cutoff = instant(time.Now())
	}
	args := params{q.stamp(cutoff)}
	stmt := "SELECT " + scheduleFields + " FROM " + s.schedules +
		" WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted AND next_run_at IS NOT NULL AND next_run_at<=$1"
	if q.pg {
		stmt += " AND next_run_at<=statement_timestamp()"
	}
	if after := f.After; after != nil {
		stmt += " AND (next_run_at,id" + q.collation + ")>(" + args.bind(q.stamp(after.Time)) + "," + args.bind(after.ID) + ")"
	}
	stmt += " ORDER BY next_run_at,id" + q.collation + " LIMIT " + args.bind(f.Limit)
	rows, err := query(q, scanSchedule, stmt, args...)
	if d := claimstats.DueFrom(ctx); d != nil {
		d.Rows, d.Seeks, d.Statements, d.Statement, d.Args = len(rows), 1, 1, stmt, args
	}
	return rows, err
}

const deliveryFields = `e.id,e.schedule_id,e.schedule_revision,e.trigger_source,e.scheduled_for,e.started_at,e.delivery_outcome,e.job_id,coalesce(j.status,'')`

func scanDelivery(row Row) (jl.ScheduleDelivery, error) {
	var d jl.ScheduleDelivery
	err := row.Scan(&d.ID, &d.ScheduleID, &d.Revision, &d.TriggerSource, nullable(&d.ScheduledFor), required(&d.StartedAt), &d.Outcome, &d.JobID, &d.JobStatus)
	return d, dbError(err)
}

func (q session) deliveries() string {
	return "SELECT " + deliveryFields + " FROM " + q.executions + " e LEFT JOIN " + q.jobs + " j ON j.id=e.job_id WHERE e.delivery_outcome IS NOT NULL"
}

// ListScheduleDeliveries reads retained delivery receipts with one status join.
func (s *Store) ListScheduleDeliveries(ctx context.Context, id string, p jl.Page) ([]jl.ScheduleDelivery, error) {
	p, err := p.Normalize()
	if err != nil || !opswire.ValidID(id) {
		return nil, jl.ErrInvalidArgument
	}
	q := s.read(ctx)
	if err = q.exists(s.schedules, id); err != nil {
		return nil, err
	}
	stmt := q.deliveries() + " AND e.schedule_id=$1"
	args := params{id}
	if cur := p.Before; cur != nil {
		stmt += " AND (e.started_at,e.id" + q.collation + ")<(" + args.bind(q.stamp(cur.Time)) + "," + args.bind(cur.ID) + ")"
	}
	stmt += " ORDER BY e.started_at DESC,e.id" + q.collation + " DESC LIMIT " + args.bind(p.Limit)
	return query(q, scanDelivery, stmt, args...)
}

func (q session) trimSchedule(id string) error {
	// Trimming old completed executions never removes an active lease.
	// The permanent automatic cursor does not depend on retained history.
	_, err := q.exec("DELETE FROM "+q.executions+" WHERE schedule_id=$1 AND status<>'running' AND (started_at,id"+q.collation+
		")<(SELECT started_at,id"+q.collation+" FROM "+q.executions+" WHERE schedule_id=$1 AND status<>'running' ORDER BY started_at DESC,id"+q.collation+" DESC LIMIT 1 OFFSET $2)",
		id, q.cfg.HistoryLimit-1)
	return err
}

// A dispatch hit never bumps or changes a pending Job. The unique partial
// index arbitrates a competing admission; re-read its exact owner after wait.
func (q session) dispatchJob(t jl.DispatchTarget, now time.Time) (jl.Job, jl.DispatchOutcome, error) {
	j := pending(t.Request(), "", now)
	for range 4 {
		n, err := q.insertJobs([]jl.Job{j}, true)
		if err != nil {
			return jl.Job{}, "", err
		}
		if n == 1 {
			return j, jl.DispatchEnqueued, nil
		}
		if t.DedupKey == "" {
			break
		}
		other, err := scanJob(q.row("SELECT "+jobFields+" FROM "+q.jobs+activeBinding+q.lock(false), t.Queue, t.DedupKey))
		if errors.Is(err, jl.ErrNotFound) {
			continue
		}
		if err != nil {
			return jl.Job{}, "", err
		}
		check, err := q.now()
		if err != nil {
			return jl.Job{}, "", err
		}
		if other.RunID != "" || other.JobType != t.JobType || other.Expired(check) {
			break
		}
		return other, jl.DispatchDeduplicated, nil
	}
	return jl.Job{}, "", jl.ErrAlreadyExists
}

// DispatchSchedule serializes Schedule → scheduler term → standalone Job.
// The exact occurrence, finished receipt and Job admission commit together.
func (s *Store) DispatchSchedule(ctx context.Context, req jl.ScheduleDispatch) (jl.ScheduleDelivery, error) {
	if err := req.Validate(); err != nil {
		return jl.ScheduleDelivery{}, err
	}
	return atomic(ctx, s, func(q session) (jl.ScheduleDelivery, error) {
		var zero jl.ScheduleDelivery
		def, err := q.schedule(req.ScheduleID)
		if err != nil {
			return zero, err
		}
		now, err := q.now()
		if err != nil {
			return zero, err
		}
		if err = req.Matches(def, now); err != nil {
			return zero, err
		}
		automatic := req.TriggerSource == jl.TriggerSchedule
		leader := automatic && def.Mode == jl.ScheduleModeLeader
		if leader {
			g, err := q.owned(*req.Leader, true)
			if err != nil {
				return zero, err
			}
			if g == nil {
				return zero, jl.ErrFencingMismatch
			}
		}
		id := newID("srun")
		if !automatic {
			id = "srun_" + req.RequestID
			prior, err := scanDelivery(q.row(q.deliveries()+" AND e.id=$1", id))
			if err == nil {
				if prior.ScheduleID != def.ID || prior.Revision != def.Revision || prior.TriggerSource != jl.TriggerManual {
					return zero, jl.ErrAlreadyExists
				}
				return prior, nil
			}
			if !errors.Is(err, jl.ErrNotFound) {
				return zero, err
			}
		}
		now, err = q.now()
		if err != nil {
			return zero, err
		}
		if err = req.Matches(def, now); err != nil {
			return zero, err
		}
		job, outcome, err := q.dispatchJob(*def.Target, now)
		if err != nil {
			return zero, err
		}
		args := params{id, def.ID, q.optionalStamp(req.ScheduledFor), req.TriggerSource, req.InstanceID, q.stamp(now), def.Revision, outcome, job.ID}
		stmt := "INSERT INTO " + q.executions + `(id,schedule_id,scheduled_for,trigger_source,instance_id,started_at,finished_at,status,
			duration_ms,schedule_revision,delivery_outcome,job_id) SELECT $1,$2,$3,$4,$5,$6,$6,'completed',0,$7,$8,$9`
		if leader {
			if lost(*req.Leader) {
				return zero, jl.ErrFencingMismatch
			}
			stmt += " WHERE EXISTS(SELECT 1 FROM " + q.leaders + " WHERE lock_name='scheduler' AND holder_id=$5 AND generation=" + args.bind(req.Leader.Generation) + " AND expires_at>" + q.live("$6") + ")"
		}
		if err = q.change(jl.ErrFencingMismatch, stmt, args...); err != nil {
			if automatic && errors.Is(err, jl.ErrAlreadyExists) {
				return zero, jl.ErrInvalidTransition
			}
			return zero, err
		}
		stmt = "UPDATE " + q.schedules + " SET last_run_at=$1,last_duration_ms=0,last_status='completed',last_summary=NULL,last_error=NULL,consecutive_failures=0,updated_at=$1"
		args = params{q.stamp(now), def.ID}
		if automatic {
			args = append(args, q.stamp(*req.ScheduledFor), q.stamp(*req.NextRunAt))
			stmt += ",last_scheduled_for=$3,next_run_at=$4 WHERE id=$2 AND next_run_at=$3 AND $4>" + q.live("$1")
		} else {
			stmt += " WHERE id=$2"
		}
		if err = q.change(jl.ErrInvalidTransition, stmt, args...); err != nil {
			return zero, err
		}
		if err = q.trimSchedule(def.ID); err != nil {
			return zero, err
		}
		if outcome == jl.DispatchEnqueued {
			if err = q.wake(); err != nil {
				return zero, err
			}
		}
		if leader && lost(*req.Leader) {
			return zero, jl.ErrFencingMismatch
		}
		return jl.ScheduleDelivery{ID: id, ScheduleID: def.ID, Revision: def.Revision, TriggerSource: req.TriggerSource,
			ScheduledFor: copyTime(req.ScheduledFor), StartedAt: now, Outcome: outcome, JobID: job.ID, JobStatus: job.Status}, nil
	})
}

func copyTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := instant(*t)
	return &v
}
