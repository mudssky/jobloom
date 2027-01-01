package sqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/stepwire"
)

type stepSnapshot struct {
	now, until        time.Time
	attempt, previous int64
	raw, label        string
	count, used       int
}

// Lock in Job -> Attempt -> checkpoint order. The Job lock serializes the
// capacity decision even when two different, previously absent keys race.
// SQLite has already acquired its writer lock. Neither path runs host code.
func (q session) stepSnapshot(p jl.StepProof, key string, writing bool) (stepSnapshot, error) {
	var snap stepSnapshot
	var job jl.Job
	err := q.row("SELECT status,coalesce(active_attempt_id,''),fencing_token,locked_until FROM "+q.jobs+
		" WHERE id=$1"+q.lock(false), p.JobID).Scan(&job.Status, &job.ActiveAttemptID, &job.FencingToken, nullable(&job.LockedUntil))
	if err != nil {
		return snap, dbError(err)
	}
	if job.Status != jl.JobStatusRunning || job.ActiveAttemptID != p.AttemptID || job.FencingToken != p.FencingToken || job.LockedUntil == nil {
		return snap, jl.ErrFencingMismatch
	}
	var cutoff *time.Time
	err = q.row("SELECT attempt_no,execution_deadline FROM "+q.attempts+
		" WHERE job_id=$1 AND id=$2 AND fencing_token=$3 AND status='running'"+q.lock(false),
		p.JobID, p.AttemptID, p.FencingToken).Scan(&snap.attempt, nullable(&cutoff))
	err = dbError(err)
	if errors.Is(err, jl.ErrNotFound) {
		return snap, jl.ErrFencingMismatch
	}
	if err != nil {
		return snap, err
	}
	snap.until = *job.LockedUntil
	if cutoff != nil && cutoff.Before(snap.until) {
		snap.until = *cutoff
	}

	var size int
	err = q.row("SELECT result_json,coalesce(label,''),size_bytes,coalesce(reused_attempt,committed_attempt) FROM "+q.steps+
		" WHERE job_id=$1 AND step_key=$2"+q.lock(false), p.JobID, key).Scan(&snap.raw, &snap.label, &size, &snap.previous)
	err = dbError(err)
	missing := errors.Is(err, jl.ErrNotFound)
	if err != nil && !missing {
		return snap, err
	}
	if missing && writing {
		err = q.row("SELECT count(*),coalesce(sum(size_bytes),0) FROM "+q.steps+" WHERE job_id=$1", p.JobID).Scan(&snap.count, &snap.used)
		if err != nil {
			return snap, dbError(err)
		}
	}
	snap.now, err = q.now()
	if err != nil {
		return snap, err
	}
	if !snap.until.After(snap.now) {
		return snap, jl.ErrFencingMismatch
	}
	if !missing && (snap.previous > snap.attempt || size != len(snap.raw) || !stepwire.ValidResult([]byte(snap.raw))) {
		return snap, jl.ErrInvalidTransition
	}
	return snap, nil
}

// A statement may stall after its clock predicate passed. Both owner rows
// remain locked, so a fresh store clock suffices to roll back a late write.
func (q session) changeStep(until time.Time, stmt string, args ...any) error {
	if err := q.change(jl.ErrFencingMismatch, stmt, args...); err != nil {
		return err
	}
	now, err := q.now()
	if err != nil {
		return err
	}
	if !now.Before(until) {
		return jl.ErrFencingMismatch
	}
	return nil
}

// LoadStep supplies a private value only to the live owner. A later Attempt's
// first hit and its reuse receipt belong to the same transaction.
func (s *Store) LoadStep(ctx context.Context, p jl.StepProof, key string) (json.RawMessage, error) {
	if !stepwire.ValidKey(key) {
		return nil, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (json.RawMessage, error) {
		snap, err := q.stepSnapshot(p, key, false)
		if err != nil || snap.raw == "" {
			return nil, err
		}
		if snap.previous < snap.attempt {
			err = q.changeStep(snap.until, "UPDATE "+q.steps+
				" SET reused_attempt=$1,reused_at=$2 WHERE job_id=$3 AND step_key=$4 AND $5>"+q.live("$2"),
				snap.attempt, q.stamp(snap.now), p.JobID, key, q.stamp(snap.until))
			if err != nil {
				return nil, err
			}
		}
		return json.RawMessage(snap.raw), nil
	})
}

// CommitStep stores exact bytes once. A duplicate is an acknowledgement
// only when both the text and optional label are identical.
func (s *Store) CommitStep(ctx context.Context, p jl.StepProof, key string, result json.RawMessage, label string) error {
	if !stepwire.ValidKey(key) || !jl.ValidStepLabel(key, label) || !stepwire.ValidResult(result) {
		return jl.ErrInvalidArgument
	}
	_, err := atomic(ctx, s, func(q session) (struct{}, error) {
		var zero struct{}
		snap, err := q.stepSnapshot(p, key, true)
		if err != nil {
			return zero, err
		}
		if snap.raw != "" {
			if snap.raw != string(result) || snap.label != label {
				return zero, jl.ErrInvalidTransition
			}
			return zero, nil
		}
		if snap.count >= stepwire.MaxCount || snap.used+len(result) > stepwire.MaxTotal {
			return zero, jl.ErrInvalidTransition
		}
		return zero, q.changeStep(snap.until, "INSERT INTO "+q.steps+
			` (job_id,step_key,ordinal,label,result_json,size_bytes,committed_attempt,committed_at)
             SELECT $1,$2,$3,$4,$5,$6,$7,$8 WHERE $9>`+q.live("$8"),
			p.JobID, key, snap.count+1, optional(label), string(result), len(result), snap.attempt, q.stamp(snap.now), q.stamp(snap.until))
	})
	return err
}

// ListJobSteps uses a single snapshot to distinguish an existing empty Job
// from a concurrently cleaned one. No key or result column is selected.
func (s *Store) ListJobSteps(ctx context.Context, id string) (jl.JobSteps, error) {
	rows, err := query(s.read(ctx), func(row Row) (jl.JobStep, error) {
		var r jl.JobStep
		var committed *time.Time
		err := row.Scan(&r.Ordinal, &r.Label, &r.SizeBytes, &r.CommittedAttempt, nullable(&committed), &r.ReusedAttempt, nullable(&r.ReusedAt))
		if committed != nil {
			r.CommittedAt = *committed
		}
		return r, dbError(err)
	}, `SELECT coalesce(s.ordinal,0),coalesce(s.label,''),coalesce(s.size_bytes,0),
        coalesce(s.committed_attempt,0),s.committed_at,coalesce(s.reused_attempt,0),s.reused_at
        FROM `+s.jobs+" j LEFT JOIN "+s.steps+" s ON j.id=s.job_id WHERE j.id=$1 ORDER BY s.ordinal", id)
	if err != nil {
		return jl.JobSteps{}, err
	}
	out := jl.JobSteps{JobID: id, Present: len(rows) > 0, Steps: rows}
	if !out.Present || rows[0].Ordinal == 0 {
		out.Steps = []jl.JobStep{}
	}
	return out, nil
}
