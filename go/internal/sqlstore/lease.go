package sqlstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

type ownership struct {
	attempt string
	token   int64
}

func (p ownership) valid(j jl.Job, now time.Time) bool {
	return j.Status == jl.JobStatusRunning && j.ActiveAttemptID == p.attempt && j.FencingToken == p.token &&
		j.LockedUntil != nil && j.LockedUntil.After(now)
}

func (q session) attemptDeadline(j jl.Job) (*time.Time, error) {
	if j.ExecutionTimeout == nil {
		return nil, nil
	}
	var at time.Time
	err := q.row("SELECT execution_deadline FROM "+q.attempts+
		" WHERE id=$1 AND job_id=$2 AND fencing_token=$3 AND status='running'"+q.lock(false),
		j.ActiveAttemptID, j.ID, j.FencingToken).Scan(required(&at))
	if errors.Is(dbError(err), jl.ErrNotFound) {
		return nil, jl.ErrFencingMismatch
	}
	return &at, dbError(err)
}

// Heartbeat extends only a live matching attempt, without shortening its lease.
func (s *Store) Heartbeat(ctx context.Context, id, attempt string, token int64, lease time.Duration, phase string) error {
	lease, err := jl.NormalizeLease(lease)
	if err != nil {
		return err
	}
	_, err = atomic(ctx, s, func(q session) (struct{}, error) {
		var ok struct{}
		j, _, err := q.lookup(id)
		if err != nil {
			return ok, err
		}
		if j.Status != jl.JobStatusRunning || j.ActiveAttemptID != attempt || j.FencingToken != token {
			return ok, jl.ErrFencingMismatch
		}
		cutoff, err := q.attemptDeadline(j)
		if err != nil {
			return ok, err
		}
		now, err := q.now()
		if err != nil {
			return ok, err
		}
		if !(ownership{attempt, token}).valid(j, now) {
			return ok, jl.ErrFencingMismatch
		}
		until := now.Add(lease)
		if !jl.ValidInstant(until) {
			return ok, jl.ErrInvalidArgument
		}
		if j.LockedUntil.After(until) {
			until = *j.LockedUntil
		}
		if cutoff != nil && cutoff.Before(until) {
			until = *cutoff
		}
		err = q.change(jl.ErrFencingMismatch, "UPDATE "+q.jobs+` SET locked_until=$1,updated_at=$2,phase=coalesce($3,phase)
         WHERE id=$4 AND status='running' AND active_attempt_id=$5 AND fencing_token=$6 AND locked_until>`+q.live("$2"),
			q.stamp(until), q.stamp(now), optional(phase), id, attempt, token)
		if err != nil {
			return ok, err
		}
		if phase != "" {
			err = q.change(jl.ErrFencingMismatch, "UPDATE "+q.attempts+` SET phase=$1 WHERE job_id=$2 AND id=$3
                AND fencing_token=$4 AND status='running'`, phase, id, attempt, token)
		}
		return ok, err
	})
	return err
}

type outcome struct {
	status        jl.JobStatus
	proof         *ownership
	result        json.RawMessage
	code, message string
	retryAt       *time.Time
}

// Complete fences and commits a result together with the attempt and any run counters.
func (s *Store) Complete(ctx context.Context, id, attempt string, token int64, result json.RawMessage) (jl.Job, error) {
	return s.finish(ctx, id, outcome{status: jl.JobStatusCompleted, proof: &ownership{attempt, token}, result: result})
}

// FailOrRetry closes the owned attempt; a nil retry time denotes permanent failure.
func (s *Store) FailOrRetry(ctx context.Context, id, attempt string, token int64, code, message string, retryAt *time.Time) (jl.Job, error) {
	return s.finish(ctx, id, outcome{status: jl.JobStatusDead, proof: &ownership{attempt, token}, code: code, message: message, retryAt: retryAt})
}

// CancelJob invalidates the active attempt and releases its batch slot atomically.
func (s *Store) CancelJob(ctx context.Context, id string) (jl.Job, error) {
	return s.finish(ctx, id, outcome{status: jl.JobStatusCancelled})
}

func (s *Store) finish(ctx context.Context, id string, o outcome) (jl.Job, error) {
	return atomic(ctx, s, func(q session) (jl.Job, error) {
		j, r, err := q.lookup(id)
		if err != nil {
			return jl.Job{}, err
		}
		now, err := q.now()
		if err != nil {
			return jl.Job{}, err
		}
		return q.settle(j, r, o, now)
	})
}

func (q session) settle(j jl.Job, r *jl.Run, o outcome, now time.Time) (jl.Job, error) {
	var zero jl.Job
	old, attempt, token := j.Status, j.ActiveAttemptID, j.FencingToken
	if o.proof != nil && !o.proof.valid(j, now) {
		return zero, jl.ErrFencingMismatch
	}
	if len(o.result) > 0 && !validDocument(o.result) || o.retryAt != nil && !jl.ValidInstant(*o.retryAt) {
		return zero, jl.ErrInvalidArgument
	}
	j.Status, j.UpdatedAt, j.FinishedAt = o.status, now, &now
	state := jl.AttemptStatusLost
	switch o.status {
	case jl.JobStatusCancelled:
		if old != jl.JobStatusPending && old != jl.JobStatusRetryWait && old != jl.JobStatusRunning {
			return zero, jl.ErrInvalidTransition
		}
		// At saturation, closing the state and clearing the live proof still
		// revokes the attempt. Only a new claim needs a strictly newer token.
		if o.code == "job_expired" {
			j.LastErrorCode, j.LastErrorMessage = o.code, ""
		} else if token < math.MaxInt64 {
			j.FencingToken++
		}
	case jl.JobStatusCompleted:
		state = jl.AttemptStatusCompleted
		j.Result = bytes.Clone(o.result)
	case jl.JobStatusDead:
		j.LastErrorCode, j.LastErrorMessage = o.code, o.message
		if o.proof != nil {
			state = jl.AttemptStatusFailed
		}
		if o.retryAt != nil && j.Attempts < j.MaxAttempts && j.Expired(now) {
			j.Status, j.LastErrorCode, j.LastErrorMessage = jl.JobStatusCancelled, "job_expired", ""
		} else if o.retryAt != nil && j.Attempts < j.MaxAttempts {
			j.Status, j.RunAt, j.FinishedAt = jl.JobStatusRetryWait, instant(*o.retryAt), nil
			if o.proof != nil {
				state = jl.AttemptStatusRetry
			}
		}
	default:
		return zero, jl.ErrInvalidTransition
	}
	// Recheck the proof in the actual write. The preceding row lock alone
	// cannot prevent expiry between decoding the row and updating it.
	stmt := "UPDATE " + q.jobs + ` SET status=$1,fencing_token=$2,run_at=$3,result_json=$4,
        last_error_code=$5,last_error_message=$6,finished_at=$7,updated_at=$8,
        active_attempt_id=NULL,locked_by=NULL,locked_until=NULL WHERE id=$9 AND status=$10`
	args := params{j.Status, j.FencingToken, q.stamp(j.RunAt), document(j.Result),
		optional(j.LastErrorCode), optional(j.LastErrorMessage), q.optionalStamp(j.FinishedAt), q.stamp(now), j.ID, old}
	mismatch := jl.ErrInvalidTransition
	if o.proof != nil {
		stmt += " AND active_attempt_id=" + args.bind(o.proof.attempt) + " AND fencing_token=" + args.bind(o.proof.token) + " AND locked_until>" + q.live("$8")
		mismatch = jl.ErrFencingMismatch
	} else if o.status == jl.JobStatusDead {
		stmt += " AND locked_until<=" + q.live("$8")
	}
	if err := q.change(mismatch, stmt, args...); err != nil {
		return zero, err
	}
	if old == jl.JobStatusRunning {
		err := q.change(jl.ErrFencingMismatch, "UPDATE "+q.attempts+` SET status=$1,result_json=$2,error_code=$3,
            error_message=$4,finished_at=$5 WHERE id=$6 AND job_id=$7 AND fencing_token=$8 AND status='running'`,
			state, document(o.result), optional(o.code), optional(o.message), q.stamp(now), attempt, j.ID, token)
		if err != nil {
			return zero, err
		}
	}
	j.ActiveAttemptID, j.LockedBy, j.LockedUntil = "", "", nil
	if err := q.transition(r, old, j.Status, now); err != nil {
		return zero, err
	}
	if j.Status == jl.JobStatusRetryWait || j.Status == jl.JobStatusCancelled {
		return j, q.wake()
	}
	return j, nil
}

// RetryDeadJob resets the retry budget without reusing a lifetime fencing token.
func (s *Store) RetryDeadJob(ctx context.Context, id string) (jl.Job, error) {
	return s.retryDead(ctx, id, nil)
}

func (s *Store) retryDead(ctx context.Context, id string, token *int64) (jl.Job, error) {
	return atomic(ctx, s, func(q session) (jl.Job, error) {
		j, r, err := q.lookup(id)
		if err != nil {
			return jl.Job{}, err
		}
		if j.Status != jl.JobStatusDead || token != nil && (r != nil || j.FencingToken != *token) || r != nil && (r.ControlStatus == jl.RunControlCancelled || r.TerminalGeneration == math.MaxInt64) {
			return jl.Job{}, jl.ErrInvalidTransition
		}
		now, err := q.now()
		if err != nil {
			return jl.Job{}, err
		}
		if j.Expired(now) {
			return jl.Job{}, jl.ErrInvalidTransition
		}
		// The active-key partial index rejects a conflicting replay. Lifetime
		// attempts and fencing_token are never reset when reopening the budget.
		err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.jobs+` SET status='pending',attempts=0,run_at=$1,
            updated_at=$1,finished_at=NULL,phase=NULL,result_json=NULL,last_error_code=NULL,last_error_message=NULL
            WHERE id=$2 AND status='dead' AND (expires_at IS NULL OR expires_at>`+q.live("$1")+")", q.stamp(now), id)
		if err != nil {
			return jl.Job{}, err
		}
		if err = q.transition(r, j.Status, jl.JobStatusPending, now); err != nil {
			return jl.Job{}, err
		}
		j.Status, j.Attempts, j.FinishedAt, j.Result = jl.JobStatusPending, 0, nil, nil
		j.Phase, j.LastErrorCode, j.LastErrorMessage = "", "", ""
		j.RunAt, j.UpdatedAt = now, now
		return j, q.wake()
	})
}

type expired struct{ id, parent string }

func scanExpired(row Row) (expired, error) {
	var item expired
	err := row.Scan(&item.id, &item.parent)
	return item, err
}
func sortExpired(items []expired) {
	slices.SortFunc(items, func(a, b expired) int {
		if c := strings.Compare(a.parent, b.parent); c != 0 {
			return c
		}
		return strings.Compare(a.id, b.id)
	})
}

// RescueExpiredLeases rechecks and recovers a bounded page of expired attempts.
func (s *Store) RescueExpiredLeases(ctx context.Context) ([]string, error) {
	return atomic(ctx, s, func(q session) ([]string, error) {
		cutoff, err := q.now()
		if err != nil {
			return nil, err
		}
		rows, err := query(q, scanExpired, "SELECT id,coalesce(run_id,'') FROM "+q.jobs+
			" WHERE status='running' AND locked_until<=$1 ORDER BY locked_until LIMIT 256", q.stamp(cutoff))
		if err != nil {
			return nil, err
		}
		// A late heartbeat may briefly hold a lock even when it must fail.
		// Wait in deterministic order and recheck instead of skipping it.
		sortExpired(rows)
		ids := []string{}
		for _, c := range rows {
			j, r, err := q.pair(c.id, c.parent, false)
			if errors.Is(err, jl.ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if j.Status != jl.JobStatusRunning || j.LockedUntil.After(cutoff) {
				continue
			}
			deadline, err := q.attemptDeadline(j)
			if err != nil {
				return nil, err
			}
			now, err := q.now()
			if err != nil {
				return nil, err
			}
			if j.LockedUntil.After(now) {
				continue
			}
			code, msg := "lease_expired", "worker lease expired"
			if deadline != nil && deadline.Equal(*j.LockedUntil) {
				code, msg = "execution_timeout", "execution timed out"
			}
			_, err = q.settle(j, r, outcome{status: jl.JobStatusDead, code: code, message: msg, retryAt: &now}, now)
			if err != nil {
				return nil, err
			}
			ids = append(ids, j.ID)
		}
		slices.Sort(ids)
		return ids, nil
	})
}
