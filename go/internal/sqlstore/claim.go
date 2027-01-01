package sqlstore

import (
	"context"
	"errors"
	"math"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

type candidate struct {
	id, parent, concurrencyKey string
	priority                   jl.Priority
	at                         time.Time
}

const window = 64

// Discover a page without pinning locks on its entire priority range. A
// saturated batch or a page of locked rows cannot hide later eligible jobs.
func (q session) candidates(req jl.ClaimRequest, cutoff time.Time, after *candidate, pageSize int) ([]candidate, error) {
	stmt := "SELECT j.id,coalesce(j.run_id,''),coalesce(j.concurrency_key,''),j.priority,j.run_at FROM " + q.jobs + ` j
        WHERE j.queue=$1 AND j.status IN ('pending','retry_wait') AND j.run_at<=$2
        AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM ` + q.runs + ` r
         WHERE r.id=j.run_id AND r.control_status='active' AND r.running_items<r.run_concurrency))`
	args := params{req.Queue, q.stamp(cutoff)}
	if len(req.AcceptedJobTypes) > 0 {
		types := make([]any, len(req.AcceptedJobTypes))
		for i, t := range req.AcceptedJobTypes {
			types[i] = t
		}
		stmt += " AND j.job_type IN " + args.group(types...)
	}
	if after != nil {
		pri, at, id := args.bind(after.priority), args.bind(q.stamp(after.at)), args.bind(after.id)
		stmt += " AND (j.priority<" + pri + " OR (j.priority=" + pri + " AND (j.run_at>" + at + " OR (j.run_at=" + at + " AND j.id" + q.collation + ">" + id + "))))"
	}
	stmt += " ORDER BY j.priority DESC,j.run_at,j.id" + q.collation + " LIMIT " + args.bind(pageSize)
	return query(q, func(row Row) (candidate, error) {
		var c candidate
		err := row.Scan(&c.id, &c.parent, &c.concurrencyKey, &c.priority, required(&c.at))
		return c, err
	}, stmt, args...)
}

// A job cannot change membership. Always acquire the Run before its Job,
// including during cancellation, completion and rescue. Only claim uses
// SKIP LOCKED; the other paths serialize and recheck their original proof.
func (q session) pair(id, parent string, skip bool) (jl.Job, *jl.Run, error) {
	var r *jl.Run
	if parent != "" {
		locked, err := q.parent(parent, skip)
		if err != nil {
			return jl.Job{}, nil, err
		}
		r = &locked
	}
	j, err := scanJob(q.row("SELECT "+jobFields+" FROM "+q.jobs+" WHERE id=$1"+q.lock(skip), id))
	if err != nil {
		return jl.Job{}, nil, err
	}
	if j.RunID != parent {
		return jl.Job{}, nil, jl.ErrInvalidTransition
	}
	return j, r, nil
}

func (q session) lookup(id string) (jl.Job, *jl.Run, error) {
	var parent string
	if err := q.row("SELECT coalesce(run_id,'') FROM "+q.jobs+" WHERE id=$1", id).Scan(&parent); err != nil {
		return jl.Job{}, nil, dbError(err)
	}
	return q.pair(id, parent, false)
}

// Claim reserves eligible jobs and creates their attempts in one transaction.
func (s *Store) Claim(ctx context.Context, req jl.ClaimRequest) ([]jl.ClaimedJob, error) {
	req, err := req.Normalize()
	if err != nil {
		return nil, err
	}
	return atomic(ctx, s, func(q session) ([]jl.ClaimedJob, error) {
		result := make([]jl.ClaimedJob, 0, min(window, req.Limit))
		if req.AcceptedJobTypes != nil && len(req.AcceptedJobTypes) == 0 {
			return result, nil
		}
		clamped, err := q.clampGlobalLimit(req.Queue, req.Limit)
		if err != nil {
			return nil, err
		}
		if clamped <= 0 {
			return result, nil
		}
		req.Limit = clamped
		cutoff, err := q.now()
		if err != nil {
			return nil, err
		}
		maxScanned := max(req.Limit*16, 256)
		scanned := 0
		saturated := map[string]bool{}
		var after *candidate
		for len(result) < req.Limit && scanned < maxScanned {
			pageSize := window
			rows, err := q.candidates(req, cutoff, after, pageSize)
			if err != nil {
				return nil, err
			}
			for _, row := range rows {
				if scanned >= maxScanned {
					break
				}
				scanned++
				if row.concurrencyKey != "" && saturated[row.concurrencyKey] {
					continue
				}
				// Consistent lock order: ResourceLimit -> Run -> Job -> Attempt.
				var rl *jl.ResourceLimit
				if row.concurrencyKey != "" {
					rl, err = q.lockResourceLimit(row.concurrencyKey)
					if err != nil {
						return nil, err
					}
					if rl != nil {
						checkNow, err := q.now()
						if err != nil {
							return nil, err
						}
						if rl.NextAllowedAt != nil && rl.NextAllowedAt.After(checkNow) {
							saturated[row.concurrencyKey] = true
							continue
						}
						if rl.MaxConcurrency != nil {
							var running int
							if err := q.row("SELECT count(*) FROM "+q.jobs+" WHERE concurrency_key=$1 AND status='running'", row.concurrencyKey).Scan(&running); err != nil {
								return nil, dbError(err)
							}
							if running >= *rl.MaxConcurrency {
								saturated[row.concurrencyKey] = true
								continue
							}
						}
					}
				}
				j, r, err := q.pair(row.id, row.parent, true)
				if errors.Is(err, jl.ErrNotFound) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if j.ConcurrencyKey != row.concurrencyKey {
					continue
				}
				if j.Status != jl.JobStatusPending && j.Status != jl.JobStatusRetryWait || j.RunAt.After(cutoff) ||
					r != nil && (r.ControlStatus != jl.RunControlActive || r.RunningItems >= int64(r.RunConcurrency)) {
					continue
				}
				now, err := q.now()
				if err != nil {
					return nil, err
				}
				if j.RunAt.After(now) {
					continue
				}
				if rl != nil && rl.NextAllowedAt != nil && rl.NextAllowedAt.After(now) {
					saturated[row.concurrencyKey] = true
					continue
				}
				claim, err := q.assign(j, r, req, now)
				if err != nil {
					return nil, err
				}
				if rl != nil && rl.MinInterval != nil {
					nextAllowed := now.Add(*rl.MinInterval)
					if !jl.ValidInstant(nextAllowed) {
						return nil, jl.ErrInvalidArgument
					}
					if err := q.change(jl.ErrInvalidTransition, "UPDATE "+q.resourceLimits+" SET next_allowed_at=$1,updated_at=$2 WHERE resource_key=$3",
						q.stamp(nextAllowed), q.stamp(now), rl.ResourceKey); err != nil {
						return nil, err
					}
				}
				result = append(result, claim)
				if len(result) == req.Limit {
					return result, nil
				}
			}
			if len(rows) < pageSize {
				break
			}
			after = &rows[len(rows)-1]
		}
		return result, nil
	})
}

func (q session) assign(j jl.Job, r *jl.Run, req jl.ClaimRequest, now time.Time) (jl.ClaimedJob, error) {
	var zero jl.ClaimedJob
	if j.FencingToken == math.MaxInt64 || j.Attempts >= j.MaxAttempts {
		return zero, jl.ErrInvalidTransition
	}
	deadline := now.Add(req.LeaseDuration)
	if !jl.ValidInstant(deadline) {
		return zero, jl.ErrInvalidArgument
	}
	old := j.Status
	j.Status, j.LockedUntil, j.UpdatedAt = jl.JobStatusRunning, &deadline, now
	j.ActiveAttemptID, j.LockedBy, j.Phase = newID("att"), req.WorkerID, ""
	j.FencingToken++
	j.Attempts++
	if j.StartedAt == nil {
		j.StartedAt = &now
	}
	err := q.change(jl.ErrInvalidTransition, "UPDATE "+q.jobs+` SET status='running',attempts=$1,fencing_token=$2,
        active_attempt_id=$3,locked_by=$4,locked_until=$5,started_at=$6,updated_at=$7,phase=NULL WHERE id=$8 AND status=$9`,
		j.Attempts, j.FencingToken, j.ActiveAttemptID, j.LockedBy, q.stamp(deadline), q.stamp(*j.StartedAt), q.stamp(now), j.ID, old)
	if err != nil {
		return zero, err
	}
	a := jl.Attempt{ID: j.ActiveAttemptID, JobID: j.ID, AttemptNo: j.FencingToken, FencingToken: j.FencingToken,
		WorkerID: req.WorkerID, Status: jl.AttemptStatusRunning, StartedAt: now}
	err = q.change(jl.ErrInvalidTransition, "INSERT INTO "+q.attempts+` (id,job_id,attempt_no,fencing_token,worker_id,started_at)
        VALUES ($1,$2,$3,$3,$4,$5)`, a.ID, j.ID, a.FencingToken, a.WorkerID, q.stamp(now))
	if err != nil {
		return zero, err
	}
	if err = q.transition(r, old, j.Status, now); err != nil {
		return zero, err
	}
	return jl.ClaimedJob{Job: j, Attempt: a}, nil
}
