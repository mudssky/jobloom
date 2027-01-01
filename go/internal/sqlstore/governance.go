package sqlstore

import (
	"context"
	"errors"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

// PauseQueue prevents new starts on queue.
func (s *Store) PauseQueue(ctx context.Context, queue string) (jl.QueuePauseState, error) {
	return s.setPause(ctx, queue, "", false, true)
}

// ResumeQueue removes only the queue-wide restriction.
func (s *Store) ResumeQueue(ctx context.Context, queue string) (jl.QueuePauseState, error) {
	return s.setPause(ctx, queue, "", false, false)
}

// PauseJobType prevents new starts of one type within queue.
func (s *Store) PauseJobType(ctx context.Context, queue, jobType string) (jl.QueuePauseState, error) {
	return s.setPause(ctx, queue, jobType, true, true)
}

// ResumeJobType removes only this queue-local type pause.
func (s *Store) ResumeJobType(ctx context.Context, queue, jobType string) (jl.QueuePauseState, error) {
	return s.setPause(ctx, queue, jobType, true, false)
}

func (s *Store) setPause(ctx context.Context, queue, typ string, typed, paused bool) (jl.QueuePauseState, error) {
	var zero jl.QueuePauseState
	if !opswire.ValidText(queue) || typed && !opswire.ValidText(typ) {
		return zero, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (jl.QueuePauseState, error) {
		if err := q.guard(q.pauses, queue, false); err != nil {
			return zero, err
		}
		if paused {
			now, err := q.now()
			if err != nil {
				return zero, err
			}
			_, err = q.exec("INSERT INTO "+q.pauses+
				" (id,queue,job_type,paused_at) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING",
				newID("pause"), queue, optional(typ), q.stamp(now))
			if err != nil {
				return zero, err
			}
		} else {
			stmt := "DELETE FROM " + q.pauses + " WHERE queue=$1 AND job_type "
			args := params{queue}
			if typed {
				stmt += "=" + args.bind(typ)
			} else {
				stmt += "IS NULL"
			}
			n, err := q.exec(stmt, args...)
			if err != nil {
				return zero, err
			}
			if n > 0 {
				if err := q.wake(); err != nil {
					return zero, err
				}
			}
		}
		return jl.QueuePauseState{Queue: queue, JobType: typ, Paused: paused}, nil
	})
}

// ListQueuePauses includes empty queues and active type restrictions.
func (s *Store) ListQueuePauses(ctx context.Context, f jl.QueuePauseFilter) ([]jl.QueuePause, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	return page(s.read(ctx), f.Page, func(row Row) (jl.QueuePause, error) {
		var p jl.QueuePause
		err := row.Scan(&p.ID, &p.Queue, &p.JobType, required(&p.PausedAt))
		return p, err
	}, "id,queue,coalesce(job_type,''),paused_at", s.pauses, "paused_at", filter{"queue", f.Queue})
}

// CooldownResource extends the shared gate even when ordinary pacing is disabled.
func (s *Store) CooldownResource(ctx context.Context, key string, delay time.Duration) (time.Time, error) {
	if !jl.ValidResourceKey(key) || !jl.ValidGovernanceDelay(delay) {
		return time.Time{}, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (time.Time, error) {
		if err := q.guard(q.resourceLimits, key, false); err != nil {
			return time.Time{}, err
		}
		rl, err := q.lockResourceLimit(key)
		if err != nil {
			return time.Time{}, err
		}
		if rl == nil {
			return time.Time{}, jl.ErrNotFound
		}
		now, err := q.now()
		if err != nil {
			return time.Time{}, err
		}
		until := now.Add(delay)
		if !jl.ValidInstant(until) {
			return time.Time{}, jl.ErrInvalidArgument
		}
		if rl.CooldownUntil != nil && !until.After(*rl.CooldownUntil) {
			return *rl.CooldownUntil, nil
		}
		return until, q.change(jl.ErrInvalidTransition, "UPDATE "+q.resourceLimits+
			" SET cooldown_until=$1,updated_at=$2 WHERE resource_key=$3", q.stamp(until), q.stamp(now), key)
	})
}

const activeBinding = " WHERE queue=$1 AND dedup_key=$2 AND status IN ('pending','retry_wait','running')"

// GetJobByDedupKey returns the active binding or nil.
func (s *Store) GetJobByDedupKey(ctx context.Context, queue, key string) (*jl.Job, error) {
	if !opswire.ValidText(queue) || !opswire.ValidText(key) {
		return nil, jl.ErrInvalidArgument
	}
	j, err := scanJob(s.read(ctx).row("SELECT "+jobFields+" FROM "+s.jobs+activeBinding, queue, key))
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &j, nil
}

// CancelByDedupKey never follows a recycled binding to its new owner.
func (s *Store) CancelByDedupKey(ctx context.Context, queue, key, id string, token int64) (jl.Job, error) {
	if !opswire.ValidText(queue) || !opswire.ValidText(key) || !opswire.ValidID(id) || token < 0 {
		return jl.Job{}, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (jl.Job, error) {
		// Lock the observed Run/Job, then re-read the active partial index
		// in a new READ COMMITTED statement. Never lock a replacement Job.
		j, r, err := q.lookup(id)
		if err != nil && !errors.Is(err, jl.ErrNotFound) {
			return jl.Job{}, err
		}
		var owner string
		if err := q.row("SELECT id FROM "+q.jobs+activeBinding, queue, key).Scan(&owner); err != nil {
			return jl.Job{}, dbError(err)
		}
		if owner != id || j.ID != id || j.FencingToken != token || j.Queue != queue || j.DedupKey != key {
			return jl.Job{}, jl.ErrInvalidTransition
		}
		now, err := q.now()
		if err != nil {
			return jl.Job{}, err
		}
		return q.settle(j, r, outcome{status: jl.JobStatusCancelled}, now)
	})
}

// PreviewDeadJobs applies all filters before the finished-time cursor and limit.
func (s *Store) PreviewDeadJobs(ctx context.Context, f jl.DeadJobFilter) ([]jl.DeadJob, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	q := s.read(ctx)
	stmt := "SELECT id,queue,job_type,finished_at,fencing_token,coalesce(last_error_code,'') FROM " + s.jobs +
		" WHERE status='dead' AND run_id IS NULL"
	var args params
	for _, v := range []filter{{"queue", f.Queue}, {"job_type", f.JobType}, {"last_error_code", f.ErrorCode}} {
		if v.value != "" {
			stmt += " AND " + v.column + "=" + args.bind(v.value)
		}
	}
	if f.FinishedFrom != nil {
		stmt += " AND finished_at>=" + args.bind(q.stamp(*f.FinishedFrom))
	}
	if f.FinishedBefore != nil {
		stmt += " AND finished_at<" + args.bind(q.stamp(*f.FinishedBefore))
	}
	return pageQuery(q, f.Page, func(row Row) (jl.DeadJob, error) {
		var j jl.DeadJob
		err := row.Scan(&j.ID, &j.Queue, &j.JobType, required(&j.FinishedAt), &j.FencingToken, &j.LastErrorCode)
		return j, err
	}, stmt, args, "finished_at")
}

// ReplayDeadJobs retries each exact death in its own transaction.
func (s *Store) ReplayDeadJobs(ctx context.Context, req jl.ReplayRequest) ([]jl.ReplayResult, error) {
	if s.cfg.ReadOnly {
		return nil, jl.ErrForbidden
	}
	return req.Apply(ctx, func(ctx context.Context, t jl.ReplayTarget) error {
		_, err := s.retryDead(ctx, t.ID, &t.FencingToken)
		return err
	})
}

// ExpireJobs inspects one bounded due page, locking Runs before Jobs and
// leaving ownership, Attempts and receipts untouched for competing winners.
func (s *Store) ExpireJobs(ctx context.Context, limit int) (int, error) {
	limit, err := jl.NormalizeExpiryLimit(limit)
	if err != nil {
		return 0, err
	}
	return atomic(ctx, s, func(q session) (int, error) {
		cutoff, err := q.now()
		if err != nil {
			return 0, err
		}
		rows, err := query(q, scanExpired, "SELECT id,coalesce(run_id,'') FROM "+q.jobs+
			" WHERE expires_at IS NOT NULL AND expires_at<=$1 AND status IN ('pending','retry_wait') ORDER BY expires_at,id"+q.collation+" LIMIT $2", q.stamp(cutoff), limit)
		if err != nil {
			return 0, err
		}
		count := 0
		for _, c := range rows {
			j, r, err := q.pair(c.id, c.parent, true)
			if errors.Is(err, jl.ErrNotFound) {
				continue
			}
			if err != nil {
				return 0, err
			}
			now, err := q.now()
			if err != nil {
				return 0, err
			}
			if !j.Expired(now) || j.Status != jl.JobStatusPending && j.Status != jl.JobStatusRetryWait ||
				j.ActiveAttemptID != "" || j.LockedBy != "" || j.LockedUntil != nil {
				continue
			}
			if _, err = q.settle(j, r, outcome{status: jl.JobStatusCancelled, code: "job_expired"}, now); err != nil {
				return 0, err
			}
			count++
		}
		return count, nil
	})
}
