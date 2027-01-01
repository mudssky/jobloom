package sqlstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func pending(r jl.EnqueueRequest, parent string, now time.Time) jl.Job {
	if r.RunAt.IsZero() {
		r.RunAt = now
	}
	return jl.Job{ID: newID("job"), RunID: parent, Queue: r.Queue, JobType: r.JobType, ItemKey: r.ItemKey, DedupKey: r.DedupKey,
		ConcurrencyKey: r.ConcurrencyKey, SubmissionID: r.SubmissionID, CacheKey: r.CacheKey, TraceParent: r.TraceParent, Priority: r.Priority, Status: jl.JobStatusPending,
		ExecutionTimeout: r.ExecutionTimeout, ExpiresAt: r.ExpiresAt, Payload: bytes.Clone(r.Payload), MaxAttempts: r.MaxAttempts, RunAt: r.RunAt, CreatedAt: now, UpdatedAt: now}
}

// Bound the number of parameters in a statement, not the transaction. A
// conflict in the final chunk rolls back the entire strict batch.
func (q session) insertJobs(items []jl.Job, onConflictIgnore bool) (int64, error) {
	var total int64
	for len(items) > 0 {
		chunk := items[:min(len(items), 64)]
		var args params
		values := make([]string, len(chunk))
		for i, j := range chunk {
			var timeout any
			if j.ExecutionTimeout != nil {
				timeout = j.ExecutionTimeout.Milliseconds()
			}
			values[i] = args.group(j.ID, optional(j.RunID), j.Queue, j.JobType, optional(j.ItemKey), optional(j.DedupKey),
				optional(j.ConcurrencyKey), optional(j.SubmissionID), optional(j.CacheKey), optional(j.TraceParent), j.Priority, document(j.Payload),
				j.MaxAttempts, q.stamp(j.RunAt), q.stamp(j.CreatedAt), q.stamp(j.UpdatedAt), timeout, q.optionalStamp(j.ExpiresAt))
		}
		stmt := "INSERT INTO " + q.jobs + ` (id,run_id,queue,job_type,item_key,dedup_key,concurrency_key,submission_id,cache_key,
            trace_parent,priority,payload_json,max_attempts,run_at,created_at,updated_at,execution_timeout_ms,expires_at) VALUES ` + strings.Join(values, ",")
		if onConflictIgnore {
			stmt += " ON CONFLICT DO NOTHING"
		}
		n, err := q.exec(stmt, args...)
		if err != nil {
			return 0, err
		}
		if !onConflictIgnore && n != int64(len(chunk)) {
			return 0, jl.ErrInvalidTransition
		}
		total += n
		items = items[len(chunk):]
	}
	return total, nil
}

// Admit borrows a caller-owned transaction. Never retry, commit or roll it
// back here: even a busy snapshot may require replaying business statements.
func (s *Store) Admit(ctx context.Context, tx Conn, r jl.EnqueueRequest) (jl.EnqueueOutcome, error) {
	if s.cfg.ReadOnly {
		return jl.EnqueueOutcome{}, jl.ErrForbidden
	}
	r, err := r.Normalize()
	if err != nil || tx == nil {
		return jl.EnqueueOutcome{}, jl.ErrInvalidArgument
	}
	return (session{Store: s, ctx: ctx, conn: tx}).admit(r)
}

// Enqueue admits one job, respecting retained receipts and active deduplication keys.
func (s *Store) Enqueue(ctx context.Context, r jl.EnqueueRequest) (jl.EnqueueOutcome, error) {
	r, err := r.Normalize()
	if err != nil {
		return jl.EnqueueOutcome{}, err
	}
	return atomic(ctx, s, func(q session) (jl.EnqueueOutcome, error) { return q.admit(r) })
}

func (q session) admit(req jl.EnqueueRequest) (jl.EnqueueOutcome, error) {
	var out jl.EnqueueOutcome
	now, err := q.now()
	if err != nil {
		return out, err
	}
	if !req.ValidAdmissionTime(now) {
		// A retained receipt resolves the original intent even when the
		// requested start is now too old for a fresh admission.
		if req.SubmissionID != "" {
			found, err := scanJob(q.row("SELECT "+jobFields+" FROM "+q.jobs+" WHERE queue=$1 AND submission_id=$2", req.Queue, req.SubmissionID))
			if err == nil {
				return jl.EnqueueOutcome{Job: found, Deduplicated: true}, nil
			}
			if !errors.Is(err, jl.ErrNotFound) {
				return out, err
			}
		}
		return out, jl.ErrInvalidArgument
	}
	j := pending(req, "", now)
	// DO NOTHING lets a host-owned PG transaction keep running after a
	// duplicate. Never turn a conflict into a second submission receipt.
	for range 4 {
		n, err := q.insertJobs([]jl.Job{j}, true)
		if err != nil {
			return out, err
		}
		if n == 1 {
			if err = q.wake(); err != nil {
				return out, err
			}
			return jl.EnqueueOutcome{Job: j}, nil
		}
		if j.SubmissionID != "" {
			found, err := scanJob(q.row("SELECT "+jobFields+" FROM "+q.jobs+" WHERE queue=$1 AND submission_id=$2", j.Queue, j.SubmissionID))
			if errors.Is(err, jl.ErrNotFound) {
				return out, jl.ErrAlreadyExists
			}
			if err != nil {
				return out, err
			}
			return jl.EnqueueOutcome{Job: found, Deduplicated: true}, nil
		}
		if j.DedupKey == "" {
			return out, jl.ErrAlreadyExists
		}
		stmt := "SELECT " + jobFields + " FROM " + q.jobs + " WHERE queue=$1 AND dedup_key=$2 AND status IN ('pending','retry_wait','running')" + q.lock(false)
		found, err := scanJob(q.row(stmt, j.Queue, j.DedupKey))
		if errors.Is(err, jl.ErrNotFound) {
			continue
		} // the conflicting job just left the partial index
		if err != nil {
			return out, err
		}
		now, err = q.now()
		if err != nil {
			return out, err
		}
		bump := found.Status != jl.JobStatusRunning && !found.Expired(now) && j.Priority > found.Priority
		if bump {
			found.Priority = j.Priority
			if found.Status == jl.JobStatusPending && j.RunAt.Before(found.RunAt) {
				found.RunAt = j.RunAt
			}
			found.UpdatedAt = now
			err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.jobs+" SET priority=$1,run_at=$2,updated_at=$3 WHERE id=$4",
				found.Priority, q.stamp(found.RunAt), q.stamp(found.UpdatedAt), found.ID)
			if err != nil {
				return out, err
			}
			if err = q.wake(); err != nil {
				return out, err
			}
		}
		return jl.EnqueueOutcome{Job: found, Deduplicated: true, PriorityBumped: bump}, nil
	}
	return out, jl.ErrAlreadyExists
}

// EnqueueBatch strictly admits every input or commits nothing, including across SQL chunks.
func (s *Store) EnqueueBatch(ctx context.Context, items []jl.EnqueueRequest) ([]jl.Job, error) {
	if len(items) == 0 {
		return nil, jl.ErrInvalidArgument
	}
	inputs := make([]jl.EnqueueRequest, len(items))
	for i, r := range items {
		v, err := r.Normalize()
		if err != nil {
			return nil, err
		}
		inputs[i] = v
	}
	return atomic(ctx, s, func(q session) ([]jl.Job, error) {
		now, err := q.now()
		if err != nil {
			return nil, err
		}
		out := make([]jl.Job, len(inputs))
		for i, r := range inputs {
			if !r.ValidAdmissionTime(now) {
				return nil, jl.ErrInvalidArgument
			}
			out[i] = pending(r, "", now)
		}
		if _, err = q.insertJobs(out, false); err != nil {
			return nil, err
		}
		return out, q.wake()
	})
}
