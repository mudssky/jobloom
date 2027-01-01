package sqlstore

import (
	"bytes"
	"context"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/dispatchwire"
	"github.com/mudssky/jobloom/go/internal/runstate"
)

// SubmitRun creates an immutable batch and all its members in one transaction.
func (s *Store) SubmitRun(ctx context.Context, req jl.SubmitRunRequest) (jl.Run, error) {
	req, err := req.Normalize()
	if err != nil {
		return jl.Run{}, err
	}
	return atomic(ctx, s, func(q session) (jl.Run, error) { return q.createRun(req, "", "", "") })
}

func (q session) createRun(req jl.SubmitRunRequest, parent, kind, reason string) (jl.Run, error) {
	now, err := q.now()
	if err != nil {
		return jl.Run{}, err
	}
	for _, item := range req.Items {
		if !item.Request(req).ValidAdmissionTime(now) {
			if parent != "" {
				return jl.Run{}, jl.ErrInvalidTransition
			}
			return jl.Run{}, jl.ErrInvalidArgument
		}
	}
	r := jl.Run{ID: newID("run"), TaskType: req.TaskType, Queue: req.Queue, Status: jl.RunStatusPending, ControlStatus: jl.RunControlActive,
		RunConcurrency: req.RunConcurrency, TotalItems: int64(len(req.Items)), Metadata: bytes.Clone(req.Metadata),
		ParentRunID: parent, RerunKind: kind, RerunReason: reason, CreatedAt: now, UpdatedAt: now}
	var finish any
	if p := req.OnFinish; p != nil {
		if err := q.validateTarget(&p.Target); err != nil {
			return jl.Run{}, err
		}
		finish = dispatchwire.Encode(p.Target, p.When).Text()
	}
	err = q.change(jl.ErrInvalidTransition, "INSERT INTO "+q.runs+` (id,task_type,queue,parent_run_id,rerun_kind,
      rerun_reason,run_concurrency,total_items,metadata_json,created_at,updated_at,on_finish_json) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10,$11)`,
		r.ID, r.TaskType, r.Queue, optional(parent), optional(kind), optional(reason), r.RunConcurrency, r.TotalItems, document(r.Metadata), q.stamp(now), finish)
	if err != nil {
		return jl.Run{}, err
	}
	list := make([]jl.Job, len(req.Items))
	for i, item := range req.Items {
		list[i] = pending(item.Request(req), r.ID, now)
	}
	if _, err = q.insertJobs(list, false); err != nil {
		return jl.Run{}, err
	}
	return r, q.wake()
}

func (q session) parent(id string, skip bool) (jl.Run, error) {
	return scanRun(q.row("SELECT "+runFields+" FROM "+q.runs+" WHERE id=$1"+q.lock(skip), id))
}

// RerunFailed creates a child containing only dead input items.
func (s *Store) RerunFailed(ctx context.Context, id, reason string) (jl.Run, error) {
	return s.child(ctx, id, "failed", reason)
}

// CloneRun creates a child containing every original input and no execution history.
func (s *Store) CloneRun(ctx context.Context, id, reason string) (jl.Run, error) {
	return s.child(ctx, id, "clone", reason)
}

func (s *Store) child(ctx context.Context, id, kind, reason string) (jl.Run, error) {
	return atomic(ctx, s, func(q session) (jl.Run, error) {
		r, err := q.parent(id, false)
		if err != nil {
			return jl.Run{}, err
		}
		stmt := "SELECT " + jobFields + " FROM " + q.jobs + " WHERE run_id=$1"
		if kind == "failed" {
			stmt += " AND status='dead'"
		}
		rows, err := query(q, scanJob, stmt+" ORDER BY id"+q.collation, id)
		if err != nil {
			return jl.Run{}, err
		}
		if len(rows) == 0 {
			return jl.Run{}, jl.ErrInvalidArgument
		}
		req := jl.SubmitRunRequest{TaskType: r.TaskType, Queue: r.Queue, RunConcurrency: r.RunConcurrency,
			Metadata: r.Metadata, MaxAttempts: rows[0].MaxAttempts, Items: make([]jl.SubmitRunItem, len(rows))}
		for i, j := range rows {
			if j.MaxAttempts != req.MaxAttempts {
				return jl.Run{}, jl.ErrInvalidTransition
			}
			req.Items[i] = jl.SubmitRunItem{ItemKey: j.ItemKey, DedupKey: j.DedupKey, ConcurrencyKey: j.ConcurrencyKey, Priority: j.Priority,
				Payload: j.Payload, TraceParent: j.TraceParent, CacheKey: j.CacheKey, ExecutionTimeout: j.ExecutionTimeout, ExpiresAt: j.ExpiresAt}
		}
		return q.createRun(req, id, kind, reason)
	})
}

// PauseRun blocks new claims while preserving in-flight attempts.
func (s *Store) PauseRun(ctx context.Context, id string) (jl.Run, error) {
	return s.control(ctx, id, jl.RunControlPaused)
}

// ResumeRun reopens a paused batch to eligible workers.
func (s *Store) ResumeRun(ctx context.Context, id string) (jl.Run, error) {
	return s.control(ctx, id, jl.RunControlActive)
}

// CancelRun revokes active work in a batch without overwriting its terminal members.
func (s *Store) CancelRun(ctx context.Context, id string) (jl.Run, error) {
	return s.control(ctx, id, jl.RunControlCancelled)
}

func (s *Store) control(ctx context.Context, id string, target jl.RunControlStatus) (jl.Run, error) {
	return atomic(ctx, s, func(q session) (jl.Run, error) {
		r, err := q.parent(id, false)
		if err != nil {
			return jl.Run{}, err
		}
		if r.FinishedAt != nil || target == r.ControlStatus {
			return jl.Run{}, jl.ErrInvalidTransition
		}
		now, err := q.now()
		if err != nil {
			return jl.Run{}, err
		}
		r.ControlStatus, r.UpdatedAt = target, now
		if target == jl.RunControlCancelled {
			// The parent is locked. Change only live jobs and their active
			// attempts. Already completed/dead members retain their results.
			n, err := q.exec("UPDATE "+q.jobs+` SET status='cancelled',
                fencing_token=CASE WHEN fencing_token < 9223372036854775807 THEN fencing_token+1 ELSE fencing_token END,
                active_attempt_id=NULL,locked_by=NULL,locked_until=NULL,finished_at=$1,updated_at=$1
                WHERE run_id=$2 AND status IN ('pending','retry_wait','running')`, q.stamp(now), id)
			if err != nil {
				return jl.Run{}, err
			}
			r.CancelledItems += n
			if r.CompletedItems+r.FailedItems+r.CancelledItems != r.TotalItems {
				return jl.Run{}, jl.ErrInvalidTransition
			}
			changed, err := q.exec("UPDATE "+q.attempts+` SET status='lost',finished_at=$1
              WHERE status='running' AND job_id IN (SELECT id FROM `+q.jobs+" WHERE run_id=$2 AND status='cancelled')", q.stamp(now), id)
			if err != nil {
				return jl.Run{}, err
			}
			if changed != r.RunningItems {
				return jl.Run{}, jl.ErrInvalidTransition
			}
			r.Status, r.FinishedAt, r.RunningItems = jl.RunStatusCancelled, &now, 0
		}
		if err := q.saveRun(&r); err != nil {
			return jl.Run{}, err
		}
		if target == jl.RunControlActive || target == jl.RunControlCancelled {
			return r, q.wake()
		}
		return r, nil
	})
}

func (q session) saveRun(r *jl.Run) error {
	if r.FinishedAt != nil {
		if err := q.sealRun(r); err != nil {
			return err
		}
	}
	return q.change(jl.ErrInvalidTransition, "UPDATE "+q.runs+` SET status=$1,control_status=$2,running_items=$3,
       completed_items=$4,failed_items=$5,cancelled_items=$6,started_at=$7,finished_at=$8,updated_at=$9,terminal_generation=$10 WHERE id=$11`,
		r.Status, r.ControlStatus, r.RunningItems, r.CompletedItems, r.FailedItems, r.CancelledItems,
		q.optionalStamp(r.StartedAt), q.optionalStamp(r.FinishedAt), q.stamp(r.UpdatedAt), r.TerminalGeneration, r.ID)
}

// transition is called exactly once in the transaction changing a member.
// Updating counters is independent of the size of a batch.
func (q session) transition(r *jl.Run, from, to jl.JobStatus, now time.Time) error {
	if r == nil {
		return nil
	}
	p := runstate.Transition(runstate.Progress[jl.RunStatus]{
		Status: r.Status, StartedAt: r.StartedAt, Total: r.TotalItems,
		Running: r.RunningItems, Completed: r.CompletedItems, Failed: r.FailedItems, Cancelled: r.CancelledItems,
		ControlCancelled: r.ControlStatus == jl.RunControlCancelled,
	}, from, to, &now)
	r.RunningItems, r.CompletedItems = p.Running, p.Completed
	r.FailedItems, r.CancelledItems = p.Failed, p.Cancelled
	r.Status, r.UpdatedAt = p.Status, now
	r.StartedAt, r.FinishedAt = p.StartedAt, p.FinishedAt
	return q.saveRun(r)
}
