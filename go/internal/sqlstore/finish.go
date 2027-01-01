package sqlstore

import (
	"context"
	"math"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/dispatchwire"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

// SubmitRunWithFinish admits a normalized immutable policy with all members.
func (s *Store) SubmitRunWithFinish(ctx context.Context, r jl.SubmitRunRequest) (jl.Run, error) {
	if r.OnFinish == nil {
		return jl.Run{}, jl.ErrInvalidArgument
	}
	return s.SubmitRun(ctx, r)
}

// Only a nonterminal locked parent can reach this point. The terminal
// snapshot, optional standalone admission, and generation update all roll
// back with the member on any conflict or failure.
func (q session) sealRun(r *jl.Run) error {
	var raw string
	if err := q.row("SELECT coalesce(on_finish_json,'') FROM "+q.runs+" WHERE id=$1 AND finished_at IS NULL", r.ID).Scan(&raw); err != nil {
		return dbError(err)
	}
	if raw == "" {
		return nil
	}
	if r.TerminalGeneration >= math.MaxInt64 {
		return jl.ErrInvalidTransition
	}
	p, err := dispatchwire.Decode([]byte(raw), true)
	if err != nil {
		return err
	}
	r.TerminalGeneration++
	f, req := p.Seal(*r)
	if req != nil {
		j := pending(*req, "", *r.FinishedAt)
		if _, err = q.insertJobs([]jl.Job{j}, false); err != nil {
			return err
		}
		f.JobID = j.ID
		if err = q.wake(); err != nil {
			return err
		}
	}
	err = q.change(jl.ErrInvalidTransition, "INSERT INTO "+q.finishes+`(run_id,terminal_generation,status,total_items,
		completed_items,failed_items,cancelled_items,finished_at,job_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		f.RunID, f.TerminalGeneration, f.Status, f.TotalItems, f.CompletedItems, f.FailedItems, f.CancelledItems, q.stamp(f.FinishedAt), optional(f.JobID))
	if err != nil {
		return err
	}
	if f.TerminalGeneration > 16 {
		_, err = q.exec("DELETE FROM "+q.finishes+" WHERE run_id=$1 AND terminal_generation<=$2", r.ID, f.TerminalGeneration-16)
	}
	return err
}

// ListRunFinishes joins all retained targets in one bounded query.
func (s *Store) ListRunFinishes(ctx context.Context, id string) (jl.RunFinishHistory, error) {
	if !opswire.ValidID(id) {
		return jl.RunFinishHistory{}, jl.ErrInvalidArgument
	}
	q := s.read(ctx)
	if err := q.exists(s.runs, id); err != nil {
		return jl.RunFinishHistory{}, err
	}
	rows, err := query(q, func(row Row) (jl.RunFinish, error) {
		var f jl.RunFinish
		err := row.Scan(&f.RunID, &f.TerminalGeneration, &f.Status, &f.TotalItems, &f.CompletedItems, &f.FailedItems,
			&f.CancelledItems, required(&f.FinishedAt), &f.JobID, &f.JobStatus)
		f.Outcome = jl.DispatchSkipped
		if f.JobID != "" {
			f.Outcome = jl.DispatchEnqueued
		}
		return f, err
	}, `SELECT f.run_id,f.terminal_generation,f.status,f.total_items,f.completed_items,f.failed_items,
		f.cancelled_items,f.finished_at,coalesce(f.job_id,''),coalesce(j.status,'') FROM `+s.finishes+
		" f LEFT JOIN "+s.jobs+" j ON f.job_id=j.id WHERE f.run_id=$1 ORDER BY f.terminal_generation DESC LIMIT 16", id)
	return jl.RunFinishHistory{Finishes: rows, Truncated: len(rows) > 0 && rows[0].TerminalGeneration > 16}, err
}
