package redis

import (
	"context"

	jl "github.com/mudssky/jobloom/go"
)

var _ jl.RetentionStore = (*Backend)(nil)

// Cleanup advances only the remote namespace's retention cursors. A failed
// Redis write is never replayed or redirected to the local fallback.
func (b *Backend) Cleanup(ctx context.Context, p jl.RetentionPolicy) (jl.CleanupReport, error) {
	return b.cleanup(ctx, p, nil)
}

// CleanupGuarded binds one remote cleanup pass to a live maintenance generation.
func (b *Backend) CleanupGuarded(ctx context.Context, p jl.RetentionPolicy, guard jl.LeaderGuard) (jl.CleanupReport, error) {
	if b.local != nil {
		return jl.CleanupReport{}, jl.ErrInvalidTransition
	}
	if guard.LockName != jl.MaintenanceLock || guard.HolderID == "" || guard.Generation < 1 {
		return jl.CleanupReport{}, jl.ErrFencingMismatch
	}
	select {
	case <-guard.Lost():
		return jl.CleanupReport{}, jl.ErrFencingMismatch
	default:
	}
	return b.cleanup(ctx, p, &guard)
}

func (b *Backend) cleanup(ctx context.Context, p jl.RetentionPolicy, guard *jl.LeaderGuard) (jl.CleanupReport, error) {
	p, err := p.Normalize()
	if err != nil {
		return jl.CleanupReport{}, err
	}
	if p.Workers > 0 && b.local != nil {
		return jl.CleanupReport{}, jl.ErrInvalidTransition
	}
	var reply struct {
		Workers      *int `json:"workers"`
		Jobs         *int `json:"jobs"`
		Runs         *int `json:"runs"`
		ScheduleRuns *int `json:"schedule_runs"`
	}
	params := args{
		"workers_ms": p.Workers.Milliseconds(),
		"jobs_ms":    p.Jobs.Milliseconds(), "dead_ms": p.Dead.Milliseconds(),
		"receipts_ms": p.Receipts.Milliseconds(), "schedule_runs_ms": p.ScheduleRuns.Milliseconds(),
		"limit": p.Limit,
	}
	if guard != nil {
		for k, v := range proof(*guard) {
			params[k] = v
		}
	}
	err = b.dispatch(ctx, "cleanup", params, &reply)
	if err != nil {
		return jl.CleanupReport{}, err
	}
	if reply.Workers == nil || *reply.Workers < 0 || *reply.Workers > p.Limit || reply.Jobs == nil || reply.Runs == nil || reply.ScheduleRuns == nil ||
		*reply.Runs < 0 || *reply.Runs > p.Limit || *reply.ScheduleRuns < 0 || *reply.ScheduleRuns > p.Limit ||
		*reply.Jobs < *reply.Runs || *reply.Jobs > p.Limit+1024 {
		return jl.CleanupReport{}, jl.ErrOutcomeUnknown
	}
	return jl.CleanupReport{Jobs: *reply.Jobs, Runs: *reply.Runs, ScheduleRuns: *reply.ScheduleRuns, Workers: *reply.Workers}, nil
}
