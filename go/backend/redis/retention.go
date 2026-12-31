package redis

import (
	"context"

	jl "github.com/mudssky/jobloom/go"
)

var _ jl.RetentionStore = (*Backend)(nil)

// Cleanup advances only the remote namespace's retention cursors. A failed
// Redis write is never replayed or redirected to the local fallback.
func (b *Backend) Cleanup(ctx context.Context, p jl.RetentionPolicy) (jl.CleanupReport, error) {
	p, err := p.Normalize()
	if err != nil {
		return jl.CleanupReport{}, err
	}
	var reply struct {
		Jobs         *int `json:"jobs"`
		Runs         *int `json:"runs"`
		ScheduleRuns *int `json:"schedule_runs"`
	}
	err = b.dispatch(ctx, "cleanup", args{
		"jobs_ms": p.Jobs.Milliseconds(), "dead_ms": p.Dead.Milliseconds(),
		"receipts_ms": p.Receipts.Milliseconds(), "schedule_runs_ms": p.ScheduleRuns.Milliseconds(),
		"limit": p.Limit,
	}, &reply)
	if err != nil {
		return jl.CleanupReport{}, err
	}
	if reply.Jobs == nil || reply.Runs == nil || reply.ScheduleRuns == nil ||
		*reply.Runs < 0 || *reply.Runs > p.Limit || *reply.ScheduleRuns < 0 || *reply.ScheduleRuns > p.Limit ||
		*reply.Jobs < *reply.Runs || *reply.Jobs > p.Limit+1024 {
		return jl.CleanupReport{}, jl.ErrOutcomeUnknown
	}
	return jl.CleanupReport{Jobs: *reply.Jobs, Runs: *reply.Runs, ScheduleRuns: *reply.ScheduleRuns}, nil
}
