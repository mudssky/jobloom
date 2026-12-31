package jobloom

import (
	"context"
	"time"
)

// RetentionPolicy configures one cleanup pass. Zero duration preserves a
// class indefinitely, not "expire immediately". A receipt-bearing job must
// also outlive Receipts. A Run and all its members expire together.
type RetentionPolicy struct {
	Jobs         time.Duration
	Dead         time.Duration
	Receipts     time.Duration
	ScheduleRuns time.Duration
	// Limit is per class (standalone jobs, runs and schedule executions).
	// Zero selects 16. A pass never removes over 1024 Run members.
	Limit int
}

// Normalize validates integral millisecond windows without truncation.
func (p RetentionPolicy) Normalize() (RetentionPolicy, error) {
	if p.Limit == 0 {
		p.Limit = 16
	}
	if p.Limit < 1 || p.Limit > 64 {
		return RetentionPolicy{}, ErrInvalidArgument
	}
	for _, d := range []time.Duration{p.Jobs, p.Dead, p.Receipts, p.ScheduleRuns} {
		if d < 0 || d > 315360000000*time.Millisecond || d%time.Millisecond != 0 {
			return RetentionPolicy{}, ErrInvalidArgument
		}
	}
	return p, nil
}

// CleanupReport counts confirmed deletions only. Jobs includes Run members.
// An empty report does not establish that the entire namespace is clean.
type CleanupReport struct {
	Jobs         int `json:"jobs"`
	Runs         int `json:"runs"`
	ScheduleRuns int `json:"schedule_runs"`
}

// RetentionStore is optional. Cleanup is an explicit privileged mutation,
// never part of claim, read-only Ops or automatic fallback.
type RetentionStore interface {
	Cleanup(context.Context, RetentionPolicy) (CleanupReport, error)
}

// Cleanup performs one bounded pass on the selected authority. Expiring a
// receipt ends its submission idempotency guarantee.
func (l *Loom) Cleanup(ctx context.Context, policy RetentionPolicy) (CleanupReport, error) {
	policy, err := policy.Normalize()
	if err != nil {
		return CleanupReport{}, err
	}
	store, ok := l.backend.(RetentionStore)
	if !ok {
		return CleanupReport{}, ErrBackendUnavailable
	}
	return store.Cleanup(ctx, policy)
}

// RunCleanup executes one pass immediately and then waits interval between
// passes. The caller owns the goroutine. An error, including an ambiguous
// acknowledgement, stops the loop instead of silently retrying a deletion.
func (l *Loom) RunCleanup(ctx context.Context, interval time.Duration, policy RetentionPolicy) error {
	if interval < time.Millisecond {
		return ErrInvalidArgument
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := l.Cleanup(ctx, policy); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
