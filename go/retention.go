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
	Workers      time.Duration
	// Limit is per class (standalone jobs, runs, schedule executions and offline workers).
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
	for _, d := range []time.Duration{p.Jobs, p.Dead, p.Receipts, p.ScheduleRuns, p.Workers} {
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
	Workers      int `json:"workers"`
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

// CleanupGuarded performs one bounded pass using the caller's existing
// maintenance term. Scheduler terms cannot authorize this operation.
func (l *Loom) CleanupGuarded(ctx context.Context, p RetentionPolicy, guard LeaderGuard) (CleanupReport, error) {
	store, ok := l.backend.(MaintenanceStore)
	if !ok {
		return CleanupReport{}, ErrBackendUnavailable
	}
	return store.CleanupGuarded(ctx, p, guard)
}

// MaintenanceLock is independent of scheduler leadership.
const MaintenanceLock = "maintenance"

// MaintenanceStore checks the live holder and generation in the deletion batch.
type MaintenanceStore interface {
	LeaderLock
	RetentionStore
	CleanupGuarded(context.Context, RetentionPolicy, LeaderGuard) (CleanupReport, error)
}

type maintenanceOptions struct {
	interval time.Duration
	policy   RetentionPolicy
}

// WithMaintenance opts Start into periodic, single-owner deletion. Merely
// mounting Ops never starts maintenance. Zero retention windows keep history.
func WithMaintenance(interval time.Duration, p RetentionPolicy) Option {
	return func(l *Loom) { l.maintenance = &maintenanceOptions{interval, p} }
}

func (l *Loom) validateMaintenance(interval time.Duration, p RetentionPolicy) (MaintenanceStore, error) {
	if interval < time.Millisecond || l.options.LeaderTTL < 3*time.Millisecond || l.options.LeaderTTL > 24*time.Hour {
		return nil, ErrInvalidArgument
	}
	if _, err := p.Normalize(); err != nil {
		return nil, err
	}
	if !l.governanceEnabled() {
		return nil, ErrInvalidTransition
	}
	store, ok := l.backend.(MaintenanceStore)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	return store, nil
}

// RunCleanup waits for the maintenance lease, runs one immediate pass and
// then waits interval between passes. The caller owns the goroutine. Loss
// or any error stops this term; never repeat an unconfirmed deletion.
func (l *Loom) RunCleanup(ctx context.Context, interval time.Duration, policy RetentionPolicy) error {
	store, err := l.validateMaintenance(interval, policy)
	if err != nil {
		return err
	}
	ttl := l.options.LeaderTTL
	var guard *LeaderGuard
	for guard == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		guard, err = store.TryAcquire(ctx, MaintenanceLock, l.instanceID, ttl)
		if err != nil {
			return err
		}
		if guard == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(min(interval, ttl/3)):
			}
		}
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = store.Release(release, *guard)
	}()
	renew := time.NewTicker(ttl / 3)
	defer renew.Stop()
	next := time.NewTimer(0)
	defer next.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-guard.Lost():
			return ErrFencingMismatch
		case <-renew.C:
			fresh, err := store.Renew(ctx, *guard, ttl)
			if err != nil {
				return err
			}
			if fresh == nil {
				return ErrFencingMismatch
			}
			guard = fresh
		case <-next.C:
			if _, err := store.CleanupGuarded(ctx, policy, *guard); err != nil {
				return err
			}
			next.Reset(interval)
		}
	}
}
