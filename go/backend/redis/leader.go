package redis

import (
	"context"
	"strconv"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// A timer is only an early cancellation hint. Remote dispatch always
// validates the actual Redis lease, even before the timer closes Lost.
type term struct {
	holder     string
	generation int64
	lost       chan struct{}
	timer      *time.Timer
	revision   uint64
}

func (b *Backend) loseLocked(name string) {
	if current := b.leaders[name]; current != nil {
		current.timer.Stop()
		close(current.lost)
		delete(b.leaders, name)
	}
}

func (b *Backend) loseAllLocked() {
	for name := range b.leaders {
		b.loseLocked(name)
	}
}

func (b *Backend) matchesLocked(guard jl.LeaderGuard) bool {
	t := b.leaders[guard.LockName]
	return t != nil && t.holder == guard.HolderID && t.generation == guard.Generation && t.lost == guard.LostSignal
}

func (b *Backend) forget(guard jl.LeaderGuard) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.matchesLocked(guard) {
		b.loseLocked(guard.LockName)
	}
}

func proof(g jl.LeaderGuard) args {
	return args{"lock_name": g.LockName, "holder_id": g.HolderID, "generation": strconv.FormatInt(g.Generation, 10)}
}

func (b *Backend) grant(ctx context.Context, op string, p args, ttl time.Duration, previous *jl.LeaderGuard) (*jl.LeaderGuard, error) {
	if b.readOnly {
		return nil, jl.ErrForbidden
	}
	if ttl < time.Millisecond {
		return nil, jl.ErrInvalidArgument
	}
	b.mu.Lock()
	epoch := b.epoch
	valid := previous == nil || b.matchesLocked(*previous)
	b.mu.Unlock()
	if !valid {
		return nil, nil
	}
	p["ttl_ms"] = ttl.Milliseconds()
	// Conservatively count network latency against the term. Local wall
	// clock skew must never extend the business handler's trust in a lease.
	deadline := time.Now().Add(ttl.Truncate(time.Millisecond))
	var reply *row[jl.LeaderGuard]
	err := b.dispatch(ctx, op, p, &reply)
	if err != nil || reply == nil {
		if previous != nil {
			b.forget(*previous)
		}
		return nil, err
	}
	guard := reply.value
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch != b.epoch || b.state != online || !time.Now().Before(deadline) {
		return nil, jl.ErrFencingMismatch
	}
	existing := b.leaders[guard.LockName]
	if previous != nil {
		if !b.matchesLocked(*previous) || previous.Generation != guard.Generation {
			return nil, jl.ErrFencingMismatch
		}
		existing.timer.Stop()
	} else {
		if existing != nil && existing.generation >= guard.Generation {
			return nil, jl.ErrFencingMismatch
		}
		b.loseLocked(guard.LockName)
		existing = &term{holder: guard.HolderID, generation: guard.Generation, lost: make(chan struct{})}
		b.leaders[guard.LockName] = existing
	}
	existing.revision++
	name, revision := guard.LockName, existing.revision
	existing.timer = time.AfterFunc(time.Until(deadline), func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if current := b.leaders[name]; current == existing && current.revision == revision {
			b.loseLocked(name)
		}
	})
	guard.LostSignal = existing.lost
	return &guard, nil
}

// TryAcquire issues a new generation, or returns nil on contention.
func (b *Backend) TryAcquire(ctx context.Context, name, holder string, ttl time.Duration) (*jl.LeaderGuard, error) {
	if name == jl.MaintenanceLock && b.local != nil {
		return nil, jl.ErrInvalidTransition
	}
	return b.grant(ctx, "try_acquire", args{"lock_name": name, "holder_id": holder}, ttl, nil)
}

// Renew extends a live generation, preserving its original Lost channel.
func (b *Backend) Renew(ctx context.Context, guard jl.LeaderGuard, ttl time.Duration) (*jl.LeaderGuard, error) {
	return b.grant(ctx, "renew", proof(guard), ttl, &guard)
}

// Release invalidates this local term even if acknowledgement is lost.
// The Lua operation only releases the exact holder/generation supplied.
func (b *Backend) Release(ctx context.Context, guard jl.LeaderGuard) (bool, error) {
	if b.readOnly {
		return false, jl.ErrForbidden
	}
	b.mu.Lock()
	valid := b.matchesLocked(guard)
	b.mu.Unlock()
	if !valid {
		return false, nil
	}
	defer b.forget(guard)
	var released bool
	err := b.dispatch(ctx, "release", proof(guard), &released)
	return released, err
}
