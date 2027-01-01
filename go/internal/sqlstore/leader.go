package sqlstore

import (
	"context"
	"errors"
	"math"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func lost(guard jl.LeaderGuard) bool {
	select {
	case <-guard.Lost():
		return true
	default:
		return false
	}
}

func (q session) leader(name string, lock bool) (jl.LeaderGuard, error) {
	stmt := "SELECT holder_id,generation,expires_at FROM " + q.leaders + " WHERE lock_name=$1"
	if lock {
		stmt += q.lock(false)
	}
	g := jl.LeaderGuard{LockName: name}
	err := q.row(stmt, name).Scan(&g.HolderID, &g.Generation, required(&g.ExpiresAt))
	return g, dbError(err)
}

func (q session) owned(guard jl.LeaderGuard, lock bool) (*jl.LeaderGuard, error) {
	if lost(guard) {
		return nil, nil
	}
	g, err := q.leader(guard.LockName, lock)
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if g.HolderID != guard.HolderID || g.Generation != guard.Generation || lost(guard) {
		return nil, nil
	}
	now, err := q.now()
	if err != nil {
		return nil, err
	}
	if !g.ExpiresAt.After(now) {
		return nil, nil
	}
	g.LostSignal = guard.LostSignal
	return &g, nil
}

// Owns is a read-only liveness check for the dedicated PG session monitor.
// Dispatch always rechecks ownership while holding the generation row lock.
func (s *Store) Owns(ctx context.Context, guard jl.LeaderGuard) (bool, error) {
	g, err := s.read(ctx).owned(guard, false)
	return g != nil, err
}

// TryAcquire retains the row on release. Even a reacquisition by exactly the
// same holder must issue a fresh, strictly greater signed 64-bit generation.
func (s *Store) TryAcquire(ctx context.Context, name, holder string, ttl time.Duration) (*jl.LeaderGuard, error) {
	if !validLabel(name) || !validLabel(holder) || ttl < time.Millisecond {
		return nil, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (*jl.LeaderGuard, error) {
		if name == jl.MaintenanceLock {
			if err := q.guard(q.leaders, name, false); err != nil {
				return nil, err
			}
		}
		start, err := q.now()
		if err != nil {
			return nil, err
		}
		n, err := q.exec("INSERT INTO "+q.leaders+` (lock_name,holder_id,generation,expires_at,updated_at)
            VALUES ($1,$2,1,$3,$3) ON CONFLICT(lock_name) DO NOTHING`, name, holder, q.stamp(start))
		if err != nil {
			return nil, err
		}
		current, err := q.leader(name, true)
		if err != nil {
			return nil, err
		}
		now, err := q.now()
		if err != nil {
			return nil, err
		}
		if n == 0 {
			if current.ExpiresAt.After(now) {
				return nil, nil
			}
			if current.Generation == math.MaxInt64 {
				return nil, jl.ErrInvalidTransition
			}
			current.Generation++
		}
		current.HolderID, current.ExpiresAt = holder, instant(now.Add(ttl))
		if !jl.ValidInstant(current.ExpiresAt) {
			return nil, jl.ErrInvalidArgument
		}
		err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.leaders+` SET holder_id=$1,generation=$2,expires_at=$3,
            updated_at=$4 WHERE lock_name=$5`, holder, current.Generation, q.stamp(current.ExpiresAt), q.stamp(now), name)
		return &current, err
	})
}

// Renew extends a live leader generation or returns nil on loss.
func (s *Store) Renew(ctx context.Context, g jl.LeaderGuard, ttl time.Duration) (*jl.LeaderGuard, error) {
	if ttl < time.Millisecond {
		return nil, jl.ErrInvalidArgument
	}
	return s.updateGuard(ctx, g, ttl)
}

// Release expires a matching generation without deleting its monotonic counter.
func (s *Store) Release(ctx context.Context, g jl.LeaderGuard) (bool, error) {
	old, err := s.updateGuard(ctx, g, 0)
	return old != nil, err
}

func (s *Store) updateGuard(ctx context.Context, guard jl.LeaderGuard, ttl time.Duration) (*jl.LeaderGuard, error) {
	return atomic(ctx, s, func(q session) (*jl.LeaderGuard, error) {
		if guard.LockName == jl.MaintenanceLock {
			if err := q.guard(q.leaders, guard.LockName, false); err != nil {
				return nil, err
			}
		}
		live, err := q.owned(guard, true)
		if err != nil || live == nil {
			return nil, err
		}
		now, err := q.now()
		if err != nil {
			return nil, err
		}
		until := instant(now.Add(ttl))
		if !jl.ValidInstant(until) {
			return nil, jl.ErrInvalidArgument
		}
		if ttl == 0 || until.After(live.ExpiresAt) {
			live.ExpiresAt = until
		}
		n, err := q.exec("UPDATE "+q.leaders+` SET expires_at=$1,updated_at=$2
            WHERE lock_name=$3 AND holder_id=$4 AND generation=$5 AND expires_at>`+q.live("$2"),
			q.stamp(live.ExpiresAt), q.stamp(now), live.LockName, live.HolderID, live.Generation)
		if err != nil || n != 1 {
			return nil, err
		}
		return live, nil
	})
}
