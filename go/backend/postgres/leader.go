package postgres

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	jl "github.com/mudssky/jobloom/go"
)

// PostgresLeaderLock is the leader capability of an open Backend. The lock
// session is only an early exclusion mechanism: the durable lease generation
// is also checked in the transaction that consumes the schedule occurrence.
type PostgresLeaderLock = Backend

type leaderSession struct {
	backend *Backend
	mu      sync.Mutex // a pgx.Conn is not goroutine-safe
	conn    *pgx.Conn
	pid     int32
	guard   jl.LeaderGuard
	lost    chan struct{}
	until   time.Time // local monotonic bound from the latest server clock probe
}

func (b *Backend) advisoryKey(name string) string {
	return "jobloom:leader:" + b.Namespace() + ":" + name
}

// TryAcquire pins a dedicated, non-pooled session for a single acquisition.
// A successful session is never transparently reconnected or reused.
func (b *Backend) TryAcquire(ctx context.Context, name, holder string, ttl time.Duration) (*jl.LeaderGuard, error) {
	if b.readOnly {
		return nil, jl.ErrForbidden
	}
	if strings.TrimSpace(name) == "" || strings.TrimSpace(holder) == "" || ttl < time.Millisecond ||
		!utf8.ValidString(name) || strings.ContainsRune(name, 0) {
		return nil, jl.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.ctx.Err() != nil {
		b.mu.Unlock()
		return nil, jl.ErrBackendUnavailable
	}
	if b.terms[name] != nil {
		b.mu.Unlock()
		return nil, nil
	}
	b.wg.Add(1)
	b.mu.Unlock()
	defer b.wg.Done()

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stop := context.AfterFunc(b.ctx, cancel)
	defer stop()
	c, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	// Until ownership is handed to the watcher, every failure must close
	// the session, including an ambiguous result from pg_try_advisory_lock.
	defer func() {
		if c != nil {
			closeSession(c)
		}
	}()
	s := &leaderSession{backend: b, conn: c, lost: make(chan struct{})}
	var granted bool
	// PostgreSQL 14+ can also reap a half-open connection server-side:
	// otherwise a silent network partition can outlive the durable lease.
	const acquire = `SELECT pg_backend_pid(),pg_try_advisory_lock(hashtextextended($1,0)),
		CASE WHEN current_setting('server_version_num')::int >= 140000
		THEN set_config('idle_session_timeout','5s',false) END`
	if err = c.QueryRow(ctx, acquire, b.advisoryKey(name)).Scan(&s.pid, &granted, nil); err != nil {
		return nil, unavailable(ctx)
	}
	if !granted {
		return nil, nil
	}
	g, err := b.Store.TryAcquire(ctx, name, holder, ttl)
	if err != nil || g == nil {
		return nil, err
	}
	s.guard = *g
	if ok, err := s.probe(ctx); !ok {
		return nil, err
	}
	g.LostSignal = s.lost
	b.mu.Lock()
	if closed := b.ctx.Err() != nil; closed || b.terms[name] != nil {
		b.mu.Unlock()
		s.relinquish()
		if closed {
			return nil, jl.ErrBackendUnavailable
		}
		return nil, nil
	}
	b.terms[name] = s
	b.wg.Add(1)
	b.mu.Unlock()
	c = nil
	go s.watch()
	return g, nil
}

// Check the backend PID, durable generation and PG clock on the dedicated
// session. A busy query pool must not starve the monitor. Derive a conservative
// monotonic deadline from the start of the round trip, not the host wall clock.
func (s *leaderSession) probe(ctx context.Context) (bool, error) {
	start := time.Now()
	ctx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	var ms int64
	q := `SELECT ceil(extract(epoch FROM (expires_at-clock_timestamp()))*1000)::bigint
		FROM ` + s.backend.leaders + ` WHERE lock_name=$1 AND holder_id=$2 AND generation=$3 AND pg_backend_pid()=$4`
	g := s.guard
	err := s.conn.QueryRow(ctx, q, g.LockName, g.HolderID, g.Generation, s.pid).Scan(&ms)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, unavailable(ctx)
	}
	// Renew and Release hold mu. Never let pool contention block the
	// session watcher for the whole duration of a long lease.
	s.until = start.Add(time.Duration(min(ms, 1000)) * time.Millisecond)
	return time.Now().Before(s.until), nil
}

// lockTerm returns a locked, live session, never just a holder-name match.
func (b *Backend) lockTerm(g jl.LeaderGuard) *leaderSession {
	b.mu.Lock()
	s := b.terms[g.LockName]
	b.mu.Unlock()
	if s != nil {
		s.mu.Lock()
		if s.conn != nil && b.ctx.Err() == nil && s.guard.HolderID == g.HolderID && s.guard.Generation == g.Generation {
			return s
		}
		s.mu.Unlock()
	}
	return nil
}

// Renew rechecks the pinned session on both sides of the durable CAS. If
// either check fails the term is lost, even when the CAS may have committed.
func (b *Backend) Renew(ctx context.Context, g jl.LeaderGuard, ttl time.Duration) (*jl.LeaderGuard, error) {
	if b.readOnly {
		return nil, jl.ErrForbidden
	}
	if ttl < time.Millisecond {
		return nil, jl.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := b.lockTerm(g)
	if s == nil {
		return nil, nil
	}
	defer s.mu.Unlock()
	if ok, err := s.probe(ctx); !ok {
		s.end()
		return nil, err
	}
	renew, cancel := context.WithDeadline(ctx, s.until)
	defer cancel()
	next, err := b.Store.Renew(renew, s.guard, ttl)
	if err != nil || next == nil {
		s.end()
		return nil, err
	}
	s.guard = *next
	if ok, err := s.probe(ctx); !ok {
		s.end()
		return nil, err
	}
	next.LostSignal = s.lost
	return next, nil
}

// Release only releases a locally owned session of the same generation.
// A failed release also retires the session; the row then expires naturally.
func (b *Backend) Release(ctx context.Context, g jl.LeaderGuard) (bool, error) {
	if b.readOnly {
		return false, jl.ErrForbidden
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s := b.lockTerm(g)
	if s == nil {
		return false, nil
	}
	defer s.mu.Unlock()
	defer s.end()
	if ok, err := s.probe(ctx); !ok {
		return false, err
	}
	ctx, stop := context.WithDeadline(ctx, s.until)
	defer stop()
	return b.Store.Release(ctx, s.guard)
}

func (s *leaderSession) watch() {
	defer s.backend.wg.Done()
	for {
		s.mu.Lock()
		delay := min(time.Until(s.until), 100*time.Millisecond)
		s.mu.Unlock()
		select {
		case <-s.lost:
			// Wait below for end to finish closing the session before
			// allowing Backend.Close to return.
		case <-s.backend.ctx.Done():
		case <-time.After(delay):
		}
		s.mu.Lock()
		if s.conn == nil {
			s.mu.Unlock()
			return
		}
		var ok bool
		if s.backend.ctx.Err() == nil {
			ok, _ = s.probe(context.Background())
		}
		if !ok || s.backend.ctx.Err() != nil {
			if s.backend.ctx.Err() != nil {
				s.relinquish()
			}
			s.end()
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
	}
}

// On orderly shutdown, try not to make the successor wait the full TTL.
func (s *leaderSession) relinquish() {
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	_, _ = s.backend.Store.Release(ctx, s.guard)
}

// end runs under mu. A synchronous unlock avoids racing an immediate peer
// acquisition against the server's processing of a TCP close.
func (s *leaderSession) end() {
	close(s.lost)
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	const unlock = "SELECT pg_advisory_unlock(hashtextextended($1,0)) WHERE pg_backend_pid()=$2"
	_, _ = s.conn.Exec(ctx, unlock, s.backend.advisoryKey(s.guard.LockName), s.pid)
	closeSession(s.conn)
	s.conn = nil
	b := s.backend
	b.mu.Lock()
	if b.terms[s.guard.LockName] == s {
		delete(b.terms, s.guard.LockName)
	}
	b.mu.Unlock()
}
