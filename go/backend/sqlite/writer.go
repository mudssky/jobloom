package sqlite

import (
	"context"
	"database/sql"
	"net/url"
	"strings"
	"sync"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

// Namespace prefixes do not partition SQLite's write lock. Ask SQLite for
// the main filename so relative paths and file: URIs use the same queue.
func writerKey(ctx context.Context, db *sql.DB, source string, memory bool) (string, error) {
	if memory {
		name, query, _ := strings.Cut(source, "?")
		opts, _ := url.ParseQuery(query)
		if opts.Get("cache") != "shared" || !strings.HasPrefix(name, "file:") {
			return "", nil // private to the single connection in this pool
		}
		name, _ = url.PathUnescape(strings.TrimPrefix(name, "file:"))
		return "memory:" + name, nil
	}
	var seq int
	var name, file string
	err := db.QueryRowContext(ctx, "PRAGMA database_list").Scan(&seq, &name, &file)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil || name != "main" || file == "" {
		return "", jl.ErrBackendUnavailable
	}
	return file, nil
}

type writeSlot chan struct{}

func (s writeSlot) acquire(ctx context.Context, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s <- struct{}{}:
		return nil
	default:
	}
	select {
	case s <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(timeout):
		return sqlstore.ErrBusy
	}
}

// SQLite's busy handler can starve a connection indefinitely under a hot
// loop of short transactions. Queue local writers instead of racing BEGIN
// IMMEDIATE. Other processes and caller-owned transactions still rely on
// SQLite for exclusion. The registry only tracks holders and waiters.
type writerQueue struct {
	slot writeSlot
	refs int
}

var writers = struct {
	sync.Mutex
	files map[string]*writerQueue
}{files: make(map[string]*writerQueue)}

func acquireFile(ctx context.Context, key string, timeout time.Duration) (func(), error) {
	if key == "" {
		return func() {}, nil
	}
	writers.Lock()
	q := writers.files[key]
	if q == nil {
		q = &writerQueue{slot: make(writeSlot, 1)}
		writers.files[key] = q
	}
	q.refs++
	writers.Unlock()

	drop := func() {
		writers.Lock()
		q.refs--
		if q.refs == 0 {
			delete(writers.files, key)
		}
		writers.Unlock()
	}
	if err := q.slot.acquire(ctx, timeout); err != nil {
		drop()
		return nil, err
	}
	return func() {
		<-q.slot
		drop()
	}, nil
}
