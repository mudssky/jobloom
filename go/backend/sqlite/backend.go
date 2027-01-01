package sqlite

import (
	"context"
	"database/sql"
	"net/url"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

// ErrBusySnapshot indicates that the caller must roll back and restart the
// entire host transaction. Retrying EnqueueInTx on the same snapshot is unsafe.
var ErrBusySnapshot = sqlstore.ErrBusySnapshot

// testDisableSync is toggled only by package sqlite's TestMain for disposable
// test databases so local and CI runs avoid per-commit fsync overhead without
// altering production durability defaults.
var testDisableSync bool

// Backend owns its pool. Close it after all workers have drained.
type Backend struct {
	*sqlstore.Store
	db      *sql.DB
	wakeups chan struct{}
}

var (
	_ jl.Backend            = (*Backend)(nil)
	_ jl.WorkerStore        = (*Backend)(nil)
	_ jl.ResourceLimitStore = (*Backend)(nil)
	_ jl.ConfigStore        = (*Backend)(nil)
	_ jl.WakeupSource       = (*Backend)(nil)
)

// Wakeups returns coalesced in-process wakeup hints fired after local SQLite
// commits so workers avoid aggressive polling without starving same-process enqueues.
func (b *Backend) Wakeups() <-chan struct{} { return b.wakeups }

// Open validates the namespace and migration history before returning a store.
func Open(ctx context.Context, cfg Config) (*Backend, error) {
	if _, err := cfg.Naming.Normalize(jl.BackendModeSQLite); err != nil {
		return nil, err
	}
	source, memory, err := connectionString(cfg)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", source)
	if err != nil {
		return nil, jl.ErrBackendUnavailable
	}
	opened := false
	defer func() {
		if !opened {
			_ = db.Close()
		}
	}()
	if memory {
		db.SetMaxOpenConns(1) // :memory: is scoped to one sqlite connection
	} else {
		db.SetMaxOpenConns(8)
	}
	if !memory && !cfg.ReadOnly && !cfg.PreserveJournalMode {
		if err = enableWAL(ctx, db, cfg.BusyTimeout); err != nil {
			return nil, err
		}
	}
	key, err := writerKey(ctx, db, source, memory)
	if err != nil {
		return nil, err
	}
	p := pool{runner: runner{db}, db: db, key: key, local: make(writeSlot, 1), timeout: busyTimeout(cfg.BusyTimeout)}
	var wakeups chan struct{}
	var onWake func()
	if !cfg.ReadOnly {
		wakeups = make(chan struct{}, 1)
		onWake = func() {
			select {
			case wakeups <- struct{}{}:
			default:
			}
		}
	}
	store, err := sqlstore.Open(ctx, p, sqlstore.Config{Mode: jl.BackendModeSQLite, Naming: cfg.Naming,
		AutoMigrate: cfg.AutoMigrate, ReadOnly: cfg.ReadOnly, OnWake: onWake, HistoryLimit: cfg.HistoryLimit})
	if err != nil {
		return nil, err
	}
	opened = true
	return &Backend{Store: store, db: db, wakeups: wakeups}, nil
}

func busyTimeout(d time.Duration) time.Duration {
	if d == 0 {
		return 5 * time.Second
	}
	return d
}

// Competing first opens can both hold read locks while trying to acquire
// the exclusive lock to change journal mode. SQLite can return BUSY without
// waiting for busy_timeout in that case. Release each statement and only
// retry this idempotent pragma, never a caller-owned transaction.
func enableWAL(ctx context.Context, db *sql.DB, budget time.Duration) error {
	operation, stop := context.WithTimeout(ctx, busyTimeout(budget))
	defer stop()
	for delay := 2 * time.Millisecond; ; delay = min(delay*2, 100*time.Millisecond) {
		var mode string
		err := db.QueryRowContext(operation, "PRAGMA journal_mode=WAL").Scan(&mode)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && strings.EqualFold(mode, "wal") {
			return nil
		}
		if operation.Err() != nil || !sqlstore.IsBusy(err) {
			return jl.ErrBackendUnavailable
		}
		select {
		case <-operation.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return jl.ErrBackendUnavailable
		case <-time.After(delay):
		}
	}
}

// Do not let arbitrary driver pragmas override the actual read-only, transaction
// or busy policy. Apply connection-local settings to every pooled connection.
func connectionString(cfg Config) (string, bool, error) {
	path, raw, _ := strings.Cut(cfg.DSN, "?")
	opts, err := url.ParseQuery(raw)
	bad := func() (string, bool, error) { return "", false, jl.ErrInvalidArgument }
	if err != nil || strings.TrimSpace(path) == "" || strings.ContainsAny(path, "\x00#") ||
		strings.Contains(path, "://") && !strings.HasPrefix(path, "file:") || cfg.AutoMigrate && cfg.ReadOnly {
		return bad()
	}
	for k, v := range opts {
		if len(v) != 1 {
			return bad()
		}
		switch k {
		case "mode":
			if v[0] != "rw" && v[0] != "rwc" && v[0] != "memory" && v[0] != "ro" {
				return bad()
			}
		case "cache":
			if v[0] != "shared" && v[0] != "private" {
				return bad()
			}
		default:
			return bad()
		}
	}
	mode := opts.Get("mode")
	memory := path == ":memory:" || path == "file::memory:" || mode == "memory"
	if cfg.ReadOnly {
		if memory || mode != "" && mode != "ro" {
			return bad()
		}
		opts.Set("mode", "ro")
		opts.Add("_pragma", "query_only(1)")
	} else {
		if mode == "ro" {
			return bad()
		}
		if !memory && mode == "" && !cfg.AutoMigrate {
			opts.Set("mode", "rw")
		}
		opts.Set("_txlock", "immediate")
	}
	if !strings.HasPrefix(path, "file:") && path != ":memory:" {
		// URI mode is essential: mode=ro must be enforced by SQLite, not
		// merely by an application-level method guard.
		path = "file:" + strings.ReplaceAll(path, "%", "%25")
	}
	timeout := busyTimeout(cfg.BusyTimeout)
	if timeout < time.Millisecond || timeout > time.Minute {
		return bad()
	}
	opts.Add("_pragma", "busy_timeout("+strconv.FormatInt(timeout.Milliseconds(), 10)+")")
	opts.Add("_pragma", "foreign_keys(1)")
	if testDisableSync && !memory && !cfg.ReadOnly {
		opts.Add("_pragma", "synchronous(OFF)")
	}
	return path + "?" + opts.Encode(), memory, nil
}

// DB returns the managed pool for host transactions. Its lifetime remains
// tied to this Backend.
func (b *Backend) DB() *sql.DB { return b.db }

// Close releases the database pool owned by Open.
func (b *Backend) Close() error { return b.db.Close() }

// EnqueueInTx neither commits nor rolls back the caller's transaction.
// The transaction must refer to this backend's database and namespace.
func (b *Backend) EnqueueInTx(ctx context.Context, tx *sql.Tx, req jl.EnqueueRequest) (jl.EnqueueOutcome, error) {
	if tx == nil {
		return jl.EnqueueOutcome{}, jl.ErrInvalidArgument
	}
	return b.Admit(ctx, runner{tx}, req)
}

// UpgradeSQL returns standalone SQL for a fresh, empty namespace.
func UpgradeSQL(naming jl.DatabaseNamingConfig) (string, error) {
	return sqlstore.UpgradeSQL(jl.BackendModeSQLite, naming)
}
