package postgres

import (
	"context"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

// Backend owns the SQL pool, any listener and each dedicated leader session.
// Close it after shutting down workers and completing host transactions.
type Backend struct {
	*sqlstore.Store
	pool     *pgxpool.Pool
	leaders  string
	readOnly bool
	wakeups  chan struct{}
	listener *sharedListener

	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
	wg     sync.WaitGroup
	mu     sync.Mutex // protects terms and admission to wg during shutdown
	terms  map[string]*leaderSession
}

var (
	_ jl.Backend            = (*Backend)(nil)
	_ jl.CacheStore         = (*Backend)(nil)
	_ jl.BatchEnqueuer      = (*Backend)(nil)
	_ jl.LeaderLock         = (*Backend)(nil)
	_ jl.WakeupSource       = (*Backend)(nil)
	_ jl.WorkerStore        = (*Backend)(nil)
	_ jl.ResourceLimitStore = (*Backend)(nil)
	_ jl.ConfigStore        = (*Backend)(nil)
)

// Open verifies the revision before returning. The startup context does not
// own the lifetime of the pool or of background connections.
func Open(ctx context.Context, cfg Config) (*Backend, error) {
	if strings.TrimSpace(cfg.DSN) == "" || cfg.ReadOnly && (cfg.AutoMigrate || cfg.EnableListenNotify) {
		return nil, jl.ErrInvalidArgument
	}
	leaders, err := cfg.Naming.Table(jl.BackendModePostgres, "leader_leases")
	if err != nil {
		return nil, err
	}
	pc, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, jl.ErrInvalidArgument
	}
	pc.ConnConfig.RuntimeParams["timezone"] = "UTC"
	if cfg.ReadOnly {
		pc.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, unavailable(ctx)
	}
	store, err := sqlstore.Open(ctx, database{conn{pool}, pool}, sqlstore.Config{
		Mode: jl.BackendModePostgres, Naming: cfg.Naming, AutoMigrate: cfg.AutoMigrate,
		ReadOnly: cfg.ReadOnly, Notify: cfg.EnableListenNotify, HistoryLimit: cfg.HistoryLimit,
	})
	if err != nil {
		pool.Close()
		return nil, err
	}

	life, cancel := context.WithCancel(context.Background())
	b := &Backend{Store: store, pool: pool, leaders: leaders, readOnly: cfg.ReadOnly,
		ctx: life, cancel: cancel, terms: make(map[string]*leaderSession)}
	if cfg.EnableListenNotify {
		// Register synchronously; a caller may commit work immediately after Open.
		if err := b.subscribe(ctx); err != nil {
			_ = b.Close()
			return nil, err
		}
	}
	return b, nil
}

// Close is idempotent and waits for dedicated sessions to shut down.
func (b *Backend) Close() error {
	b.once.Do(func() {
		b.mu.Lock()
		b.cancel()
		b.mu.Unlock()
		b.unsubscribe()
		b.wg.Wait()
		b.pool.Close()
	})
	return nil
}

// Pool returns the borrowed pool for application transactions, not ownership.
// ReadOnly sets PostgreSQL's session default; use a restricted role for access
// control when SQL from another component may execute on these connections.
func (b *Backend) Pool() *pgxpool.Pool { return b.pool }

// EnqueueInTx admits a job in a host-owned pgx transaction in this database.
// Only the caller commits, rolls back or retries it. PostgreSQL delivers any
// wakeup at commit and discards it on rollback.
func (b *Backend) EnqueueInTx(ctx context.Context, tx pgx.Tx, req jl.EnqueueRequest) (jl.EnqueueOutcome, error) {
	if tx == nil {
		return jl.EnqueueOutcome{}, jl.ErrInvalidArgument
	}
	if b.ctx.Err() != nil {
		return jl.EnqueueOutcome{}, jl.ErrBackendUnavailable
	}
	return b.Store.Admit(ctx, conn{tx}, req)
}

// UpgradeSQL renders the canonical bootstrap for an empty namespace without
// connecting. Use Open with AutoMigrate to verify an existing installation.
func UpgradeSQL(naming jl.DatabaseNamingConfig) (string, error) {
	return sqlstore.UpgradeSQL(jl.BackendModePostgres, naming)
}

// Never expose pgx error strings: they may contain a DSN, SQL or user data.
func unavailable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return jl.ErrBackendUnavailable
}

// Native pgx values cross this boundary without conversion to database/sql.
// sqlstore maps errors once the transaction outcome is known.
type queryer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type conn struct{ q queryer }

func (c conn) Exec(ctx context.Context, stmt string, args ...any) (int64, error) {
	tag, err := c.q.Exec(ctx, stmt, args...)
	return tag.RowsAffected(), err
}

func (c conn) Query(ctx context.Context, stmt string, args ...any) (sqlstore.Rows, error) {
	return c.q.Query(ctx, stmt, args...)
}

func (c conn) QueryRow(ctx context.Context, stmt string, args ...any) sqlstore.Row {
	return c.q.QueryRow(ctx, stmt, args...)
}

type database struct {
	conn
	pool *pgxpool.Pool
}

func (d database) Begin(ctx context.Context) (sqlstore.Tx, error) {
	// Bound waits for locks in JobLoom-owned transactions, keeping any
	// stricter host policy. BEGIN and the local setting share a round trip.
	const begin = `BEGIN ISOLATION LEVEL READ COMMITTED;
		SELECT set_config('lock_timeout','5s',true)
		WHERE current_setting('lock_timeout')::interval NOT BETWEEN interval '1 ms' AND interval '5 s'`
	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{BeginQuery: begin})
	if err != nil {
		return nil, err
	}
	return transaction{conn{tx}, tx}, nil
}

type transaction struct {
	conn
	tx pgx.Tx
}

func (t transaction) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t transaction) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }
