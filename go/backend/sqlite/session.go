package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"time"

	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

type handle interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}
type runner struct{ handle }
type rows struct{ *sql.Rows }

func (r rows) Close() { _ = r.Rows.Close() }

func (r runner) Exec(ctx context.Context, stmt string, args ...any) (int64, error) {
	result, err := r.ExecContext(ctx, stmt, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
func (r runner) Query(ctx context.Context, stmt string, args ...any) (sqlstore.Rows, error) {
	records, err := r.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	return rows{records}, nil
}
func (r runner) QueryRow(ctx context.Context, stmt string, args ...any) sqlstore.Row {
	return r.QueryRowContext(ctx, stmt, args...)
}

type pool struct {
	runner
	db      *sql.DB
	key     string
	local   writeSlot
	timeout time.Duration
}

// Pin the physical connection through COMMIT and any required ROLLBACK.
// database/sql marks *sql.Tx done after a failed Commit, but SQLite can
// leave the transaction open on SQLITE_BUSY. Returning it directly to the
// pool would expose uncommitted writes and poison the next BEGIN.
type transaction struct {
	runner
	conn    *sql.Conn
	release func()
}

func (p pool) Begin(ctx context.Context) (sqlstore.Tx, error) {
	// At most one managed writer pins a connection in this pool. Never
	// wait on an exhausted pool while holding the shared file slot.
	if err := p.local.acquire(ctx, p.timeout); err != nil {
		return nil, err
	}
	c, err := p.db.Conn(ctx)
	if err != nil {
		<-p.local
		return nil, err
	}
	unlock, err := acquireFile(ctx, p.key, p.timeout)
	if err != nil {
		_ = c.Close()
		<-p.local
		return nil, err
	}
	release := func() {
		_ = c.Close()
		unlock()
		<-p.local
	}
	if _, err = c.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		if ctx.Err() != nil {
			discard(c)
		}
		release()
		return nil, err
	}
	return transaction{runner{c}, c, release}, nil
}
func discard(c *sql.Conn) {
	// A connection whose transaction state cannot be determined must
	// never be reused. Raw recognizes the driver's bad-connection signal.
	_ = c.Raw(func(any) error { return driver.ErrBadConn })
}
func (t transaction) Commit(ctx context.Context) error {
	_, err := t.conn.ExecContext(ctx, "COMMIT")
	if err == nil {
		t.release() // a failed COMMIT must keep both slots until ROLLBACK
	}
	return err
}
func (t transaction) Rollback(ctx context.Context) error {
	_, err := t.conn.ExecContext(ctx, "ROLLBACK")
	if err != nil {
		discard(t.conn)
	}
	t.release()
	return err
}
