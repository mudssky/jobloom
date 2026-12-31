package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Session locks and LISTEN cannot be handed back to a query pool. In
// particular, neither may starve the SQL transaction that commits the work.
func (b *Backend) connect(ctx context.Context) (*pgx.Conn, error) {
	c, err := pgx.ConnectConfig(ctx, b.pool.Config().ConnConfig)
	if err != nil {
		return nil, unavailable(ctx)
	}
	return c, nil
}

func closeSession(c *pgx.Conn) {
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	_ = c.Close(ctx)
}

// Wakeups returns coalesced hints, or nil if disabled. Workers must keep
// polling: a disconnect may discard notifications even after a reconnect.
func (b *Backend) Wakeups() <-chan struct{} { return b.wakeups }

func (b *Backend) listen(ctx context.Context) (*pgx.Conn, error) {
	c, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	if _, err = c.Exec(ctx, "LISTEN "+pgx.Identifier{b.Channel()}.Sanitize()); err != nil {
		closeSession(c)
		return nil, unavailable(ctx)
	}
	return c, nil
}

func (b *Backend) notifications(c *pgx.Conn) {
	defer b.wg.Done()
	defer close(b.wakeups)
	const base = 100 * time.Millisecond
	backoff := base
	for {
		if c != nil {
			for {
				if _, err := c.WaitForNotification(b.ctx); err != nil {
					break
				}
				backoff = base
				select {
				case b.wakeups <- struct{}{}:
				default:
				}
			}
			closeSession(c)
		}
		select {
		case <-b.ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 5*time.Second)
		ctx, stop := context.WithTimeout(b.ctx, 5*time.Second)
		c, _ = b.listen(ctx)
		stop()
	}
}
