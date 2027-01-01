package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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

// A dedicated LISTEN connection outlives any individual query pool. No
// credentials or raw connection strings are used as channel names or map
// keys. Only compatible connections to the same namespace share a session.
type sharedListener struct {
	id          [32]byte
	config      *pgx.ConnConfig
	channel     string
	ctx         context.Context
	stop        context.CancelFunc
	ready, done chan struct{}
	pid         atomic.Uint32
	subscribers map[chan struct{}]struct{} // protected by listeners
}

var listeners = struct {
	sync.Mutex
	byID map[[32]byte]*sharedListener
}{byID: make(map[[32]byte]*sharedListener)}

func listenID(cfg *pgx.ConnConfig, channel string) [32]byte {
	// Keep unknown security options distinct. Pool sizing and schema
	// spelling are irrelevant: Channel already uses the resolved schema.
	dsn := cfg.ConnString()
	if u, err := url.Parse(dsn); err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") {
		q := u.Query()
		for name := range q {
			if strings.HasPrefix(name, "pool_") || name == "search_path" {
				q.Del(name)
			}
		}
		u.RawQuery = q.Encode()
		dsn = u.String()
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	_ = enc.Encode([]any{channel, dsn, cfg.Host, cfg.Port, cfg.Database, cfg.User, cfg.Password})
	for _, k := range []string{"PGSSLMODE", "PGSSLCERT", "PGSSLKEY", "PGSSLROOTCERT", "PGSERVICE", "PGOPTIONS"} {
		_ = enc.Encode(os.Getenv(k))
	}
	if tls := cfg.TLSConfig; tls != nil {
		_ = enc.Encode([]any{tls.ServerName, tls.InsecureSkipVerify, tls.MinVersion, tls.MaxVersion})
		if tls.RootCAs != nil {
			_ = enc.Encode(tls.RootCAs.Subjects())
		}
		for _, cert := range tls.Certificates {
			_ = enc.Encode(cert.Certificate)
		}
	}
	return [32]byte(h.Sum(nil))
}

// Do not hold the process-wide registry while dialing. Concurrent first
// subscribers await readiness, or retry election if the first dial failed.
func (b *Backend) subscribe(ctx context.Context) error {
	cfg := b.pool.Config().ConnConfig
	id := listenID(cfg, b.Channel())
	for {
		listeners.Lock()
		s := listeners.byID[id]
		if s == nil {
			life, stop := context.WithCancel(context.Background())
			s = &sharedListener{id: id, config: cfg, channel: b.Channel(), ctx: life, stop: stop,
				ready: make(chan struct{}), done: make(chan struct{}), subscribers: make(map[chan struct{}]struct{})}
			listeners.byID[id] = s
			listeners.Unlock()
			c, err := s.listen(ctx)
			listeners.Lock()
			close(s.ready)
			if err != nil {
				delete(listeners.byID, id)
				listeners.Unlock()
				stop()
				return err
			}
			go s.notifications(c)
		} else {
			select {
			case <-s.ready:
			default:
				listeners.Unlock()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-s.ready:
					continue
				}
			}
		}
		b.listener = s
		b.wakeups = make(chan struct{}, 1)
		s.subscribers[b.wakeups] = struct{}{}
		listeners.Unlock()
		return nil
	}
}

func (b *Backend) unsubscribe() {
	s := b.listener
	if s == nil {
		return
	}
	listeners.Lock()
	delete(s.subscribers, b.wakeups)
	close(b.wakeups)
	last := len(s.subscribers) == 0
	if last {
		delete(listeners.byID, s.id)
		s.stop()
	}
	listeners.Unlock()
	if last {
		<-s.done
	}
}

func (s *sharedListener) signal() {
	listeners.Lock()
	defer listeners.Unlock()
	for ch := range s.subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (s *sharedListener) listen(ctx context.Context) (*pgx.Conn, error) {
	c, err := pgx.ConnectConfig(ctx, s.config.Copy())
	if err != nil {
		return nil, unavailable(ctx)
	}
	if _, err = c.Exec(ctx, "LISTEN "+pgx.Identifier{s.channel}.Sanitize()); err != nil {
		closeSession(c)
		return nil, unavailable(ctx)
	}
	s.pid.Store(c.PgConn().PID())
	return c, nil
}

func (s *sharedListener) notifications(c *pgx.Conn) {
	defer close(s.done)
	const base = 100 * time.Millisecond
	backoff := base
	for {
		if c != nil {
			for {
				if _, err := c.WaitForNotification(s.ctx); err != nil {
					break
				}
				backoff = base
				s.signal()
			}
			s.pid.Store(0)
			closeSession(c)
		}
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 5*time.Second)
		ctx, stop := context.WithTimeout(s.ctx, 5*time.Second)
		c, _ = s.listen(ctx)
		stop()
		// A commit during the gap may have been missed. Reconcile after
		// LISTEN takes effect, even if nobody sends another notification.
		if c != nil {
			s.signal()
		}
	}
}
