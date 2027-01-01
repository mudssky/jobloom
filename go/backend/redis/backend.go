package redis

import (
	"context"
	"errors"
	"io"
	"net"
	"regexp"
	"sync"
	"syscall"
	"time"

	jl "github.com/mudssky/jobloom/go"
	rdb "github.com/redis/go-redis/v9"
)

type reachability uint8

const (
	starting reachability = iota
	online
	unreachable
	refused
	closed
)

var (
	validPrefix                       = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)
	errDial                           = errors.New("Redis transport unavailable")
	errSetup                          = errors.New("Redis connection setup rejected")
	_           jl.Backend            = (*Backend)(nil)
	_           jl.BatchEnqueuer      = (*Backend)(nil)
	_           jl.CacheStore         = (*Backend)(nil)
	_           jl.LeaderLock         = (*Backend)(nil)
	_           jl.JobClock           = (*Backend)(nil)
	_           jl.JobCacheProvider   = (*Backend)(nil)
	_           jl.ScheduleAuthority  = (*Backend)(nil)
	_           jl.WorkerStore        = (*Backend)(nil)
	_           jl.ResourceLimitStore = (*Backend)(nil)
	_           jl.ConfigStore        = (*Backend)(nil)
)

// Backend owns its Redis client, leadership signals and optionally a single
// in-memory generation. All methods are safe for concurrent use.
type Backend struct {
	client       *rdb.Client
	prefix       string
	historyLimit int
	readOnly     bool
	local        *fallback

	mu      sync.Mutex
	state   reachability
	epoch   uint64
	leaders map[string]*term

	stop      context.CancelFunc
	probes    sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func clientOptions(url string) (*rdb.Options, error) {
	opts, err := rdb.ParseURL(url)
	if err != nil || opts.DB < 0 || opts.TLSConfig != nil && opts.TLSConfig.InsecureSkipVerify {
		return nil, jl.ErrInvalidArgument
	}
	// The driver preallocates pool slices and panics on int32 overflow.
	// Reject unbounded resource requests before constructing either pool.
	for _, count := range []int{opts.PoolSize, opts.MinIdleConns, opts.MaxIdleConns, opts.MaxActiveConns, opts.MaxConcurrentDials} {
		if count < 0 || count > 65536 {
			return nil, jl.ErrInvalidArgument
		}
	}
	// Never replay an EVAL on a new socket, even if the connection URL
	// explicitly requested client defaults or multiple retries.
	opts.MaxRetries = -1
	opts.DialerRetries = 1
	opts.DialerRetryTimeout = time.Millisecond
	opts.ContextTimeoutEnabled = true
	opts.Protocol = 2
	opts.DisableIdentity = true
	opts.MinIdleConns = 0
	opts.DialTimeout = 3 * time.Second
	opts.ReadTimeout = 3 * time.Second
	opts.WriteTimeout = 3 * time.Second
	opts.PoolTimeout = 3 * time.Second
	// go-redis logs dial failures at pool level. Redact before the driver
	// sees them instead of changing the host process's global logger.
	dial := rdb.NewDialer(opts)
	opts.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err == nil {
			return conn, nil
		}
		if isTransport(err) {
			return nil, errDial
		}
		return nil, errSetup
	}
	return opts, nil
}

// Open validates the namespace and layout using the real dispatcher, not
// merely PING. Only a connection failure can enable opt-in local admissions.
// Call Close when done. The opening context does not govern backend lifetime.
func Open(ctx context.Context, cfg Config) (*Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "jobloom"
	}
	if cfg.HistoryLimit == 0 {
		cfg.HistoryLimit = 100
	}
	if cfg.Fallback == "" {
		cfg.Fallback = jl.FallbackFailClosed
	}
	if !validPrefix.MatchString(cfg.KeyPrefix) || cfg.HistoryLimit < 1 || cfg.HistoryLimit > 1000 ||
		(cfg.Fallback != jl.FallbackFailClosed && cfg.Fallback != jl.FallbackMemory) ||
		(cfg.ReadOnly && cfg.Fallback != jl.FallbackFailClosed) {
		return nil, jl.ErrInvalidArgument
	}
	opts, err := clientOptions(cfg.URL)
	if err != nil {
		return nil, err
	}
	life, stop := context.WithCancel(context.Background())
	b := &Backend{
		client: rdb.NewClient(opts), prefix: cfg.KeyPrefix, historyLimit: cfg.HistoryLimit,
		readOnly: cfg.ReadOnly, stop: stop, leaders: make(map[string]*term),
	}
	if cfg.Fallback == jl.FallbackMemory {
		b.local = newFallback()
	}
	err = b.probe(ctx)
	if ctx.Err() != nil {
		_ = b.Close()
		return nil, ctx.Err()
	}
	if err != nil && (b.local == nil || b.status() != unreachable) {
		_ = b.Close()
		return nil, err
	}
	if !b.readOnly {
		b.probes.Add(1)
		go b.monitor(life)
	}
	return b, nil
}

// Close stops probing, invalidates local leadership signals, and closes
// this backend's connections. It never releases a successor's remote lock.
func (b *Backend) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.state = closed
		b.epoch++
		b.loseAllLocked()
		b.mu.Unlock()
		b.stop()
		if err := b.client.Close(); err != nil {
			b.closeErr = jl.ErrBackendUnavailable
		}
		b.probes.Wait()
	})
	return b.closeErr
}

func (b *Backend) monitor(ctx context.Context) {
	defer b.probes.Done()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = b.probe(ctx)
		}
	}
}

func (b *Backend) probe(ctx context.Context) error {
	var now stamp
	return b.call(ctx, "time", args{}, &now, true)
}

func (b *Backend) snapshot() (reachability, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state, b.epoch
}

func (b *Backend) status() reachability { state, _ := b.snapshot(); return state }

// A late error on an obsolete connection must not evict a new generation.
// Losing connectivity revokes all locally observed leadership terms.
func (b *Backend) transition(epoch uint64, next reachability) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.epoch != epoch || b.state == closed || b.state == next {
		return
	}
	b.epoch++
	b.state = next
	if next != online {
		b.loseAllLocked()
	}
}

func isTransport(err error) bool {
	var op *net.OpError
	// go-redis can unwrap the top-level net.OpError on a failed HELLO,
	// leaving a bare socket failure rather than EOF or a network type.
	return errors.Is(err, errDial) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.As(err, &op) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EPIPE)
}

// ReadOnly reports whether this handle is restricted to inspection.
func (b *Backend) ReadOnly() bool { return b.readOnly }

// Mode stays degraded during drain, even though the scheduler may already
// be able to reach its original Redis authority.
func (b *Backend) Mode() jl.BackendMode {
	if b.local != nil && (b.status() == unreachable || b.LocalBacklog() > 0) {
		return jl.BackendModeRedisMemoryFallback
	}
	return jl.BackendModeRedis
}

// DegradedReason returns a fixed public diagnostic, never a URL or raw error.
func (b *Backend) DegradedReason() string {
	if b.status() != online {
		return "Redis unavailable"
	}
	if b.LocalBacklog() > 0 {
		return "draining local fallback jobs"
	}
	return ""
}

// ScheduleAvailable is a routing hint. Redis still checks ownership at claim.
func (b *Backend) ScheduleAvailable() bool { return !b.readOnly && b.status() == online }

// Now returns the remote authority's current UTC millisecond.
func (b *Backend) Now(ctx context.Context) (time.Time, error) {
	var now stamp
	err := b.call(ctx, "time", args{}, &now, false)
	return now.Time, err
}

// JobNow uses the original job authority even during a later cutback.
func (b *Backend) JobNow(ctx context.Context, id string) (time.Time, error) {
	if b.ownsLocal(id) {
		return b.local.store.Now(ctx)
	}
	return b.Now(ctx)
}

// JobCache never exposes the remote cache to a local disposable job.
func (b *Backend) JobCache(id string) jl.CacheStore {
	if b.ownsLocal(id) {
		return nil
	}
	return b
}
