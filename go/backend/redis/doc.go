// Package redis provides JobLoom's standalone Redis 7+ backend. All remote
// state transitions use the shared v1 Lua dispatcher. FallbackMemory is a
// process-local availability tradeoff, not a second durable authority.
// Use FailClosed on all clients of a governed namespace; keep disposable
// fallback traffic on a separate prefix. Upgrade old prefixes offline.
package redis

import jl "github.com/mudssky/jobloom/go"

// Config selects an isolated namespace and a failure policy. A zero
// KeyPrefix means "jobloom"; HistoryLimit defaults to 100 finished schedule
// executions. A read-only viewer uses EVAL_RO and has no background worker.
// URL accepts go-redis endpoints, but TLS certificate checks cannot be
// disabled and connection pool size options must be in [0, 65536].
type Config struct {
	URL          string `json:"-"`
	KeyPrefix    string
	HistoryLimit int
	Fallback     jl.FallbackPolicy
	ReadOnly     bool
}

// String intentionally excludes credentials and endpoint details.
func (Config) String() string { return "redis.Config{URL:<redacted>}" }

// GoString also keeps credentials out of diagnostic Go-syntax formatting.
func (c Config) GoString() string { return c.String() }
