// Package sqlite provides the pure-Go single-host JobLoom backend. Managed
// files use WAL, foreign keys, a bounded busy timeout and immediate write
// transactions. Use the same database and *sql.Tx for atomic business writes.
package sqlite

import (
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// Config opens one database namespace. DSN is a file path, a file: URI
// (mode and cache options only), or :memory:. ReadOnly never creates a file,
// upgrades its schema or changes its journal mode.
type Config struct {
	// HistoryLimit keeps 1–1000 finished executions per schedule (default 100).
	HistoryLimit int
	DSN          string `json:"-"`
	Naming       jl.DatabaseNamingConfig
	AutoMigrate  bool
	ReadOnly     bool
	// PreserveJournalMode opts out of changing a host-owned database to WAL.
	PreserveJournalMode bool
	// BusyTimeout defaults to five seconds per connection.
	BusyTimeout time.Duration
}

// String omits the database path from ordinary diagnostic output.
func (Config) String() string { return "sqlite.Config{DSN:<redacted>}" }

// GoString also redacts the path in Go-syntax diagnostics.
func (c Config) GoString() string { return c.String() }
