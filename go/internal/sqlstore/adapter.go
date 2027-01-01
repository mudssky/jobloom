// Package sqlstore implements the v1 relational protocol without owning a
// driver's connection pool. Only backend/sqlite and backend/postgres adapt it.
package sqlstore

import (
	"context"

	jl "github.com/mudssky/jobloom/go"
)

// Row and Rows allow both native pgx and database/sql scans.
type Row interface {
	Scan(...any) error
}
type Rows interface {
	Row
	Next() bool
	Err() error
	Close()
}

// Conn is implemented by both pool and transaction adapters. Exec returns
// the affected row count. Arguments use numbered $n placeholders on both.
type Conn interface {
	Exec(context.Context, string, ...any) (int64, error)
	Query(context.Context, string, ...any) (Rows, error)
	QueryRow(context.Context, string, ...any) Row
}

type Tx interface {
	Conn
	Commit(context.Context) error
	Rollback(context.Context) error
}

type DB interface {
	Conn
	Begin(context.Context) (Tx, error)
}

// Config scopes all SQL objects, clocks and synchronization to one namespace.
type Config struct {
	HistoryLimit int
	Mode         jl.BackendMode
	Naming       jl.DatabaseNamingConfig
	AutoMigrate  bool
	ReadOnly     bool
	Notify       bool
	OnWake       func()
}
