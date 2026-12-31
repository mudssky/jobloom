// Package postgres implements JobLoom's distributed PostgreSQL backend using
// native pgx/v5. LISTEN and advisory locks require session-affine connections;
// point these features at PostgreSQL or a session-mode pooler.
package postgres

import jobloom "github.com/mudssky/jobloom/go"

// Config selects a database and an isolated namespace. AutoMigrate is opt-in.
// ReadOnly requires an existing schema and excludes migration and LISTEN.
// Each listener and active leadership term uses a separate connection beyond
// the configured query pool's size.
type Config struct {
	DSN                string `json:"-"`
	Naming             jobloom.DatabaseNamingConfig
	AutoMigrate        bool
	EnableListenNotify bool
	ReadOnly           bool
}

// String keeps credentials and endpoint details out of logs.
func (Config) String() string { return "postgres.Config{DSN:<redacted>}" }

// GoString also redacts the DSN in Go-syntax diagnostics.
func (c Config) GoString() string { return c.String() }
