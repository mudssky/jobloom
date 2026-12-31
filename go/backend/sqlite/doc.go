// Package sqlite provides the pure-Go (zero-CGO, modernc.org/sqlite) JobLoom Backend.
// Implementation target: Milestone M2 in docs/codex-handoff.md.
// Authoritative DDL: spec/v1/schema/sqlite.sql.
package sqlite

import jobloom "github.com/mudssky/jobloom/go"

type Config struct {
	DSN         string
	Naming      jobloom.DatabaseNamingConfig
	AutoMigrate bool
}
